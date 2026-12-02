//go:build !functional

package sarama

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	assert "github.com/stretchr/testify/require"
)

type handler struct {
	messageCh chan *ConsumerMessage
}

func (h *handler) Setup(s ConsumerGroupSession) error   { return nil }
func (h *handler) Cleanup(s ConsumerGroupSession) error { return nil }
func (h *handler) ConsumeClaim(sess ConsumerGroupSession, claim ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				// Close can end the claim before the session context is done
				h.messageCh <- &ConsumerMessage{Value: []byte("session done")}
				return nil
			}
			sess.MarkMessage(msg, "")
			h.messageCh <- msg
		case <-sess.Context().Done():
			h.messageCh <- &ConsumerMessage{Value: []byte("session done")}
			return nil
		}
	}
}

func TestNewConsumerGroupFromClient(t *testing.T) {
	t.Run("should not permit nil client", func(t *testing.T) {
		group, err := NewConsumerGroupFromClient("group", nil)
		assert.Nil(t, group)
		assert.Error(t, err)
	})
}

// TestConsumerGroupNewSessionDuringOffsetLoad ensures that the consumer group
// will retry Join and Sync group operations, if it receives a temporary
// OffsetsLoadInProgress error response, in the same way as it would for a
// RebalanceInProgress.
func TestConsumerGroupNewSessionDuringOffsetLoad(t *testing.T) {
	config := NewTestConfig()
	config.ClientID = t.Name()
	config.Version = V2_0_0_0
	config.Consumer.Return.Errors = true
	config.Consumer.Group.Rebalance.Retry.Max = 2
	config.Consumer.Group.Rebalance.Retry.Backoff = 0
	config.Consumer.Offsets.AutoCommit.Enable = false

	broker0 := NewMockBroker(t, 0)
	defer broker0.Close()

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my-topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my-topic", 0, OffsetOldest, 0).
			SetOffset("my-topic", 0, OffsetNewest, 1),
		"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).
			SetCoordinator(CoordinatorGroup, "my-group", broker0),
		"HeartbeatRequest": NewMockHeartbeatResponse(t),
		"JoinGroupRequest": NewMockSequence(
			NewMockJoinGroupResponse(t).SetError(ErrOffsetsLoadInProgress),
			NewMockJoinGroupResponse(t).SetGroupProtocol(RangeBalanceStrategyName),
		),
		"SyncGroupRequest": NewMockSequence(
			NewMockSyncGroupResponse(t).SetError(ErrOffsetsLoadInProgress),
			NewMockSyncGroupResponse(t).SetMemberAssignment(
				&ConsumerGroupMemberAssignment{
					Version: 0,
					Topics: map[string][]int32{
						"my-topic": {0},
					},
				}),
		),
		"OffsetFetchRequest": NewMockOffsetFetchResponse(t).SetOffset(
			"my-group", "my-topic", 0, 0, "", ErrNoError,
		).SetError(ErrNoError),
		"FetchRequest": NewMockSequence(
			NewMockFetchResponse(t, 1).
				SetMessage("my-topic", 0, 0, StringEncoder("foo")),
			NewMockFetchResponse(t, 1).
				SetMessage("my-topic", 0, 1, StringEncoder("bar")),
		),
	})

	group, err := NewConsumerGroup([]string{broker0.Addr()}, "my-group", config)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	h := &handler{make(chan *ConsumerMessage)}
	defer close(h.messageCh)

	go func() {
		topics := []string{"my-topic"}
		if err := group.Consume(ctx, topics, h); err != nil {
			t.Error(err)
		}
	}()

	assert.Equal(t, "foo", string((<-h.messageCh).Value))
	assert.Equal(t, "bar", string((<-h.messageCh).Value))
	go func() {
		if err := group.Close(); err != nil {
			t.Error(err)
		}
	}()
	assert.Equal(t, "session done", string((<-h.messageCh).Value))
}

func TestConsume_RaceTest(t *testing.T) {
	const (
		groupID     = "test-group"
		topic       = "test-topic"
		offsetStart = int64(1234)
	)

	cfg := NewTestConfig()
	cfg.Version = V2_8_1_0
	cfg.Consumer.Return.Errors = true
	cfg.Metadata.Full = true

	seedBroker := NewMockBroker(t, 1)
	defer seedBroker.Close()

	handlerMap := map[string]MockResponse{
		"ApiVersionsRequest": NewMockApiVersionsResponse(t),
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(seedBroker.Addr(), seedBroker.BrokerID()).
			SetError("mismatched-topic", ErrUnknownTopicOrPartition),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset(topic, 0, -1, offsetStart),
		"OffsetFetchRequest": NewMockOffsetFetchResponse(t).
			SetOffset(groupID, topic, 0, offsetStart, "", ErrNoError),
		"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).
			SetCoordinator(CoordinatorGroup, groupID, seedBroker),
		"JoinGroupRequest": NewMockJoinGroupResponse(t),
		"SyncGroupRequest": NewMockSyncGroupResponse(t).SetMemberAssignment(
			&ConsumerGroupMemberAssignment{
				Version:  1,
				Topics:   map[string][]int32{topic: {0}}, // map "test-topic" to partition 0
				UserData: []byte{0x01},
			},
		),
		"HeartbeatRequest": NewMockHeartbeatResponse(t),
	}
	seedBroker.SetHandlerByMap(handlerMap)

	cancelCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Second))

	retryWait := 10 * time.Millisecond
	var err error
	clientRetries := 0
outerFor:
	for {
		_, err = NewConsumerGroup([]string{seedBroker.Addr()}, groupID, cfg)
		if err == nil {
			break
		}

		if retryWait < time.Minute {
			retryWait *= 2
		}

		clientRetries++

		timer := time.NewTimer(retryWait)
		select {
		case <-cancelCtx.Done():
			err = cancelCtx.Err()
			timer.Stop()
			break outerFor
		case <-timer.C:
		}
		timer.Stop()
	}
	if err == nil {
		t.Fatalf("should not proceed to Consume")
	}

	if clientRetries <= 1 {
		t.Errorf("clientRetries = %v; want > 1", clientRetries)
	}

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}

	cancel()
}

// TestConsumerGroupSessionDoesNotRetryForever ensures that an error fetching
// the coordinator decrements the retry attempts and doesn't end up retrying
// forever
func TestConsumerGroupSessionDoesNotRetryForever(t *testing.T) {
	config := NewTestConfig()
	config.ClientID = t.Name()
	config.Version = V2_0_0_0
	config.Consumer.Return.Errors = true
	config.Consumer.Group.Rebalance.Retry.Max = 1
	config.Consumer.Group.Rebalance.Retry.Backoff = 0

	broker0 := NewMockBroker(t, 0)
	defer broker0.Close()

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my-topic", 0, broker0.BrokerID()),
		"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).
			SetError(CoordinatorGroup, "my-group", ErrGroupAuthorizationFailed),
	})

	group, err := NewConsumerGroup([]string{broker0.Addr()}, "my-group", config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = group.Close() }()

	ctx := context.Background()
	h := &handler{}

	var wg sync.WaitGroup
	wg.Add(1)

	var consumeErr error
	go func() {
		defer wg.Done()
		topics := []string{"my-topic"}
		consumeErr = group.Consume(ctx, topics, h)
	}()

	wg.Wait()
	assert.Error(t, consumeErr)
}

func TestConsumerShouldNotRetrySessionIfContextCancelled(t *testing.T) {
	c := &consumerGroup{
		config: NewTestConfig(),
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.newSession(ctx, nil, nil, 1024)
	assert.Equal(t, context.Canceled, err)
	_, err = c.retryJoinSync(ctx, nil, nil, 1024, true)
	assert.Equal(t, context.Canceled, err)
}

// newJoinSyncConsumerGroup starts a mock broker that answers the join/sync
// flow with the given responses and returns the group wired to it.
func newJoinSyncConsumerGroup(t *testing.T, version KafkaVersion, joinResponse, syncResponse MockResponse) (*consumerGroup, *MockBroker) {
	t.Helper()

	config := NewTestConfig()
	config.ClientID = t.Name()
	config.Version = version
	config.Consumer.Group.Rebalance.Retry.Backoff = 0

	broker := NewMockBroker(t, 0)
	t.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()),
		"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).
			SetCoordinator(CoordinatorGroup, "my-group", broker),
		"JoinGroupRequest":  joinResponse,
		"SyncGroupRequest":  syncResponse,
		"LeaveGroupRequest": NewMockLeaveGroupResponse(t),
	})

	group, err := NewConsumerGroup([]string{broker.Addr()}, "my-group", config)
	assert.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, group.Close())
	})

	return group.(*consumerGroup), broker
}

// joinGroupRequests filters the broker history down to the JoinGroup requests.
func joinGroupRequests(broker *MockBroker) []*JoinGroupRequest {
	var requests []*JoinGroupRequest
	for _, exchange := range broker.History() {
		if request, ok := exchange.Request.(*JoinGroupRequest); ok {
			requests = append(requests, request)
		}
	}
	return requests
}

func TestConsumerGroupJoinSync(t *testing.T) {
	t.Run("returns the negotiated assignment and reports retained ownership", func(t *testing.T) {
		c, broker := newJoinSyncConsumerGroup(
			t, V3_2_0_0,
			NewMockJoinGroupResponse(t).
				SetGroupProtocol(RangeBalanceStrategyName).
				SetGenerationId(7).
				SetLeaderId("other-member").
				SetMemberId("member-1"),
			NewMockSyncGroupResponse(t).SetMemberAssignment(
				&ConsumerGroupMemberAssignment{
					Topics: map[string][]int32{"my-topic": {2, 0}},
				},
			),
		)
		c.memberID = "member-1"
		held := &heldAssignment{
			claims:       map[string][]int32{"my-topic": {3, 1}},
			generationID: 6,
		}

		result, err := c.joinSync(t.Context(), []string{"my-topic"}, held, 0)
		assert.NoError(t, err)
		assert.Equal(t, "member-1", result.memberID)
		assert.Equal(t, int32(7), result.generationID)
		assert.Equal(t, map[string][]int32{"my-topic": {0, 2}}, result.claims)
		assert.False(t, result.isLeader)

		requests := joinGroupRequests(broker)
		assert.Len(t, requests, 1)
		assert.Len(t, requests[0].OrderedGroupProtocols, 1)
		metadata := &ConsumerGroupMemberMetadata{}
		assert.NoError(t, decode(requests[0].OrderedGroupProtocols[0].Metadata, metadata, nil))
		assert.Equal(t, []*OwnedPartition{
			{Topic: "my-topic", Partitions: []int32{1, 3}},
		}, metadata.OwnedPartitions)
		assert.Equal(t, int32(6), metadata.GenerationID)
	})

	t.Run("retries unknown membership when no assignment is retained", func(t *testing.T) {
		c, broker := newJoinSyncConsumerGroup(
			t, V3_2_0_0,
			NewMockSequence(
				NewMockJoinGroupResponse(t).SetError(ErrUnknownMemberId),
				NewMockJoinGroupResponse(t).
					SetGroupProtocol(RangeBalanceStrategyName).
					SetMemberId("member-2"),
			),
			NewMockSyncGroupResponse(t),
		)
		c.memberID = "stale-member"

		result, err := c.joinSync(t.Context(), []string{"my-topic"}, nil, 0)
		assert.NoError(t, err)
		assert.Equal(t, "member-2", result.memberID)
		assert.Len(t, joinGroupRequests(broker), 2)
	})

	t.Run("returns unknown membership when retained ownership is lost", func(t *testing.T) {
		c, broker := newJoinSyncConsumerGroup(
			t, V3_2_0_0,
			NewMockJoinGroupResponse(t).SetError(ErrUnknownMemberId),
			NewMockSyncGroupResponse(t),
		)
		c.memberID = "stale-member"

		result, err := c.joinSync(t.Context(), []string{"my-topic"}, &heldAssignment{
			claims:       map[string][]int32{"my-topic": {0}},
			generationID: 4,
		}, 1)
		assert.Nil(t, result)
		assert.ErrorIs(t, err, ErrUnknownMemberId)
		assert.Len(t, joinGroupRequests(broker), 1)
	})

	t.Run("returns illegal generation when sync invalidates retained ownership", func(t *testing.T) {
		c, broker := newJoinSyncConsumerGroup(
			t, V3_2_0_0,
			NewMockJoinGroupResponse(t).
				SetGroupProtocol(RangeBalanceStrategyName).
				SetMemberId("member-3"),
			NewMockSyncGroupResponse(t).SetError(ErrIllegalGeneration),
		)
		c.memberID = "member-3"

		result, err := c.joinSync(t.Context(), []string{"my-topic"}, &heldAssignment{
			claims:       map[string][]int32{"my-topic": {0}},
			generationID: 4,
		}, 1)
		assert.Nil(t, result)
		assert.ErrorIs(t, err, ErrIllegalGeneration)
		assert.Len(t, joinGroupRequests(broker), 1)
	})
	t.Run("a leader assigns the topics it has metadata for when a member subscribes to one without", func(t *testing.T) {
		join := NewMockJoinGroupResponse(t).
			SetGroupProtocol(RangeBalanceStrategyName).
			SetGenerationId(1).
			SetLeaderId("member-1").
			SetMemberId("member-1").
			SetMember("member-1", &ConsumerGroupMemberMetadata{Topics: []string{"my-topic"}}).
			SetMember("member-2", &ConsumerGroupMemberMetadata{Topics: []string{"my-topic", "missing-topic"}})
		syncResponse := NewMockSyncGroupResponse(t).SetMemberAssignment(
			&ConsumerGroupMemberAssignment{Topics: map[string][]int32{"my-topic": {0}}},
		)
		c, broker := newJoinSyncConsumerGroup(t, V3_2_0_0, join, syncResponse)
		c.config.Metadata.Retry.Max = 0
		broker.SetHandlerByMap(map[string]MockResponse{
			"MetadataRequest": NewMockMetadataResponse(t).
				SetBroker(broker.Addr(), broker.BrokerID()).
				SetLeader("my-topic", 0, broker.BrokerID()).
				SetLeader("my-topic", 1, broker.BrokerID()),
			"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).
				SetCoordinator(CoordinatorGroup, "my-group", broker),
			"JoinGroupRequest":  join,
			"SyncGroupRequest":  syncResponse,
			"LeaveGroupRequest": NewMockLeaveGroupResponse(t),
		})

		// a Java leader skips a topic without metadata; failing here fails
		// every generation this member leads
		result, err := c.joinSync(t.Context(), []string{"my-topic"}, nil, 0)
		assert.NoError(t, err)
		assert.True(t, result.isLeader)

		var assigned []int32
		for _, exchange := range broker.History() {
			request, ok := exchange.Request.(*SyncGroupRequest)
			if !ok {
				continue
			}
			for _, block := range request.GroupAssignments {
				assignment := &ConsumerGroupMemberAssignment{}
				assert.NoError(t, decode(block.Assignment, assignment, nil))
				assert.NotContains(t, assignment.Topics, "missing-topic")
				assigned = append(assigned, assignment.Topics["my-topic"]...)
			}
		}
		assert.ElementsMatch(t, []int32{0, 1}, assigned)
	})
}

// TestJoinGroupVersionSelection checks the JoinGroup version picked for each
// Config.Version. 3.1.x should get v7, not v8 (v8 needs 3.2.0, #3585).
func TestJoinGroupVersionSelection(t *testing.T) {
	t.Run("every supported config version can send the version it selects", func(t *testing.T) {
		for _, kv := range SupportedVersions {
			if !kv.IsAtLeast(V0_10_2_0) {
				continue // consumer groups require 0.10.2
			}
			req := NewJoinGroupRequest(kv)
			assert.Truef(t, req.isValidVersion(), "JoinGroup v%d selected for %s is not a valid version", req.Version, kv)
			assert.Truef(t, kv.IsAtLeast(req.requiredVersion()),
				"JoinGroup v%d selected for %s requires %s", req.Version, kv, req.requiredVersion())
		}
	})

	versions := []struct {
		version     KafkaVersion
		wantVersion int16
	}{
		{V2_5_0_0, 7},
		{V3_1_0_0, 7},
		{V3_1_1_0, 7},
		{V3_1_2_0, 7},
		{V3_2_0_0, 8},
	}

	for _, tc := range versions {
		t.Run(tc.version.String(), func(t *testing.T) {
			// answer the initial join with ErrMemberIdRequired so both
			// KIP-394 requests are captured
			c, broker := newJoinSyncConsumerGroup(
				t, tc.version,
				NewMockSequence(
					NewMockJoinGroupResponse(t).SetError(ErrMemberIdRequired).SetMemberId("member-1"),
					NewMockJoinGroupResponse(t).
						SetGroupProtocol(RangeBalanceStrategyName).
						SetMemberId("member-1"),
				),
				NewMockSyncGroupResponse(t),
			)

			_, err := c.joinSync(t.Context(), []string{"my-topic"}, nil, 0)
			assert.NoError(t, err)

			requests := joinGroupRequests(broker)
			assert.Len(t, requests, 2)
			for _, request := range requests {
				assert.Equal(t, tc.wantVersion, request.Version)
			}
		})
	}

	t.Run("the rejoin for a member id repeats the reason", func(t *testing.T) {
		c, broker := newJoinSyncConsumerGroup(
			t, V3_2_0_0,
			NewMockSequence(
				NewMockJoinGroupResponse(t).SetError(ErrMemberIdRequired).SetMemberId("member-1"),
				NewMockJoinGroupResponse(t).
					SetGroupProtocol(RangeBalanceStrategyName).
					SetMemberId("member-1"),
			),
			NewMockSyncGroupResponse(t),
		)
		c.lastSessionCause = ErrRebalanceInProgress

		_, err := c.joinSync(t.Context(), []string{"my-topic"}, nil, 0)
		assert.NoError(t, err)

		requests := joinGroupRequests(broker)
		assert.Len(t, requests, 2)
		for _, request := range requests {
			assert.NotNil(t, request.Reason)
			assert.Equal(t, sessionCauseToReason(ErrRebalanceInProgress), *request.Reason)
		}
		assert.NoError(t, c.lastSessionCause)
	})
}

// strategyWithSubscriptionUserData wraps a BalanceStrategy and adds a
// SubscriptionUserDataBalanceStrategy implementation that returns the
// configured data/error. It also records the topics it was invoked with so
// tests can assert per-cycle invocation.
type strategyWithSubscriptionUserData struct {
	BalanceStrategy
	data   []byte
	err    error
	called [][]string
}

func (s *strategyWithSubscriptionUserData) SubscriptionUserData(topics []string) ([]byte, error) {
	s.called = append(s.called, slices.Clone(topics))
	return s.data, s.err
}

func newSubscriptionMetadataTestGroup(userData []byte, version KafkaVersion) *consumerGroup {
	config := NewTestConfig()
	config.Version = version
	return &consumerGroup{config: config, userData: userData}
}

func TestSubscriptionMetadata(t *testing.T) {
	staticUserData := []byte("static")
	topics := []string{"my-topic"}

	t.Run("strategy without provider uses static user data", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V2_4_0_0)
		meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, nil, defaultGeneration)
		assert.Equal(t, topics, meta.Topics)
		assert.Equal(t, staticUserData, meta.UserData)
	})

	t.Run("provider returning bytes overrides static user data", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V2_4_0_0)
		strategy := &strategyWithSubscriptionUserData{
			BalanceStrategy: NewBalanceStrategyRange(),
			data:            []byte("per-cycle"),
		}
		meta := c.subscriptionMetadata(strategy, topics, nil, defaultGeneration)
		assert.Equal(t, []byte("per-cycle"), meta.UserData)
		assert.Equal(t, [][]string{topics}, strategy.called)
	})

	t.Run("provider returning nil clears static user data", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V2_4_0_0)
		strategy := &strategyWithSubscriptionUserData{
			BalanceStrategy: NewBalanceStrategyRange(),
			data:            nil,
		}
		meta := c.subscriptionMetadata(strategy, topics, nil, defaultGeneration)
		assert.Nil(t, meta.UserData)
	})

	t.Run("provider returning empty slice clears static user data", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V2_4_0_0)
		strategy := &strategyWithSubscriptionUserData{
			BalanceStrategy: NewBalanceStrategyRange(),
			data:            []byte{},
		}
		meta := c.subscriptionMetadata(strategy, topics, nil, defaultGeneration)
		assert.Equal(t, []byte{}, meta.UserData)
	})

	t.Run("provider returning error falls back to static user data", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V2_4_0_0)
		strategy := &strategyWithSubscriptionUserData{
			BalanceStrategy: NewBalanceStrategyRange(),
			data:            []byte("ignored"),
			err:             errors.New("boom"),
		}
		meta := c.subscriptionMetadata(strategy, topics, nil, defaultGeneration)
		assert.Equal(t, staticUserData, meta.UserData)
	})

	t.Run("each strategy in GroupStrategies receives its own user data", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V2_4_0_0)
		s1 := &strategyWithSubscriptionUserData{
			BalanceStrategy: NewBalanceStrategyRange(),
			data:            []byte("from-s1"),
		}
		s2 := &strategyWithSubscriptionUserData{
			BalanceStrategy: NewBalanceStrategyRoundRobin(),
			data:            []byte("from-s2"),
		}
		assert.Equal(t, []byte("from-s1"), c.subscriptionMetadata(s1, topics, nil, defaultGeneration).UserData)
		assert.Equal(t, []byte("from-s2"), c.subscriptionMetadata(s2, topics, nil, defaultGeneration).UserData)
	})

	t.Run("subscription version tracks the configured Kafka version", func(t *testing.T) {
		for _, tc := range []struct {
			version KafkaVersion
			want    int16
		}{
			{V2_3_0_0, 0},
			{V2_4_0_0, 1}, // KIP-429 OwnedPartitions
			{V3_1_0_0, 1},
			{V3_2_0_0, 2}, // KIP-792 GenerationID
			{MaxVersion, 2},
		} {
			c := newSubscriptionMetadataTestGroup(staticUserData, tc.version)
			meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, nil, defaultGeneration)
			assert.Equal(t, tc.want, meta.Version, "for Kafka version %s", tc.version)
		}
	})

	t.Run("rack id is advertised from Kafka 3.5 when configured", func(t *testing.T) {
		rack := "use1-az1"
		for _, tc := range []struct {
			version KafkaVersion
			rackID  string
			want    int16
			wantID  *string
		}{
			{V3_4_0_0, rack, 2, nil},
			{V3_5_0_0, "", 2, nil},
			{V3_5_0_0, rack, 3, &rack}, // KIP-881 RackID
			{MaxVersion, "", 2, nil},
			{MaxVersion, rack, 3, &rack},
		} {
			c := newSubscriptionMetadataTestGroup(staticUserData, tc.version)
			c.config.RackID = tc.rackID
			meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, nil, defaultGeneration)
			assert.Equal(t, tc.want, meta.Version, "for Kafka version %s and rack %q", tc.version, tc.rackID)
			assert.Equal(t, tc.wantID, meta.RackID, "for Kafka version %s and rack %q", tc.version, tc.rackID)
		}
	})

	t.Run("rack id round-trips through the wire format", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V3_5_0_0)
		c.config.RackID = "use1-az1"
		meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, map[string][]int32{"my-topic": {1}}, 7)

		encoded, err := encode(meta, nil)
		assert.NoError(t, err)
		decoded := &ConsumerGroupMemberMetadata{}
		assert.NoError(t, decode(encoded, decoded, nil))

		assert.Equal(t, meta, decoded)
	})

	t.Run("owned partitions are reported sorted by topic and partition", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V3_2_0_0)
		owned := map[string][]int32{"b-topic": {2, 0, 1}, "a-topic": {5}}
		meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, owned, 7)
		assert.Equal(t, []*OwnedPartition{
			{Topic: "a-topic", Partitions: []int32{5}},
			{Topic: "b-topic", Partitions: []int32{0, 1, 2}},
		}, meta.OwnedPartitions)
		assert.Equal(t, int32(7), meta.GenerationID)
	})

	t.Run("owning nothing reports no partitions", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V3_2_0_0)
		meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, nil, defaultGeneration)
		assert.Empty(t, meta.OwnedPartitions)
		assert.Equal(t, int32(defaultGeneration), meta.GenerationID)
	})

	t.Run("owned partitions round-trip through the wire format", func(t *testing.T) {
		c := newSubscriptionMetadataTestGroup(staticUserData, V3_2_0_0)
		owned := map[string][]int32{"my-topic": {0, 3}}
		meta := c.subscriptionMetadata(NewBalanceStrategyRange(), topics, owned, 7)

		encoded, err := encode(meta, nil)
		assert.NoError(t, err)
		decoded := &ConsumerGroupMemberMetadata{}
		assert.NoError(t, decode(encoded, decoded, nil))

		assert.Equal(t, meta.Version, decoded.Version)
		assert.Equal(t, meta.Topics, decoded.Topics)
		assert.Equal(t, meta.OwnedPartitions, decoded.OwnedPartitions)
		assert.Equal(t, meta.GenerationID, decoded.GenerationID)
	})
}

// drainHandler is a ConsumerGroupHandler that drains messages without blocking.
type drainHandler struct{}

func (*drainHandler) Setup(_ ConsumerGroupSession) error   { return nil }
func (*drainHandler) Cleanup(_ ConsumerGroupSession) error { return nil }
func (*drainHandler) ConsumeClaim(_ ConsumerGroupSession, claim ConsumerGroupClaim) error {
	for range claim.Messages() {
	}
	return nil
}

// causeHandler is a ConsumerGroupHandler that captures the context.Cause when
// the session context is canceled.
type causeHandler struct {
	causeCh chan error
}

func (h *causeHandler) Setup(_ ConsumerGroupSession) error { return nil }
func (h *causeHandler) Cleanup(_ ConsumerGroupSession) error {
	close(h.causeCh)
	return nil
}
func (h *causeHandler) ConsumeClaim(sess ConsumerGroupSession, claim ConsumerGroupClaim) error {
	<-sess.Context().Done()
	h.causeCh <- context.Cause(sess.Context())
	return nil
}

// mockJoinGroupCapture wraps a MockJoinGroupResponse and records the Reason
// from each incoming JoinGroupRequest.
type mockJoinGroupCapture struct {
	inner    MockResponse
	mu       sync.Mutex
	reasons  []*string
	captured chan struct{} // closed when len(reasons) >= want
	want     int
}

func (m *mockJoinGroupCapture) For(reqBody versionedDecoder) encoderWithHeader {
	req := reqBody.(*JoinGroupRequest)
	m.mu.Lock()
	m.reasons = append(m.reasons, req.Reason)
	if len(m.reasons) >= m.want {
		select {
		case <-m.captured:
		default:
			close(m.captured)
		}
	}
	m.mu.Unlock()
	return m.inner.For(reqBody)
}

// mockLeaveGroupCapture wraps a MockLeaveGroupResponse and records the Reason
// from each incoming LeaveGroupRequest member.
type mockLeaveGroupCapture struct {
	inner    MockResponse
	mu       sync.Mutex
	reasons  []*string
	captured chan struct{} // closed after first LeaveGroup
}

func (m *mockLeaveGroupCapture) For(reqBody versionedDecoder) encoderWithHeader {
	req := reqBody.(*LeaveGroupRequest)
	m.mu.Lock()
	for _, member := range req.Members {
		m.reasons = append(m.reasons, member.Reason)
	}
	select {
	case <-m.captured:
	default:
		close(m.captured)
	}
	m.mu.Unlock()
	return m.inner.For(reqBody)
}

// mockHeartbeatRebalanceResponse returns ErrNoError for the first N heartbeats,
// then ErrRebalanceInProgress for all subsequent heartbeats.
type mockHeartbeatRebalanceResponse struct {
	t           TestReporter
	mu          sync.Mutex
	successLeft int
}

func (m *mockHeartbeatRebalanceResponse) For(reqBody versionedDecoder) encoderWithHeader {
	req := reqBody.(*HeartbeatRequest)
	resp := &HeartbeatResponse{Version: req.version()}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.successLeft > 0 {
		m.successLeft--
	} else {
		resp.Err = ErrRebalanceInProgress
	}
	return resp
}

// groupBrokerHandlers returns the full handler map a single-broker consumer
// group needs to form and consume "my-topic" as "my-group": partitions
// [0,partitions) led by the broker, one message on partition 0, and a plain
// range join/sync giving the member every partition. overrides replace
// individual entries.
func groupBrokerHandlers(t *testing.T, broker *MockBroker, partitions int32, overrides map[string]MockResponse) map[string]MockResponse {
	allPartitions := make([]int32, partitions)
	metadata := NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID())
	offsets := NewMockOffsetResponse(t)
	offsetFetch := NewMockOffsetFetchResponse(t).SetError(ErrNoError)
	for p := range partitions {
		allPartitions[p] = p
		metadata = metadata.SetLeader("my-topic", p, broker.BrokerID())
		offsets = offsets.SetOffset("my-topic", p, OffsetOldest, 0).SetOffset("my-topic", p, OffsetNewest, 1)
		offsetFetch = offsetFetch.SetOffset("my-group", "my-topic", p, 0, "", ErrNoError)
	}
	handlers := map[string]MockResponse{
		"MetadataRequest":        metadata,
		"OffsetRequest":          offsets,
		"OffsetFetchRequest":     offsetFetch,
		"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).SetCoordinator(CoordinatorGroup, "my-group", broker),
		"HeartbeatRequest":       NewMockHeartbeatResponse(t),
		"JoinGroupRequest": NewMockJoinGroupResponse(t).
			SetGroupProtocol(RangeBalanceStrategyName).
			SetMemberId("test-member"),
		"SyncGroupRequest": NewMockSyncGroupResponse(t).SetMemberAssignment(
			&ConsumerGroupMemberAssignment{
				Version: 0,
				Topics:  map[string][]int32{"my-topic": allPartitions},
			}),
		"LeaveGroupRequest":   NewMockLeaveGroupResponse(t),
		"OffsetCommitRequest": NewMockOffsetCommitResponse(t),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my-topic", 0, 0, StringEncoder("foo")),
	}
	maps.Copy(handlers, overrides)
	return handlers
}

func TestConsumerGroupSessionCancelCause_Rebalance(t *testing.T) {
	config := NewTestConfig()
	config.ClientID = t.Name()
	config.Version = V2_0_0_0
	config.Consumer.Return.Errors = true
	config.Consumer.Group.Rebalance.Retry.Max = 2
	config.Consumer.Group.Rebalance.Retry.Backoff = 0
	config.Consumer.Offsets.AutoCommit.Enable = false
	config.Consumer.Group.Heartbeat.Interval = 50 * time.Millisecond

	broker0 := NewMockBroker(t, 0)
	defer broker0.Close()

	broker0.SetHandlerByMap(groupBrokerHandlers(t, broker0, 1, map[string]MockResponse{
		"HeartbeatRequest": &mockHeartbeatRebalanceResponse{t: t, successLeft: 1},
	}))

	group, err := NewConsumerGroup([]string{broker0.Addr()}, "my-group", config)
	if err != nil {
		t.Fatal(err)
	}

	h := &causeHandler{causeCh: make(chan error, 1)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer func() { _ = group.Close() }()

	go func() {
		_ = group.Consume(ctx, []string{"my-topic"}, h)
	}()

	var causes []error
	for cause := range h.causeCh {
		causes = append(causes, cause)
	}
	assert.Len(t, causes, 1, "expected exactly one cancellation cause")
	assert.ErrorIs(t, causes[0], ErrRebalanceInProgress)
}

func TestConsumerGroupReason(t *testing.T) {
	setup := func(t *testing.T, overrides map[string]MockResponse) (*MockBroker, ConsumerGroup) {
		t.Helper()
		config := NewTestConfig()
		config.ClientID = t.Name()
		config.Version = V3_2_0_0
		config.Consumer.Return.Errors = true
		config.Consumer.Group.Rebalance.Retry.Max = 0
		config.Consumer.Group.Rebalance.Retry.Backoff = 0
		config.Consumer.Offsets.AutoCommit.Enable = false
		config.Consumer.Group.Heartbeat.Interval = 50 * time.Millisecond

		broker0 := NewMockBroker(t, 0)
		handlers := map[string]MockResponse{
			"HeartbeatRequest": &mockHeartbeatRebalanceResponse{t: t, successLeft: 1},
		}
		maps.Copy(handlers, overrides)
		broker0.SetHandlerByMap(groupBrokerHandlers(t, broker0, 1, handlers))

		group, err := NewConsumerGroup([]string{broker0.Addr()}, "my-group", config)
		assert.NoError(t, err)
		return broker0, group
	}

	t.Run("JoinGroup carries reason from previous session", func(t *testing.T) {
		joinCapture := &mockJoinGroupCapture{
			inner: NewMockJoinGroupResponse(t).
				SetGroupProtocol(RangeBalanceStrategyName).
				SetMemberId("test-member"),
			captured: make(chan struct{}),
			want:     2,
		}
		broker0, group := setup(t, map[string]MockResponse{
			"JoinGroupRequest": joinCapture,
		})
		defer broker0.Close()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 2 {
				_ = group.Consume(ctx, []string{"my-topic"}, &drainHandler{})
			}
		}()

		select {
		case <-joinCapture.captured:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for second JoinGroup")
		}
		cancel()
		<-done
		_ = group.Close()

		joinCapture.mu.Lock()
		defer joinCapture.mu.Unlock()
		assert.Len(t, joinCapture.reasons, 2)
		assert.Nil(t, joinCapture.reasons[0], "first JoinGroup should have no reason")
		assert.NotNil(t, joinCapture.reasons[1], "second JoinGroup should carry reason")
		assert.Equal(t, "group is rebalancing", *joinCapture.reasons[1])
	})

	t.Run("LeaveGroup sends closing reason", func(t *testing.T) {
		leaveCapture := &mockLeaveGroupCapture{
			inner:    NewMockLeaveGroupResponse(t),
			captured: make(chan struct{}),
		}
		broker0, group := setup(t, map[string]MockResponse{
			"LeaveGroupRequest": leaveCapture,
		})
		defer broker0.Close()

		_ = group.Consume(t.Context(), []string{"my-topic"}, &drainHandler{})
		_ = group.Close()

		leaveCapture.mu.Lock()
		defer leaveCapture.mu.Unlock()
		assert.Len(t, leaveCapture.reasons, 1)
		assert.NotNil(t, leaveCapture.reasons[0], "LeaveGroup should carry reason")
		assert.Equal(t, "the consumer is being closed", *leaveCapture.reasons[0])
	})
}

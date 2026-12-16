//go:build !functional

package sarama

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func initOffsetManagerWithBackoffFunc(
	t *testing.T,
	retention time.Duration,
	backoffFunc func(retries, maxRetries int) time.Duration, config *Config,
) (om OffsetManager, testClient Client, broker, coordinator *MockBroker) {
	config.Metadata.Retry.Max = 1
	if backoffFunc != nil {
		config.Metadata.Retry.BackoffFunc = backoffFunc
	}
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Millisecond
	config.Version = V0_9_0_0
	if retention > 0 {
		config.Consumer.Offsets.Retention = retention
	}

	broker = NewMockBroker(t, 1)
	coordinator = NewMockBroker(t, 2)

	seedMeta := new(MetadataResponse)
	seedMeta.AddBroker(coordinator.Addr(), coordinator.BrokerID())
	seedMeta.AddTopicPartition("my_topic", 0, 1, []int32{}, []int32{}, []int32{}, ErrNoError)
	seedMeta.AddTopicPartition("my_topic", 1, 1, []int32{}, []int32{}, []int32{}, ErrNoError)
	broker.Returns(seedMeta)

	var err error
	testClient, err = NewClient([]string{broker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	coordinator.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   coordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: coordinator.Port(),
	})

	om, err = NewOffsetManagerFromClient("group", testClient)
	if err != nil {
		t.Fatal(err)
	}

	return om, testClient, broker, coordinator
}

func initOffsetManager(t *testing.T, retention time.Duration) (om OffsetManager,
	testClient Client, broker, coordinator *MockBroker,
) {
	return initOffsetManagerWithBackoffFunc(t, retention, nil, NewTestConfig())
}

func initPartitionOffsetManager(t *testing.T, om OffsetManager,
	coordinator *MockBroker, initialOffset int64, metadata string,
) PartitionOffsetManager {
	fetchResponse := new(OffsetFetchResponse)
	fetchResponse.AddBlock("my_topic", 0, &OffsetFetchResponseBlock{
		Err:      ErrNoError,
		Offset:   initialOffset,
		Metadata: metadata,
	})
	coordinator.Returns(fetchResponse)

	pom, err := om.ManagePartition("my_topic", 0)
	if err != nil {
		t.Fatal(err)
	}

	return pom
}

func TestNewOffsetManager(t *testing.T) {
	seedBroker := NewMockBroker(t, 1)
	metadataResponse := new(MetadataResponse)
	metadataResponse.AddBroker(seedBroker.Addr(), seedBroker.BrokerID())
	seedBroker.Returns(metadataResponse)
	findCoordResponse := new(FindCoordinatorResponse)
	findCoordResponse.Coordinator = &Broker{id: seedBroker.brokerID, addr: seedBroker.Addr()}
	seedBroker.Returns(findCoordResponse)
	defer seedBroker.Close()

	testClient, err := NewClient([]string{seedBroker.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	om, err := NewOffsetManagerFromClient("group", testClient)
	if err != nil {
		t.Error(err)
	}
	safeClose(t, om)
	safeClose(t, testClient)

	_, err = NewOffsetManagerFromClient("group", testClient)
	if !errors.Is(err, ErrClosedClient) {
		t.Errorf("Error expected for closed client; actual value: %v", err)
	}
}

// Test that the correct sequence of offset commit messages is sent to a broker when
// multiple goroutines for a group are committing offsets at the same time
func TestOffsetManagerCommitSequence(t *testing.T) {
	lastOffset := make(map[int32]int64)
	var outOfOrder atomic.Pointer[string]
	seedBroker := NewMockBroker(t, 1)
	defer seedBroker.Close()
	seedBroker.SetHandlerFuncByMap(map[string]requestHandlerFunc{
		"MetadataRequest": func(req *request) encoderWithHeader {
			resp := new(MetadataResponse)
			resp.AddBroker(seedBroker.Addr(), seedBroker.BrokerID())
			return resp
		},
		"FindCoordinatorRequest": func(req *request) encoderWithHeader {
			resp := new(FindCoordinatorResponse)
			resp.Coordinator = &Broker{id: seedBroker.brokerID, addr: seedBroker.Addr()}
			return resp
		},
		"OffsetFetchRequest": func(r *request) encoderWithHeader {
			req := r.body.(*OffsetFetchRequest)
			resp := new(OffsetFetchResponse)
			resp.Blocks = map[string]map[int32]*OffsetFetchResponseBlock{}
			for topic, partitions := range req.partitions {
				for _, partition := range partitions {
					if _, ok := resp.Blocks[topic]; !ok {
						resp.Blocks[topic] = map[int32]*OffsetFetchResponseBlock{}
					}
					resp.Blocks[topic][partition] = &OffsetFetchResponseBlock{
						Offset: 0,
						Err:    ErrNoError,
					}
				}
			}
			return resp
		},
		"OffsetCommitRequest": func(r *request) encoderWithHeader {
			req := r.body.(*OffsetCommitRequest)
			if outOfOrder.Load() == nil {
				for partition, offset := range req.blocks["topic"] {
					last := lastOffset[partition]
					if last > offset.offset {
						msg := fmt.Sprintf("out of order commit to partition %d, current committed offset: %d, offset in request: %d",
							partition, last, offset.offset)
						outOfOrder.Store(&msg)
					}
					lastOffset[partition] = offset.offset
				}
			}

			// Potentially yield, to try and avoid each Go routine running sequentially to completion
			runtime.Gosched()

			resp := new(OffsetCommitResponse)
			resp.Errors = map[string]map[int32]KError{}
			resp.Errors["topic"] = map[int32]KError{}
			for partition := range req.blocks["topic"] {
				resp.Errors["topic"][partition] = ErrNoError
			}
			return resp
		},
	})
	testClient, err := NewClient([]string{seedBroker.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer safeClose(t, testClient)
	om, err := NewOffsetManagerFromClient("group", testClient)
	if err != nil {
		t.Fatal(err)
	}
	defer safeClose(t, om)

	const numPartitions = 10
	const commitsPerPartition = 1000

	var wg sync.WaitGroup
	for p := range numPartitions {
		pom, err := om.ManagePartition("topic", int32(p))
		if err != nil {
			t.Fatal(err)
		}

		wg.Go(func() {
			for c := range commitsPerPartition {
				pom.MarkOffset(int64(c+1), "")
				om.Commit()
			}
		})
	}

	wg.Wait()
	errMsg := outOfOrder.Load()
	if errMsg != nil {
		t.Error(*errMsg)
	}
}

// Test that concurrent Commit() calls do not deadlock when the coordinator
// returns errors that trigger releaseCoordinator while other goroutines are
// in constructRequest or coordinator(). This reproduces the lock ordering
// issue from https://github.com/IBM/sarama/issues/3191 where four goroutines
// form a cycle: broker.lock -> pomsLock -> brokerLock -> broker.lock.
func TestOffsetManagerCommitConcurrentDeadlock(t *testing.T) {
	seedBroker := NewMockBroker(t, 1)
	defer seedBroker.Close()

	coordinatorBroker := NewMockBroker(t, 2)
	defer coordinatorBroker.Close()

	findCoordDelay := 500 * time.Microsecond
	seedBroker.SetHandlerFuncByMap(map[string]requestHandlerFunc{
		"MetadataRequest": func(req *request) encoderWithHeader {
			resp := new(MetadataResponse)
			resp.AddBroker(coordinatorBroker.Addr(), coordinatorBroker.BrokerID())
			return resp
		},
		"FindCoordinatorRequest": func(req *request) encoderWithHeader {
			// slow coordinator lookup increases the window where brokerLock
			// is held in coordinator(), while LeastLoadedBroker calls
			// ResponseSize (which needs broker.lock), widening the
			// deadlock window
			time.Sleep(findCoordDelay)
			resp := new(FindCoordinatorResponse)
			resp.Coordinator = &Broker{id: coordinatorBroker.brokerID, addr: coordinatorBroker.Addr()}
			return resp
		},
	})

	var commitCount atomic.Int64
	coordinatorBroker.SetHandlerFuncByMap(map[string]requestHandlerFunc{
		"ConsumerMetadataRequest": func(req *request) encoderWithHeader {
			return &ConsumerMetadataResponse{
				CoordinatorID:   coordinatorBroker.BrokerID(),
				CoordinatorHost: "127.0.0.1",
				CoordinatorPort: coordinatorBroker.Port(),
			}
		},
		"FindCoordinatorRequest": func(req *request) encoderWithHeader {
			time.Sleep(findCoordDelay)
			resp := new(FindCoordinatorResponse)
			resp.Coordinator = &Broker{id: coordinatorBroker.brokerID, addr: coordinatorBroker.Addr()}
			return resp
		},
		"OffsetFetchRequest": func(r *request) encoderWithHeader {
			req := r.body.(*OffsetFetchRequest)
			resp := new(OffsetFetchResponse)
			resp.Blocks = map[string]map[int32]*OffsetFetchResponseBlock{}
			for topic, partitions := range req.partitions {
				for _, partition := range partitions {
					if _, ok := resp.Blocks[topic]; !ok {
						resp.Blocks[topic] = map[int32]*OffsetFetchResponseBlock{}
					}
					resp.Blocks[topic][partition] = &OffsetFetchResponseBlock{
						Offset: 0,
						Err:    ErrNoError,
					}
				}
			}
			return resp
		},
		"OffsetCommitRequest": func(r *request) encoderWithHeader {
			req := r.body.(*OffsetCommitRequest)
			runtime.Gosched()
			resp := new(OffsetCommitResponse)
			resp.Errors = map[string]map[int32]KError{}

			// always return ErrNotCoordinatorForConsumer to trigger
			// releaseCoordinator in handleResponse, which acquires
			// brokerLock while holding pomsLock, creating the conditions
			// for the four-goroutine deadlock cycle
			commitCount.Add(1)
			for topic, partitions := range req.blocks {
				resp.Errors[topic] = map[int32]KError{}
				for partition := range partitions {
					resp.Errors[topic][partition] = ErrNotCoordinatorForConsumer
				}
			}
			return resp
		},
	})

	config := NewTestConfig()
	config.Consumer.Offsets.AutoCommit.Enable = false
	config.Version = V0_9_0_0

	testClient, err := NewClient([]string{seedBroker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}
	defer safeClose(t, testClient)

	om, err := NewOffsetManagerFromClient("group", testClient)
	if err != nil {
		t.Fatal(err)
	}
	defer safeClose(t, om)

	const numPartitions = 4
	const commitsPerGoroutine = 200
	poms := make([]PartitionOffsetManager, numPartitions)
	for p := range numPartitions {
		pom, err := om.ManagePartition("topic", int32(p))
		if err != nil {
			t.Fatal(err)
		}
		poms[p] = pom
	}

	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for p := range numPartitions {
			pom := poms[p]
			wg.Go(func() {
				for c := range commitsPerGoroutine {
					pom.MarkOffset(int64(c+1), "")
					om.Commit()
				}
			})
		}
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("deadlock detected: concurrent Commit() calls did not complete within timeout")
	}
}

var offsetsautocommitTestTable = []struct {
	name   string
	set    bool // if given will override default configuration for Consumer.Offsets.AutoCommit.Enable
	enable bool
}{
	{
		"AutoCommit (default)",
		false, // use default
		true,
	},
	{
		"AutoCommit Enabled",
		true,
		true,
	},
	{
		"AutoCommit Disabled",
		true,
		false,
	},
}

func TestNewOffsetManagerOffsetsAutoCommit(t *testing.T) {
	// Tests to validate configuration of `Consumer.Offsets.AutoCommit.Enable`
	for _, tt := range offsetsautocommitTestTable {
		t.Run(tt.name, func(t *testing.T) {
			config := NewTestConfig()
			if tt.set {
				config.Consumer.Offsets.AutoCommit.Enable = tt.enable
			}
			om, testClient, broker, coordinator := initOffsetManagerWithBackoffFunc(t, 0, nil, config)
			defer broker.Close()
			defer coordinator.Close()
			pom := initPartitionOffsetManager(t, om, coordinator, 5, "original_meta")

			// Wait long enough for the test not to fail..
			timeout := 50 * config.Consumer.Offsets.AutoCommit.Interval

			called := make(chan none)

			ocResponse := new(OffsetCommitResponse)
			ocResponse.AddError("my_topic", 0, ErrNoError)
			handler := func(req *request) (res encoderWithHeader) {
				close(called)
				return ocResponse
			}
			coordinator.setHandler(handler)

			// Should force an offset commit, if auto-commit is enabled.
			expected := int64(1)
			pom.ResetOffset(expected, "modified_meta")
			_, _ = pom.NextOffset()

			select {
			case <-called:
				// OffsetManager called on the wire.
				if !config.Consumer.Offsets.AutoCommit.Enable {
					t.Errorf("Received request for: %s when AutoCommit is disabled", tt.name)
				}
			case <-time.After(timeout):
				// Timeout waiting for OffsetManager to call on the wire.
				if config.Consumer.Offsets.AutoCommit.Enable {
					t.Errorf("No request received for: %s after waiting for %v", tt.name, timeout)
				}
			}

			// !! om must be closed before the pom so pom.release() is called before pom.Close()
			safeClose(t, om)
			safeClose(t, pom)
			safeClose(t, testClient)
		})
	}
}

func TestNewOffsetManagerOffsetsManualCommit(t *testing.T) {
	// Tests to validate configuration when `Consumer.Offsets.AutoCommit.Enable` is false
	config := NewTestConfig()
	config.Consumer.Offsets.AutoCommit.Enable = false

	om, testClient, broker, coordinator := initOffsetManagerWithBackoffFunc(t, 0, nil, config)
	defer broker.Close()
	defer coordinator.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "original_meta")

	// Wait long enough for the test not to fail..
	timeout := 50 * config.Consumer.Offsets.AutoCommit.Interval

	ocResponse := new(OffsetCommitResponse)
	ocResponse.AddError("my_topic", 0, ErrNoError)
	called := make(chan none)
	handler := func(req *request) (res encoderWithHeader) {
		close(called)
		return ocResponse
	}
	coordinator.setHandler(handler)

	// Should not trigger an auto-commit
	expected := int64(1)
	pom.ResetOffset(expected, "modified_meta")
	_, _ = pom.NextOffset()

	select {
	case <-called:
		// OffsetManager called on the wire.
		t.Errorf("Received request when AutoCommit is disabled")
	case <-time.After(timeout):
		// Timeout waiting for OffsetManager to call on the wire.
		// OK
	}

	// Setup again to test manual commit
	called = make(chan none)

	om.Commit()

	select {
	case <-called:
		// OffsetManager called on the wire.
		// OK
	case <-time.After(timeout):
		// Timeout waiting for OffsetManager to call on the wire.
		t.Errorf("No request received for after waiting for %v", timeout)
	}

	// !! om must be closed before the pom so pom.release() is called before pom.Close()
	safeClose(t, om)
	safeClose(t, pom)
	safeClose(t, testClient)
}

// Test recovery from ErrNotCoordinatorForConsumer
// on first fetchInitialOffset call
func TestOffsetManagerFetchInitialFail(t *testing.T) {
	var retryCount atomic.Int32
	backoff := func(retries, maxRetries int) time.Duration {
		retryCount.Add(1)
		return 0
	}
	om, testClient, broker, coordinator := initOffsetManagerWithBackoffFunc(t, 0, backoff, NewTestConfig())
	defer broker.Close()
	defer coordinator.Close()

	// Error on first fetchInitialOffset call
	responseBlock := OffsetFetchResponseBlock{
		Err:      ErrNotCoordinatorForConsumer,
		Offset:   5,
		Metadata: "test_meta",
	}

	fetchResponse := new(OffsetFetchResponse)
	fetchResponse.AddBlock("my_topic", 0, &responseBlock)
	coordinator.Returns(fetchResponse)

	// Refresh coordinator
	newCoordinator := NewMockBroker(t, 3)
	defer newCoordinator.Close()
	coordinator.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   newCoordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: newCoordinator.Port(),
	})

	// Second fetchInitialOffset call is fine
	fetchResponse2 := new(OffsetFetchResponse)
	responseBlock2 := responseBlock
	responseBlock2.Err = ErrNoError
	fetchResponse2.AddBlock("my_topic", 0, &responseBlock2)
	newCoordinator.Returns(fetchResponse2)

	pom, err := om.ManagePartition("my_topic", 0)
	require.NoError(t, err)

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)

	require.NotZero(t, retryCount.Load(), "expected the retry to back off")
}

// Test fetchInitialOffset retry on ErrOffsetsLoadInProgress
func TestOffsetManagerFetchInitialLoadInProgress(t *testing.T) {
	var retryCount atomic.Int32
	backoff := func(retries, maxRetries int) time.Duration {
		retryCount.Add(1)
		return 0
	}
	om, testClient, broker, coordinator := initOffsetManagerWithBackoffFunc(t, 0, backoff, NewTestConfig())
	defer broker.Close()
	defer coordinator.Close()

	// Error on first fetchInitialOffset call
	responseBlock := OffsetFetchResponseBlock{
		Err:      ErrOffsetsLoadInProgress,
		Offset:   5,
		Metadata: "test_meta",
	}

	fetchResponse := new(OffsetFetchResponse)
	fetchResponse.AddBlock("my_topic", 0, &responseBlock)
	coordinator.Returns(fetchResponse)

	// Second fetchInitialOffset call is fine
	fetchResponse2 := new(OffsetFetchResponse)
	responseBlock2 := responseBlock
	responseBlock2.Err = ErrNoError
	fetchResponse2.AddBlock("my_topic", 0, &responseBlock2)
	coordinator.Returns(fetchResponse2)

	pom, err := om.ManagePartition("my_topic", 0)
	if err != nil {
		t.Error(err)
	}

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)

	if retryCount.Load() == 0 {
		t.Fatal("Expected at least one retry")
	}
}

// A read_committed consumer must not start from a committed offset while a
// transactional offset commit for the partition is still pending.
func TestOffsetManagerFetchInitialStable(t *testing.T) {
	newStableTest := func(t *testing.T, offsetFetch requestHandlerFunc, apiVersions []ApiVersionsResponseKey) PartitionOffsetManager {
		t.Helper()
		seedBroker := NewMockBroker(t, 1)
		t.Cleanup(seedBroker.Close)
		handlers := map[string]requestHandlerFunc{
			"MetadataRequest": func(req *request) encoderWithHeader {
				resp := &MetadataResponse{Version: req.body.version()}
				resp.AddBroker(seedBroker.Addr(), seedBroker.BrokerID())
				return resp
			},
			"FindCoordinatorRequest": func(req *request) encoderWithHeader {
				resp := &FindCoordinatorResponse{Version: req.body.version()}
				resp.Coordinator = &Broker{id: seedBroker.brokerID, addr: seedBroker.Addr()}
				return resp
			},
			"OffsetFetchRequest": offsetFetch,
		}
		config := NewTestConfig()
		if apiVersions != nil {
			config.ApiVersionsRequest = true
			handlers["ApiVersionsRequest"] = func(r *request) encoderWithHeader {
				return &ApiVersionsResponse{Version: r.body.version(), ApiKeys: apiVersions}
			}
		}
		seedBroker.SetHandlerFuncByMap(handlers)

		config.Version = V2_5_0_0
		config.Consumer.IsolationLevel = ReadCommitted
		config.Metadata.Retry.Backoff = 0
		testClient, err := NewClient([]string{seedBroker.Addr()}, config)
		require.NoError(t, err)
		t.Cleanup(func() { safeClose(t, testClient) })
		om, err := NewOffsetManagerFromClient("group", testClient)
		require.NoError(t, err)
		t.Cleanup(func() { safeClose(t, om) })

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		t.Cleanup(func() { safeClose(t, pom) })
		return pom
	}

	t.Run("waits for a pending transactional offset", func(t *testing.T) {
		var unstable atomic.Int32
		// offset 5 is committed and a transaction's offset 6 is pending; the
		// commit marker lands after the first UNSTABLE_OFFSET_COMMIT
		pom := newStableTest(t, func(r *request) encoderWithHeader {
			req := r.body.(*OffsetFetchRequest)
			resp := &OffsetFetchResponse{Version: req.Version}
			block := &OffsetFetchResponseBlock{Offset: 5, LeaderEpoch: -1}
			switch {
			case req.RequireStable && unstable.Load() == 0:
				unstable.Add(1)
				block = &OffsetFetchResponseBlock{Offset: -1, LeaderEpoch: -1, Err: ErrUnstableOffsetCommit}
			case unstable.Load() > 0:
				block.Offset = 6
			}
			resp.AddBlock("my_topic", 0, block)
			return resp
		}, nil)

		offset, _ := pom.NextOffset()
		require.EqualValues(t, 6, offset, "started before the pending transactional offset was committed")
	})

	t.Run("fetches without RequireStable from a broker before 2.5", func(t *testing.T) {
		var fetched atomic.Pointer[OffsetFetchRequest]
		pom := newStableTest(t, func(r *request) encoderWithHeader {
			req := r.body.(*OffsetFetchRequest)
			fetched.Store(req)
			resp := &OffsetFetchResponse{Version: req.Version}
			resp.AddBlock("my_topic", 0, &OffsetFetchResponseBlock{Offset: 5, LeaderEpoch: -1})
			return resp
		}, []ApiVersionsResponseKey{
			{ApiKey: apiKeyMetadata, MaxVersion: 9},
			{ApiKey: apiKeyOffsetFetch, MaxVersion: 6},
			{ApiKey: apiKeyFindCoordinator, MaxVersion: 3},
			{ApiKey: apiKeyApiVersions, MaxVersion: 3},
		})

		offset, _ := pom.NextOffset()
		require.EqualValues(t, 5, offset)
		req := fetched.Load()
		require.NotNil(t, req)
		require.EqualValues(t, 6, req.Version)
		require.False(t, req.RequireStable)
	})
}

// fetchInitialOffset must retry when OffsetFetchResponse v2+ surfaces a
// retriable coordinator error at the top level with no per-partition blocks
func TestOffsetManagerFetchInitialTopLevelErr(t *testing.T) {
	config := NewTestConfig()
	config.Metadata.Retry.Max = 1
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Millisecond
	// V0_10_2_0 is the first version that negotiates OffsetFetch v2,
	// which carries a top-level error code
	config.Version = V0_10_2_0

	broker := NewMockBroker(t, 1)
	defer broker.Close()
	coordinator := NewMockBroker(t, 2)
	defer coordinator.Close()

	seedMeta := new(MetadataResponse)
	seedMeta.AddBroker(coordinator.Addr(), coordinator.BrokerID())
	seedMeta.AddTopicPartition("my_topic", 0, 1, []int32{}, []int32{}, []int32{}, ErrNoError)
	broker.Returns(seedMeta)

	testClient, err := NewClient([]string{broker.Addr()}, config)
	require.NoError(t, err)

	coordinator.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   coordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: coordinator.Port(),
	})

	om, err := NewOffsetManagerFromClient("group", testClient)
	require.NoError(t, err)

	// first OffsetFetch reports NOT_COORDINATOR at the top level with no blocks
	coordinator.Returns(&OffsetFetchResponse{Version: 2, Err: ErrNotCoordinatorForConsumer})

	newCoordinator := NewMockBroker(t, 3)
	defer newCoordinator.Close()
	coordinator.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   newCoordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: newCoordinator.Port(),
	})

	okResp := &OffsetFetchResponse{Version: 2}
	okResp.AddBlock("my_topic", 0, &OffsetFetchResponseBlock{
		Err: ErrNoError, Offset: 5, Metadata: "test_meta",
	})
	newCoordinator.Returns(okResp)

	pom, err := om.ManagePartition("my_topic", 0)
	require.NoError(t, err)

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

func TestPartitionOffsetManagerInitialOffset(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, 0)
	defer broker.Close()
	defer coordinator.Close()
	testClient.Config().Consumer.Offsets.Initial = OffsetOldest

	// Kafka returns -1 if no offset has been stored for this partition yet.
	pom := initPartitionOffsetManager(t, om, coordinator, -1, "")

	offset, meta := pom.NextOffset()
	if offset != OffsetOldest {
		t.Errorf("Expected offset 5. Actual: %v", offset)
	}
	if meta != "" {
		t.Errorf("Expected metadata to be empty. Actual: %q", meta)
	}

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

func TestPartitionOffsetManagerNextOffset(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, 0)
	defer broker.Close()
	defer coordinator.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "test_meta")

	offset, meta := pom.NextOffset()
	if offset != 5 {
		t.Errorf("Expected offset 5. Actual: %v", offset)
	}
	if meta != "test_meta" {
		t.Errorf("Expected metadata \"test_meta\". Actual: %q", meta)
	}

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

func TestPartitionOffsetManagerResetOffset(t *testing.T) {
	t.Run("returns the reset offset and metadata", func(t *testing.T) {
		om, testClient, broker, coordinator := initOffsetManager(t, 0)
		defer broker.Close()
		defer coordinator.Close()
		pom := initPartitionOffsetManager(t, om, coordinator, 5, "original_meta")

		ocResponse := new(OffsetCommitResponse)
		ocResponse.AddError("my_topic", 0, ErrNoError)
		coordinator.Returns(ocResponse)

		expected := int64(1)
		pom.ResetOffset(expected, "modified_meta")
		actual, meta := pom.NextOffset()

		if actual != expected {
			t.Errorf("Expected offset %v. Actual: %v", expected, actual)
		}
		if meta != "modified_meta" {
			t.Errorf("Expected metadata \"modified_meta\". Actual: %q", meta)
		}

		safeClose(t, pom)
		safeClose(t, om)
		safeClose(t, testClient)
	})

	t.Run("commits a reset to the offset of an earlier commit still in flight", func(t *testing.T) {
		config := NewTestConfig()
		config.Consumer.Offsets.AutoCommit.Enable = false
		capture := &offsetCommitCapture{inner: NewMockOffsetCommitResponse(t)}
		ctx, release := context.WithCancel(t.Context())
		gate := &gatedResponse{inner: capture, entered: make(chan none), release: ctx.Done()}
		om, _, _ := initHandledOffsetManager(t, config, gate)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		pom.MarkOffset(10, "")
		first := make(chan none)
		go func() {
			om.Commit()
			close(first)
		}()
		<-gate.entered

		// the second commit is written behind the first, which the coordinator holds
		pom.MarkOffset(20, "")
		second := make(chan none)
		go func() {
			om.Commit()
			close(second)
		}()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, 2, goroutinesIn("flushToBrokerFor", "handleResponsePromise"))
		}, 5*time.Second, time.Millisecond)

		pom.ResetOffset(10, "")
		release()
		<-first
		<-second

		om.Commit()
		reqs := capture.requests()
		require.NotEmpty(t, reqs)
		last := reqs[len(reqs)-1].blocks["my_topic"][0]
		require.NotNil(t, last)
		require.Equal(t, int64(10), last.offset, "the reset to 10 was never committed after 20")
	})
}

func TestPartitionOffsetManagerResetOffsetWithRetention(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, time.Hour)
	defer broker.Close()
	defer coordinator.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "original_meta")

	ocResponse := new(OffsetCommitResponse)
	ocResponse.AddError("my_topic", 0, ErrNoError)
	handler := func(req *request) (res encoderWithHeader) {
		if req.body.version() != 2 {
			t.Errorf("Expected to be using version 2. Actual: %v", req.body.version())
		}
		offsetCommitRequest := req.body.(*OffsetCommitRequest)
		if offsetCommitRequest.RetentionTime != (60 * 60 * 1000) {
			t.Errorf("Expected an hour retention time. Actual: %v", offsetCommitRequest.RetentionTime)
		}
		return ocResponse
	}
	coordinator.setHandler(handler)

	expected := int64(1)
	pom.ResetOffset(expected, "modified_meta")
	actual, meta := pom.NextOffset()

	if actual != expected {
		t.Errorf("Expected offset %v. Actual: %v", expected, actual)
	}
	if meta != "modified_meta" {
		t.Errorf("Expected metadata \"modified_meta\". Actual: %q", meta)
	}

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

func TestPartitionOffsetManagerMarkOffset(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, 0)
	defer broker.Close()
	defer coordinator.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "original_meta")

	ocResponse := new(OffsetCommitResponse)
	ocResponse.AddError("my_topic", 0, ErrNoError)
	coordinator.Returns(ocResponse)

	pom.MarkOffset(100, "modified_meta")
	offset, meta := pom.NextOffset()

	if offset != 100 {
		t.Errorf("Expected offset 100. Actual: %v", offset)
	}
	if meta != "modified_meta" {
		t.Errorf("Expected metadata \"modified_meta\". Actual: %q", meta)
	}

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

func TestPartitionOffsetManagerMarkOffsetWithRetention(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, time.Hour)
	defer broker.Close()
	defer coordinator.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "original_meta")

	ocResponse := new(OffsetCommitResponse)
	ocResponse.AddError("my_topic", 0, ErrNoError)
	handler := func(req *request) (res encoderWithHeader) {
		if req.body.version() != 2 {
			t.Errorf("Expected to be using version 2. Actual: %v", req.body.version())
		}
		offsetCommitRequest := req.body.(*OffsetCommitRequest)
		if offsetCommitRequest.RetentionTime != (60 * 60 * 1000) {
			t.Errorf("Expected an hour retention time. Actual: %v", offsetCommitRequest.RetentionTime)
		}
		return ocResponse
	}
	coordinator.setHandler(handler)

	pom.MarkOffset(100, "modified_meta")
	offset, meta := pom.NextOffset()

	if offset != 100 {
		t.Errorf("Expected offset 100. Actual: %v", offset)
	}
	if meta != "modified_meta" {
		t.Errorf("Expected metadata \"modified_meta\". Actual: %q", meta)
	}

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

func TestPartitionOffsetManagerCommitErr(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, 0)
	defer broker.Close()
	defer coordinator.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "meta")

	// Error on one partition
	ocResponse := new(OffsetCommitResponse)
	ocResponse.AddError("my_topic", 0, ErrOffsetOutOfRange)
	ocResponse.AddError("my_topic", 1, ErrNoError)
	coordinator.Returns(ocResponse)

	// For RefreshCoordinator()
	coordinator.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   coordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: coordinator.Port(),
	})

	// Nothing in response.Errors at all
	ocResponse2 := new(OffsetCommitResponse)
	coordinator.Returns(ocResponse2)

	// No error, no need to refresh coordinator

	// Error on the wrong partition for this pom
	ocResponse3 := new(OffsetCommitResponse)
	ocResponse3.AddError("my_topic", 1, ErrNoError)
	coordinator.Returns(ocResponse3)

	// ErrUnknownTopicOrPartition/ErrNotLeaderForPartition/ErrLeaderNotAvailable block
	ocResponse4 := new(OffsetCommitResponse)
	ocResponse4.AddError("my_topic", 0, ErrUnknownTopicOrPartition)
	coordinator.Returns(ocResponse4)

	newCoordinator := NewMockBroker(t, 3)
	defer newCoordinator.Close()

	// For RefreshCoordinator()
	coordinator.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   newCoordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: newCoordinator.Port(),
	})

	// Normal error response
	ocResponse5 := new(OffsetCommitResponse)
	ocResponse5.AddError("my_topic", 0, ErrNoError)
	newCoordinator.Returns(ocResponse5)

	pom.MarkOffset(100, "modified_meta")

	err := pom.Close()
	if err != nil {
		t.Error(err)
	}

	safeClose(t, om)
	safeClose(t, testClient)
}

// Test of recovery from abort
func TestAbortPartitionOffsetManager(t *testing.T) {
	om, testClient, broker, coordinator := initOffsetManager(t, 0)
	defer broker.Close()
	pom := initPartitionOffsetManager(t, om, coordinator, 5, "meta")

	// this triggers an error in the CommitOffset request,
	// which leads to the abort call
	coordinator.Close()

	// Response to refresh coordinator request
	newCoordinator := NewMockBroker(t, 3)
	defer newCoordinator.Close()
	broker.Returns(&ConsumerMetadataResponse{
		CoordinatorID:   newCoordinator.BrokerID(),
		CoordinatorHost: "127.0.0.1",
		CoordinatorPort: newCoordinator.Port(),
	})

	ocResponse := new(OffsetCommitResponse)
	ocResponse.AddError("my_topic", 0, ErrNoError)
	newCoordinator.Returns(ocResponse)

	pom.MarkOffset(100, "modified_meta")

	safeClose(t, pom)
	safeClose(t, om)
	safeClose(t, testClient)
}

// Validate that the constructRequest() method correctly maps Sarama's default for
// Config.Consumer.Offsets.Retention to the equivalent Kafka value.
func TestConstructRequestRetentionTime(t *testing.T) {
	expectedRetention := func(version KafkaVersion, retention time.Duration) int64 {
		switch {
		case version.IsAtLeast(V0_9_0_0):
			// version >= 0.9.0: Retention time *is* supported in the offset commit
			// request (v2-v4, which the broker can negotiate v5+ down to). Sarama's
			// default retention times (0) must be mapped to the Kafka default (-1).
			// Non-zero Sarama times are converted from time.Duration to an int64
			// millisecond value.
			if retention > 0 {
				return int64(retention / time.Millisecond)
			} else {
				return -1
			}
		default:
			// version < 0.9.0: Client specified retention time is not supported in the offset
			// commit request, thus the retention time field set in the OffsetCommitRequest
			// struct should be 0.
			return 0
		}
	}

	for _, version := range SupportedVersions {
		for _, retention := range []time.Duration{0, time.Millisecond} {
			name := fmt.Sprintf("version %s retention: %s", version, retention)
			t.Run(name, func(t *testing.T) {
				// Perform necessary setup for calling the constructRequestFor() method.
				// This test-case only cares about the code path that sets the retention
				// time field in the returned request struct.
				conf := NewTestConfig()
				conf.Version = version
				conf.Consumer.Offsets.Retention = retention
				om := &offsetManager{
					conf: conf,
					poms: map[string]map[int32]*partitionOffsetManager{
						"topic": {
							0: {
								dirty: true,
							},
						},
					},
				}

				req, _ := om.constructRequestFor(nil)

				expectedRetention := expectedRetention(version, retention)
				if req.RetentionTime != expectedRetention {
					t.Errorf("expected retention time %d, got: %d", expectedRetention, req.RetentionTime)
				}
			})
		}
	}

	t.Run("sends the retention time when the broker negotiates v4", func(t *testing.T) {
		for _, retention := range []time.Duration{0, time.Hour} {
			broker := NewMockBroker(t, 1)
			t.Cleanup(broker.Close)
			capture := &offsetCommitCapture{inner: NewMockOffsetCommitResponse(t)}
			broker.SetHandlerByMap(map[string]MockResponse{
				"ApiVersionsRequest": NewMockApiVersionsResponse(t).SetApiKeys([]ApiVersionsResponseKey{
					{ApiKey: apiKeyMetadata, MaxVersion: 9},
					{ApiKey: apiKeyFindCoordinator, MaxVersion: 3},
					{ApiKey: apiKeyOffsetFetch, MaxVersion: 6},
					// a broker before 2.1
					{ApiKey: apiKeyOffsetCommit, MaxVersion: 4},
					{ApiKey: apiKeyApiVersions, MaxVersion: 3},
				}),
				"MetadataRequest":        NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader("my_topic", 0, broker.BrokerID()),
				"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).SetCoordinator(CoordinatorGroup, "group", broker),
				"OffsetFetchRequest":     NewMockOffsetFetchResponse(t).SetOffset("group", "my_topic", 0, 5, "", ErrNoError),
				"OffsetCommitRequest":    capture,
			})

			config := NewTestConfig()
			config.Version = V2_4_0_0
			config.ApiVersionsRequest = true
			config.Consumer.Offsets.AutoCommit.Enable = false
			config.Consumer.Offsets.Retention = retention
			client, err := NewClient([]string{broker.Addr()}, config)
			require.NoError(t, err)
			t.Cleanup(func() { safeClose(t, client) })
			om, err := NewOffsetManagerFromClient("group", client)
			require.NoError(t, err)
			t.Cleanup(func() { safeClose(t, om) })

			pom, err := om.ManagePartition("my_topic", 0)
			require.NoError(t, err)
			pom.MarkOffset(10, "")
			om.Commit()

			reqs := capture.requests()
			require.Len(t, reqs, 1)
			require.Equal(t, int16(4), reqs[0].Version)
			require.Equal(t, expectedRetention(V2_0_0_0, retention), reqs[0].RetentionTime,
				"retention %s", retention)
		}
	})
}

// offsetCommitCapture records every OffsetCommitRequest it sees before
// delegating to the wrapped response.
type offsetCommitCapture struct {
	inner MockResponse
	mu    sync.Mutex
	reqs  []*OffsetCommitRequest
}

func (c *offsetCommitCapture) For(reqBody versionedDecoder) encoderWithHeader {
	req := reqBody.(*OffsetCommitRequest)
	c.mu.Lock()
	c.reqs = append(c.reqs, req)
	c.mu.Unlock()
	return c.inner.For(reqBody)
}

func (c *offsetCommitCapture) requests() []*OffsetCommitRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.reqs)
}

func TestPartitionOffsetManagerClose(t *testing.T) {
	t.Run("returns without auto-commit", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, false)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		pom.MarkOffset(100, "")

		closed := make(chan error, 1)
		go func() { closed <- pom.Close() }()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Len(c, closed, 1, "pom.Close did not return")
		}, 2*time.Second, 10*time.Millisecond)
		require.NoError(t, <-closed)
		require.Nil(t, om.findPOM("my_topic", 0))
		require.Empty(t, capture.requests())
	})

	t.Run("leaves the POM that replaced it managed", func(t *testing.T) {
		om, _ := newCapturingOffsetManager(t, false)

		old, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		old.AsyncClose()
		om.Commit()

		replacement, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		require.NoError(t, old.Close())
		require.Same(t, replacement, om.findPOM("my_topic", 0))
	})

	t.Run("reports commit errors only to participating POMs", func(t *testing.T) {
		config := NewTestConfig()
		config.Consumer.Offsets.AutoCommit.Enable = false
		config.Consumer.Return.Errors = true
		om, _, _ := initHandledOffsetManager(t, config, NewMockOffsetCommitResponse(t))

		old, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		old.MarkOffset(100, "")
		participant, err := om.ManagePartition("my_topic", 1)
		require.NoError(t, err)
		participant.MarkOffset(100, "")
		req, versions := om.constructRequestFor(nil)
		require.NotNil(t, req)

		require.NoError(t, old.Close())
		replacement, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		resp := &OffsetCommitResponse{Version: req.Version}
		resp.AddError("my_topic", 0, ErrOffsetMetadataTooLarge)
		resp.AddError("my_topic", 1, ErrOffsetMetadataTooLarge)
		om.handleResponse(nil, resp, versions)
		require.Len(t, participant.Errors(), 1)
		require.ErrorIs(t, <-participant.Errors(), ErrOffsetMetadataTooLarge)
		assert.Empty(t, replacement.Errors())
	})

	t.Run("returns the errors of a commit blocked on a full channel", func(t *testing.T) {
		config := NewTestConfig()
		config.ChannelBufferSize = 1
		config.Consumer.Offsets.AutoCommit.Enable = false
		config.Consumer.Offsets.Retry.Max = 0
		config.Consumer.Return.Errors = true
		capture := &offsetCommitCapture{inner: NewMockOffsetCommitResponse(t).SetError("group", "my_topic", 0, ErrOffsetMetadataTooLarge)}
		om, _, _ := initHandledOffsetManager(t, config, capture)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		// unblock the commit on a failed assertion before the manager's cleanup
		t.Cleanup(func() {
			go func() {
				for range pom.Errors() {
				}
			}()
		})
		pom.MarkOffset(100, "")

		om.Commit() // fills the errors channel
		committed := make(chan none)
		go func() {
			defer close(committed)
			om.Commit()
		}()
		// wait until the second commit holds pomsLock while sending its error
		require.Eventually(t, func() bool { return len(capture.requests()) == 2 }, 5*time.Second, time.Millisecond)
		require.Eventually(t, func() bool {
			if om.pomsLock.TryLock() {
				om.pomsLock.Unlock()
				return false
			}
			return true
		}, 5*time.Second, time.Millisecond)

		closed := make(chan error, 1)
		go func() { closed <- pom.Close() }()
		select {
		case err := <-closed:
			var errs ConsumerErrors
			require.ErrorAs(t, err, &errs)
			require.Len(t, errs, 2)
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not drain the errors of the blocked commit")
		}
		require.Nil(t, om.findPOM("my_topic", 0))
		select {
		case <-committed:
		case <-time.After(5 * time.Second):
			t.Fatal("Commit did not return after Close drained its errors")
		}
	})
}

func initHandledOffsetManager(t *testing.T, config *Config, commit MockResponse) (*offsetManager, Client, *MockBroker) {
	t.Helper()
	config.Version = V2_0_0_0

	broker := NewMockBroker(t, 1)
	metadata := NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID())
	offsetFetch := NewMockOffsetFetchResponse(t).SetError(ErrNoError)
	for p := range int32(4) {
		metadata = metadata.SetLeader("my_topic", p, broker.BrokerID())
		offsetFetch = offsetFetch.SetOffset("group", "my_topic", p, 5, "", ErrNoError)
	}
	broker.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest":        metadata,
		"FindCoordinatorRequest": NewMockFindCoordinatorResponse(t).SetCoordinator(CoordinatorGroup, "group", broker),
		"OffsetFetchRequest":     offsetFetch,
		"OffsetCommitRequest":    commit,
	})

	client, err := NewClient([]string{broker.Addr()}, config)
	require.NoError(t, err)

	om, err := newOffsetManagerFromClient("group", "member", 1, client, nil)
	require.NoError(t, err)

	t.Cleanup(func() {
		safeClose(t, om)
		safeClose(t, client)
		broker.Close()
	})
	return om, client, broker
}

// newCapturingOffsetManager builds an offset manager whose commit requests are
// recorded in the returned capture.
func newCapturingOffsetManager(t *testing.T, autoCommit bool) (*offsetManager, *offsetCommitCapture) {
	t.Helper()
	config := NewTestConfig()
	config.Consumer.Offsets.AutoCommit.Enable = autoCommit
	// only the test's own commits may reach the capture
	config.Consumer.Offsets.AutoCommit.Interval = time.Hour
	capture := &offsetCommitCapture{inner: NewMockOffsetCommitResponse(t)}
	om, _, _ := initHandledOffsetManager(t, config, capture)
	return om, capture
}

func TestOffsetManagerRemovePartitions(t *testing.T) {
	t.Run("commits marked offsets and stops managing the partitions", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, true)

		poms := map[int32]PartitionOffsetManager{}
		for p := range int32(4) {
			pom, err := om.ManagePartition("my_topic", p)
			require.NoError(t, err)
			pom.MarkOffset(int64(100+p), "")
			poms[p] = pom
		}

		om.removePartitions(map[string][]int32{"my_topic": {2, 3}})

		var committed []int32
		for _, req := range capture.requests() {
			for p := range req.blocks["my_topic"] {
				committed = append(committed, p)
			}
		}
		require.ElementsMatch(t, []int32{2, 3}, committed)

		require.Nil(t, om.findPOM("my_topic", 2))
		require.Nil(t, om.findPOM("my_topic", 3))
		require.NotNil(t, om.findPOM("my_topic", 0))
		require.NotNil(t, om.findPOM("my_topic", 1))

		_, open := <-poms[2].Errors()
		require.False(t, open)
	})

	t.Run("does not commit marked offsets when auto-commit is disabled", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, false)

		poms := map[int32]PartitionOffsetManager{}
		for p := range int32(2) {
			pom, err := om.ManagePartition("my_topic", p)
			require.NoError(t, err)
			pom.MarkOffset(int64(100+p), "")
			poms[p] = pom
		}

		om.removePartitions(map[string][]int32{"my_topic": {1}})

		require.Empty(t, capture.requests())
		require.Nil(t, om.findPOM("my_topic", 1))
		require.NotNil(t, om.findPOM("my_topic", 0))
		_, open := <-poms[1].Errors()
		require.False(t, open)
	})

	t.Run("ignores partitions that are not managed", func(t *testing.T) {
		om, _ := newCapturingOffsetManager(t, false)

		_, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		om.removePartitions(map[string][]int32{"my_topic": {3}, "other_topic": {0}})
		require.NotNil(t, om.findPOM("my_topic", 0))
	})

	t.Run("backs off between attempts while the coordinator loads", func(t *testing.T) {
		config := NewTestConfig()
		commit := newLoadingCommitResponse()
		config.Metadata.Retry.BackoffFunc = commit.backoff
		config.Consumer.Offsets.Retry.Max = 5
		om, _, _ := initHandledOffsetManager(t, config, commit)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		pom.MarkOffset(100, "")

		om.removePartitions(map[string][]int32{"my_topic": {0}})

		require.Equal(t, map[int32]int64{0: 100}, commit.committed(),
			"revoked offset dropped while the coordinator was loading")
		require.Equal(t, []backoffCall{{retries: 0, maxRetries: 5}}, commit.backoffs(),
			"backoff not given the retries made and Consumer.Offsets.Retry.Max")
	})

	// send-on-closed-channel safety when a commit runs concurrently with removePartitions (#2608)
	t.Run("is safe against a concurrent commit", func(t *testing.T) {
		config := NewTestConfig()
		config.Consumer.Offsets.AutoCommit.Enable = false
		config.Consumer.Offsets.Retry.Max = 0
		config.Consumer.Return.Errors = true

		commit := NewMockOffsetCommitResponse(t)
		for p := range int32(4) {
			commit = commit.SetError("group", "my_topic", p, ErrOffsetMetadataTooLarge)
		}
		om, _, _ := initHandledOffsetManager(t, config, commit)

		var wg sync.WaitGroup
		wg.Go(func() {
			for range 300 {
				om.Commit()
			}
		})

		for i := range 120 {
			p := int32(i % 4)
			pom, err := om.ManagePartition("my_topic", p)
			require.NoError(t, err)
			go func() {
				for range pom.Errors() {
				}
			}()
			pom.MarkOffset(int64(100+i), "")
			om.removePartitions(map[string][]int32{"my_topic": {p}})
		}
		wg.Wait()
	})
}

func TestOffsetManagerTransitionGeneration(t *testing.T) {
	t.Run("commits carry the generation and member id most recently set", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, false)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		pom.MarkOffset(100, "")
		om.Commit()
		require.NoError(t, om.transitionGeneration(func() (int32, string, error) {
			return 7, "new-member", nil
		}))
		pom.MarkOffset(101, "")
		om.Commit()

		reqs := capture.requests()
		require.NotEmpty(t, reqs)
		require.Equal(t, int32(1), reqs[0].ConsumerGroupGeneration)
		require.Equal(t, int32(7), reqs[len(reqs)-1].ConsumerGroupGeneration)
		require.Equal(t, "member", reqs[0].ConsumerID)
		require.Equal(t, "new-member", reqs[len(reqs)-1].ConsumerID)
	})

	t.Run("a failed transition adopts the generation it returns with a member id", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, false)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		require.ErrorIs(t, om.transitionGeneration(func() (int32, string, error) {
			return 7, "new-member", ErrRebalanceInProgress
		}), ErrRebalanceInProgress)
		pom.MarkOffset(100, "")
		om.Commit()

		reqs := capture.requests()
		require.Len(t, reqs, 1)
		require.Equal(t, int32(7), reqs[0].ConsumerGroupGeneration)
		require.Equal(t, "new-member", reqs[0].ConsumerID)
	})

	t.Run("a failed transition without a member id keeps the generation", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, false)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)

		require.ErrorIs(t, om.transitionGeneration(func() (int32, string, error) {
			return 0, "", ErrUnknownMemberId
		}), ErrUnknownMemberId)
		pom.MarkOffset(100, "")
		om.Commit()

		reqs := capture.requests()
		require.Len(t, reqs, 1)
		require.Equal(t, int32(1), reqs[0].ConsumerGroupGeneration)
		require.Equal(t, "member", reqs[0].ConsumerID)
	})

	t.Run("waits for an in-flight commit to finish", func(t *testing.T) {
		config := NewTestConfig()
		config.Consumer.Offsets.AutoCommit.Enable = false
		capture := &offsetCommitCapture{inner: NewMockOffsetCommitResponse(t)}
		ctx, release := context.WithCancel(t.Context())
		gate := &gatedResponse{inner: capture, entered: make(chan none), release: ctx.Done()}
		om, _, _ := initHandledOffsetManager(t, config, gate)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		pom.MarkOffset(100, "")

		commitDone := make(chan none)
		go func() {
			om.Commit()
			close(commitDone)
		}()
		<-gate.entered

		genDone := make(chan error, 1)
		go func() {
			genDone <- om.transitionGeneration(func() (int32, string, error) {
				return 7, "member", nil
			})
		}()
		require.Never(t, func() bool {
			select {
			case <-genDone:
				return true
			default:
				return false
			}
		}, 150*time.Millisecond, 20*time.Millisecond)

		release()
		<-commitDone
		require.NoError(t, <-genDone)

		pom.MarkOffset(101, "")
		om.Commit()

		reqs := capture.requests()
		require.Equal(t, int32(1), reqs[0].ConsumerGroupGeneration)
		require.Equal(t, int32(7), reqs[len(reqs)-1].ConsumerGroupGeneration)
	})

	t.Run("holds commits until the next generation is established", func(t *testing.T) {
		om, capture := newCapturingOffsetManager(t, false)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		pom.MarkOffset(100, "")

		started := make(chan none)
		release := make(chan none)
		transitionDone := make(chan error, 1)
		go func() {
			transitionDone <- om.transitionGeneration(func() (int32, string, error) {
				close(started)
				<-release
				return 7, "member", nil
			})
		}()
		<-started

		commitDone := make(chan none)
		go func() {
			om.Commit()
			close(commitDone)
		}()

		require.Never(t, func() bool {
			select {
			case <-commitDone:
				return true
			default:
				return false
			}
		}, 150*time.Millisecond, 20*time.Millisecond)

		close(release)
		require.NoError(t, <-transitionDone)
		<-commitDone

		reqs := capture.requests()
		require.Len(t, reqs, 1)
		require.Equal(t, int32(7), reqs[0].ConsumerGroupGeneration)
	})
}

func TestOffsetManagerClose(t *testing.T) {
	t.Run("commits marked offsets", func(t *testing.T) {
		config := NewTestConfig()
		// only the flush in Close can send the commit
		config.Consumer.Offsets.AutoCommit.Interval = time.Hour
		capture := &offsetCommitCapture{inner: NewMockOffsetCommitResponse(t)}
		om, _, _ := initHandledOffsetManager(t, config, capture)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		pom.MarkOffset(100, "")

		require.NoError(t, om.Close())

		reqs := capture.requests()
		require.Len(t, reqs, 1, "Close did not commit the marked offset")
		require.Equal(t, int64(100), reqs[0].blocks["my_topic"][0].offset)
	})

	t.Run("backs off between attempts while the coordinator loads", func(t *testing.T) {
		config := NewTestConfig()
		commit := newLoadingCommitResponse()
		config.Metadata.Retry.BackoffFunc = commit.backoff
		config.Consumer.Offsets.Retry.Max = 5
		om, _, _ := initHandledOffsetManager(t, config, commit)

		pom, err := om.ManagePartition("my_topic", 0)
		require.NoError(t, err)
		pom.MarkOffset(100, "")

		require.NoError(t, om.Close())

		require.Equal(t, map[int32]int64{0: 100}, commit.committed(),
			"offset dropped on Close while the coordinator was loading")
		require.Equal(t, []backoffCall{{retries: 0, maxRetries: 5}}, commit.backoffs(),
			"backoff not given the retries made and Consumer.Offsets.Retry.Max")
	})
}

// loadingCommitResponse answers COORDINATOR_LOAD_IN_PROGRESS until the offset
// manager backs off after such an answer, as a coordinator that finishes
// loading while the client waits
type loadingCommitResponse struct {
	mu       sync.Mutex
	answered bool
	loaded   bool
	offsets  map[int32]int64
	waits    []backoffCall
}

// backoffCall is the arguments of one call to a Retry.BackoffFunc
type backoffCall struct {
	retries, maxRetries int
}

func newLoadingCommitResponse() *loadingCommitResponse {
	return &loadingCommitResponse{offsets: make(map[int32]int64)}
}

func (r *loadingCommitResponse) backoff(retries, maxRetries int) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.loaded = r.loaded || r.answered
	r.waits = append(r.waits, backoffCall{retries, maxRetries})
	return 0
}

// backoffs returns each backoff the offset manager asked for, in order
func (r *loadingCommitResponse) backoffs() []backoffCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.waits)
}

func (r *loadingCommitResponse) For(reqBody versionedDecoder) encoderWithHeader {
	req := reqBody.(*OffsetCommitRequest)
	r.mu.Lock()
	defer r.mu.Unlock()
	res := &OffsetCommitResponse{Version: req.version()}
	for topic, blocks := range req.blocks {
		for partition, block := range blocks {
			if !r.loaded {
				r.answered = true
				res.AddError(topic, partition, ErrOffsetsLoadInProgress)
				continue
			}
			r.offsets[partition] = block.offset
			res.AddError(topic, partition, ErrNoError)
		}
	}
	return res
}

func (r *loadingCommitResponse) committed() map[int32]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.offsets)
}

// gatedResponse holds the first request in flight: it closes entered when that
// request arrives, then blocks until release is closed. Later requests pass
// straight through to the wrapped response.
type gatedResponse struct {
	inner   MockResponse
	once    sync.Once
	entered chan none
	release <-chan struct{}
}

func (g *gatedResponse) For(reqBody versionedDecoder) encoderWithHeader {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	return g.inner.For(reqBody)
}

// goroutinesIn counts the goroutines whose stack includes every one of functions
func goroutinesIn(functions ...string) int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if !slices.ContainsFunc(functions, func(f string) bool { return !strings.Contains(g, "."+f+"(") }) {
			n++
		}
	}
	return n
}

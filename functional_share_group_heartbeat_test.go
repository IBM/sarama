//go:build functional

package sarama

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFuncShareGroupHeartbeat(t *testing.T) {
	checkKafkaVersion(t, "4.2.0") // share groups are on by default since this version
	setupFunctionalTest(t)
	defer teardownFunctionalTest(t)

	client, err := NewClient(FunctionalTestEnv.KafkaBrokerAddrs, NewFunctionalTestConfig())
	require.NoError(t, err)
	defer safeClose(t, client)

	coordinator, err := client.Coordinator("share-group-heartbeat")
	require.NoError(t, err)

	epoch := int32(0)
	heartbeat := func(topics []string) *ShareGroupHeartbeatAssignment {
		res, err := coordinator.ShareGroupHeartbeat(&ShareGroupHeartbeatRequest{
			Version:              1,
			GroupID:              "share-group-heartbeat",
			MemberID:             "member",
			MemberEpoch:          epoch,
			SubscribedTopicNames: topics,
		})
		require.NoError(t, err)
		require.Equal(t, ErrNoError, res.ErrorCode)

		epoch = res.MemberEpoch

		return res.Assignment
	}

	// it can take the coordinator a few heartbeats to change the assignment
	waitForTopics := func(topics []string, n int) *ShareGroupHeartbeatAssignment {
		for range 60 {
			if assignment := heartbeat(topics); assignment != nil && len(assignment.TopicPartitions) == n {
				return assignment
			}

			topics = nil // already sent

			time.Sleep(500 * time.Millisecond)
		}

		require.Failf(t, "wrong assignment", "expected %d topics", n)

		return nil
	}

	assignment := waitForTopics([]string{"test.4"}, 1)
	assert.ElementsMatch(t, []int32{0, 1, 2, 3}, assignment.TopicPartitions[0].Partitions)

	// nil keeps the topics, an empty slice unsubscribes from all of them
	assert.Nil(t, heartbeat(nil))
	waitForTopics([]string{}, 0)

	epoch = -1
	heartbeat(nil)
	assert.Equal(t, int32(-1), epoch)
}

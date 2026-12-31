//go:build !functional

package sarama

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// sent by the share consumer of librdkafka 2.16.0
var (
	shareGroupHeartbeatRequestJoin = []byte{
		8, 'w', 'o', 'r', 'k', 'e', 'r', 's', // group ID
		23, 'q', 'p', 'K', 'd', 'W', '7', 'f', 'X', 'R', 'Z', 'u', '9', 'r', 'h', 'f', 'H', 'F', 'v', 'b', 'j', 'Z', 'A', // member ID
		0, 0, 0, 0, // member epoch 0, to join
		0,                                                            // no rack ID
		2, 12, 'l', 'a', 't', 'e', 'r', '-', 't', 'o', 'p', 'i', 'c', // one topic
		0, // tagged fields
	}
	shareGroupHeartbeatRequestUnchanged = []byte{
		8, 'w', 'o', 'r', 'k', 'e', 'r', 's',
		23, 'q', 'p', 'K', 'd', 'W', '7', 'f', 'X', 'R', 'Z', 'u', '9', 'r', 'h', 'f', 'H', 'F', 'v', 'b', 'j', 'Z', 'A',
		0, 0, 0, 2, // member epoch 2
		0, // no rack ID
		0, // null topics, nothing changed
		0,
	}
	shareGroupHeartbeatRequestLeave = []byte{
		8, 'w', 'o', 'r', 'k', 'e', 'r', 's',
		23, 'q', 'p', 'K', 'd', 'W', '7', 'f', 'X', 'R', 'Z', 'u', '9', 'r', 'h', 'f', 'H', 'F', 'v', 'b', 'j', 'Z', 'A',
		255, 255, 255, 255, // member epoch -1, to leave
		0,
		0,
		0,
	}
)

// a rack ID and an empty list of topics
var shareGroupHeartbeatRequestNoTopics = []byte{
	2, 'g',
	2, 'm',
	0, 0, 0, 2,
	3, 'r', '1', // rack ID
	1, // no topics, but not null
	0,
}

func TestShareGroupHeartbeatRequest(t *testing.T) {
	rack := "r1"

	for _, tc := range []struct {
		name string
		req  *ShareGroupHeartbeatRequest
		raw  []byte
	}{
		{
			"join",
			&ShareGroupHeartbeatRequest{
				Version:              1,
				GroupID:              "workers",
				MemberID:             "qpKdW7fXRZu9rhfHFvbjZA",
				SubscribedTopicNames: []string{"later-topic"},
			},
			shareGroupHeartbeatRequestJoin,
		},
		{
			"nothing changed",
			&ShareGroupHeartbeatRequest{
				Version:     1,
				GroupID:     "workers",
				MemberID:    "qpKdW7fXRZu9rhfHFvbjZA",
				MemberEpoch: 2,
			},
			shareGroupHeartbeatRequestUnchanged,
		},
		{
			"leave",
			&ShareGroupHeartbeatRequest{
				Version:     1,
				GroupID:     "workers",
				MemberID:    "qpKdW7fXRZu9rhfHFvbjZA",
				MemberEpoch: -1,
			},
			shareGroupHeartbeatRequestLeave,
		},
		{
			"rack and no topics",
			&ShareGroupHeartbeatRequest{
				Version:              1,
				GroupID:              "g",
				MemberID:             "m",
				MemberEpoch:          2,
				RackID:               &rack,
				SubscribedTopicNames: []string{},
			},
			shareGroupHeartbeatRequestNoTopics,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testRequest(t, tc.name, tc.req, tc.raw)

			for n := range len(tc.raw) {
				require.Error(t, versionedDecode(tc.raw[:n], &ShareGroupHeartbeatRequest{}, 1, nil), "truncated at %d", n)
			}
		})
	}
}

func TestShareGroupHeartbeatRequestInvalidVersion(t *testing.T) {
	for _, version := range []int16{0, 2} {
		req := &ShareGroupHeartbeatRequest{Version: version}

		_, err := encode(req, nil)

		require.Error(t, err)
		require.Error(t, versionedDecode(shareGroupHeartbeatRequestJoin, req, version, nil))
	}
}

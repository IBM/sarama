//go:build !functional

package sarama

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	shareGroupHeartbeatResponseJoined = []byte{
		0, 0, 0, 0, // throttle time
		0, 0, // no error
		0,      // no error message
		2, 'm', // member ID
		0, 0, 0, 1, // member epoch
		0, 0, 0x13, 0x88, // next heartbeat in 5000 ms
		1,                                                     // the assignment follows
		2,                                                     // one topic
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, // topic ID
		3, 0, 0, 0, 0, 0, 0, 0, 2, // partitions 0 and 2
		0, // tagged fields of the topic
		0, // tagged fields of the assignment
		0, // tagged fields
	}
	shareGroupHeartbeatResponseUnchanged = []byte{
		0, 0, 0, 0,
		0, 0,
		0,
		2, 'm',
		0, 0, 0, 1,
		0, 0, 0x13, 0x88,
		255, // null assignment, nothing changed
		0,
	}
	shareGroupHeartbeatResponseNoPartitions = []byte{
		0, 0, 0, 0,
		0, 0,
		0,
		2, 'm',
		0, 0, 0, 2,
		0, 0, 0x13, 0x88,
		1, // the assignment follows
		1, // no topics
		0,
		0,
	}
	shareGroupHeartbeatResponseError = []byte{
		0, 0, 0, 100, // throttle time
		0, 25, // UNKNOWN_MEMBER_ID
		8, 'u', 'n', 'k', 'n', 'o', 'w', 'n', // error message
		0, // no member ID
		0, 0, 0, 0,
		0, 0, 0, 0,
		255,
		0,
	}
)

func TestShareGroupHeartbeatResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		res  *ShareGroupHeartbeatResponse
		raw  []byte
	}{
		{
			"joined",
			&ShareGroupHeartbeatResponse{
				Version:           1,
				MemberID:          new("m"),
				MemberEpoch:       1,
				HeartbeatInterval: 5 * time.Second,
				Assignment: &ShareGroupHeartbeatAssignment{
					TopicPartitions: []ShareGroupHeartbeatTopicPartitions{{
						TopicID:    Uuid{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
						Partitions: []int32{0, 2},
					}},
				},
			},
			shareGroupHeartbeatResponseJoined,
		},
		{
			"nothing changed",
			&ShareGroupHeartbeatResponse{
				Version:           1,
				MemberID:          new("m"),
				MemberEpoch:       1,
				HeartbeatInterval: 5 * time.Second,
			},
			shareGroupHeartbeatResponseUnchanged,
		},
		{
			"no partitions",
			&ShareGroupHeartbeatResponse{
				Version:           1,
				MemberID:          new("m"),
				MemberEpoch:       2,
				HeartbeatInterval: 5 * time.Second,
				Assignment: &ShareGroupHeartbeatAssignment{
					TopicPartitions: []ShareGroupHeartbeatTopicPartitions{},
				},
			},
			shareGroupHeartbeatResponseNoPartitions,
		},
		{
			"error",
			&ShareGroupHeartbeatResponse{
				Version:      1,
				ThrottleTime: 100 * time.Millisecond,
				ErrorCode:    ErrUnknownMemberId,
				ErrorMessage: new("unknown"),
			},
			shareGroupHeartbeatResponseError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testResponse(t, tc.name, tc.res, tc.raw)

			for n := range len(tc.raw) {
				require.Error(t, versionedDecode(tc.raw[:n], &ShareGroupHeartbeatResponse{}, 1, nil), "truncated at %d", n)
			}
		})
	}
}

func TestShareGroupHeartbeatResponseInvalidVersion(t *testing.T) {
	for _, version := range []int16{0, 2} {
		res := &ShareGroupHeartbeatResponse{Version: version}

		_, err := encode(res, nil)

		require.Error(t, err)
		require.Error(t, versionedDecode(shareGroupHeartbeatResponseJoined, res, version, nil))
	}
}

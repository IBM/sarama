//go:build !functional

package sarama

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBrokerShareGroupHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		name     string
		versions []ApiVersionsResponseKey
		err      error
	}{
		{"kafka 4.1", []ApiVersionsResponseKey{{ApiKey: apiKeyShareGroupHeartbeat, MinVersion: 1, MaxVersion: 1}}, nil},
		{
			"only the preview of kafka 4.0",
			[]ApiVersionsResponseKey{{ApiKey: apiKeyShareGroupHeartbeat, MinVersion: 0, MaxVersion: 0}},
			PacketEncodingError{"invalid or unsupported ShareGroupHeartbeatRequest version"},
		},
		{"no share groups", []ApiVersionsResponseKey{{ApiKey: apiKeyHeartbeat, MaxVersion: 4}}, ErrUnsupportedVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockBroker(t, 0)
			defer mock.Close()

			want := &ShareGroupHeartbeatResponse{
				Version:           1,
				MemberID:          new("m"),
				MemberEpoch:       1,
				HeartbeatInterval: 5 * time.Second,
				Assignment: &ShareGroupHeartbeatAssignment{
					TopicPartitions: []ShareGroupHeartbeatTopicPartitions{{TopicID: Uuid{1}, Partitions: []int32{0, 2}}},
				},
			}

			mock.SetHandlerByMap(map[string]MockResponse{
				"ApiVersionsRequest":         NewMockApiVersionsResponse(t).SetApiKeys(tc.versions),
				"ShareGroupHeartbeatRequest": NewMockWrapper(want),
			})

			conf := NewTestConfig()
			conf.Version = V4_1_0_0
			conf.ApiVersionsRequest = true

			broker := NewBroker(mock.Addr())

			require.NoError(t, broker.Open(conf))
			defer safeClose(t, broker)

			req := &ShareGroupHeartbeatRequest{Version: 1, GroupID: "g", MemberID: "m", SubscribedTopicNames: []string{"t"}}

			res, err := broker.ShareGroupHeartbeat(req)

			history := mock.History()
			last := history[len(history)-1].Request

			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				require.Nil(t, res)
				require.IsType(t, &ApiVersionsRequest{}, last, "nothing should be sent")

				return
			}

			require.NoError(t, err)
			require.Equal(t, want, res)
			require.Equal(t, req, last)
		})
	}
}

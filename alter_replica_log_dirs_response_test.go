//go:build !functional

package sarama

import "testing"

var (
	alterReplicaLogDirsResponseV1 = []byte{
		0, 0, 0, 0, // ThrottleTime
		0, 0, 0, 1, // Results array length 1
		0, 6, // Topic name length 6
		'r', 'a', 'n', 'd', 'o', 'm',
		0, 0, 0, 2, // Partitions array length 2
		0, 0, 0, 25, // Partition 25
		0, 0, // No error
		0, 0, 0, 26, // Partition 26
		0, 9, // ErrReplicaNotAvailable
	}
	alterReplicaLogDirsResponseV2 = []byte{
		0, 0, 0, 0, // ThrottleTime
		2, // Results array length 1+1
		7, // Topic name length 6+1
		'r', 'a', 'n', 'd', 'o', 'm',
		3,           // Partitions array length 2+1
		0, 0, 0, 25, // Partition 25
		0, 0, // No error
		0,           // Partition tagged fields
		0, 0, 0, 26, // Partition 26
		0, 9, // ErrReplicaNotAvailable
		0, // Partition tagged fields
		0, // Topic tagged fields
		0, // Response tagged fields
	}
)

func TestAlterReplicaLogDirsResponse(t *testing.T) {
	response := &AlterReplicaLogDirsResponse{
		Version: 1,
		Results: []AlterReplicaLogDirTopicResult{{
			TopicName: "random",
			Partitions: []AlterReplicaLogDirPartitionResult{
				{PartitionIndex: 25, ErrorCode: ErrNoError},
				{PartitionIndex: 26, ErrorCode: ErrReplicaNotAvailable},
			},
		}},
	}
	testResponse(t, "v1", response, alterReplicaLogDirsResponseV1)

	// Version 0 has the same layout as version 1.
	response.Version = 0
	testResponse(t, "v0", response, alterReplicaLogDirsResponseV1)

	response.Version = 2
	testResponse(t, "v2", response, alterReplicaLogDirsResponseV2)
}

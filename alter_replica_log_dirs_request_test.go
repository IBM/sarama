//go:build !functional

package sarama

import "testing"

var (
	alterReplicaLogDirsRequestV1 = []byte{
		0, 0, 0, 1, // Dirs array length 1
		0, 6, // Path length 6
		'/', 'd', 'a', 't', 'a', '2',
		0, 0, 0, 1, // Topics array length 1
		0, 6, // Topic name length 6
		'r', 'a', 'n', 'd', 'o', 'm',
		0, 0, 0, 2, // Partitions array length 2
		0, 0, 0, 25, // Partition 25
		0, 0, 0, 26, // Partition 26
	}
	alterReplicaLogDirsRequestV2 = []byte{
		2, // Dirs array length 1+1
		7, // Path length 6+1
		'/', 'd', 'a', 't', 'a', '2',
		2, // Topics array length 1+1
		7, // Topic name length 6+1
		'r', 'a', 'n', 'd', 'o', 'm',
		3,           // Partitions array length 2+1
		0, 0, 0, 25, // Partition 25
		0, 0, 0, 26, // Partition 26
		0, // Topic tagged fields
		0, // Dir tagged fields
		0, // Request tagged fields
	}
)

func TestAlterReplicaLogDirsRequest(t *testing.T) {
	request := &AlterReplicaLogDirsRequest{Version: 1}
	request.AddPartition("/data2", "random", 25)
	request.AddPartition("/data2", "random", 26)
	testRequest(t, "v1", request, alterReplicaLogDirsRequestV1)

	request.Version = 2
	testRequest(t, "v2", request, alterReplicaLogDirsRequestV2)
}

func TestAlterReplicaLogDirsRequestV0(t *testing.T) {
	// Version 0 has the same layout as version 1.
	request := &AlterReplicaLogDirsRequest{Version: 0}
	request.AddPartition("/data2", "random", 25)
	request.AddPartition("/data2", "random", 26)
	testRequest(t, "v0", request, alterReplicaLogDirsRequestV1)
}

func TestNewAlterReplicaLogDirsRequest(t *testing.T) {
	for _, tc := range []struct {
		kafka KafkaVersion
		want  int16
	}{
		{V1_1_0_0, 0},
		{V2_0_0_0, 1},
		{V2_1_0_0, 1},
		{V2_6_0_0, 1},
		{V2_7_0_0, 1},
		{V2_8_0_0, 2},
		{V3_0_0_0, 2},
	} {
		req := NewAlterReplicaLogDirsRequest(tc.kafka)
		if req.Version != tc.want {
			t.Errorf("Kafka %s: got version %d, want %d", tc.kafka, req.Version, tc.want)
		}
		if !tc.kafka.IsAtLeast(req.requiredVersion()) {
			t.Errorf("Kafka %s cannot serve version %d", tc.kafka, req.Version)
		}
	}
}

func TestAlterReplicaLogDirsRequestAddPartitionGroups(t *testing.T) {
	request := &AlterReplicaLogDirsRequest{}
	request.AddPartition("/data1", "a", 0)
	request.AddPartition("/data2", "a", 1)
	request.AddPartition("/data1", "b", 2)
	request.AddPartition("/data1", "a", 3)

	if len(request.Dirs) != 2 {
		t.Fatalf("expected 2 dirs, got %d", len(request.Dirs))
	}
	data1 := request.Dirs[0]
	if data1.Path != "/data1" || len(data1.Topics) != 2 {
		t.Fatalf("unexpected /data1 entry: %+v", data1)
	}
	if got := data1.Topics[0].Partitions; len(got) != 2 || got[0] != 0 || got[1] != 3 {
		t.Fatalf("unexpected /data1 topic a partitions: %v", got)
	}
	if got := request.Dirs[1]; got.Path != "/data2" || len(got.Topics) != 1 || got.Topics[0].Partitions[0] != 1 {
		t.Fatalf("unexpected /data2 entry: %+v", got)
	}
}

package sarama

// AlterReplicaLogDirsRequest asks a broker to move replicas it hosts to the
// given log directories (KIP-113). Each request goes to the broker that
// hosts the replicas, not to the controller.
//
// A replica that does not exist yet on the broker is answered with
// ErrReplicaNotAvailable (or ErrNotLeaderOrFollower), and the broker
// remembers the directory so the replica is created there later.
type AlterReplicaLogDirsRequest struct {
	// Version 1 is the same as version 0.
	// Version 2 enables flexible versions.
	Version int16
	Dirs    []AlterReplicaLogDir
}

// NewAlterReplicaLogDirsRequest returns a request using the highest protocol
// version the given Kafka version supports: v0 from 1.1, v1 from 2.0 and the
// flexible v2 from 2.8. Brokers that advertise a lower maximum through
// ApiVersions still get a downgraded request.
func NewAlterReplicaLogDirsRequest(version KafkaVersion) *AlterReplicaLogDirsRequest {
	req := &AlterReplicaLogDirsRequest{}
	switch {
	case version.IsAtLeast(V2_8_0_0):
		req.Version = 2
	case version.IsAtLeast(V2_0_0_0):
		req.Version = 1
	default:
		req.Version = 0
	}
	return req
}

// AlterReplicaLogDir lists the partitions to move into one log directory.
type AlterReplicaLogDir struct {
	// Path is the absolute log directory path.
	Path   string
	Topics []AlterReplicaLogDirTopic
}

// AlterReplicaLogDirTopic lists the partitions of one topic.
type AlterReplicaLogDirTopic struct {
	Name       string
	Partitions []int32
}

// AddPartition adds a partition to move into the given log directory.
func (r *AlterReplicaLogDirsRequest) AddPartition(path, topic string, partition int32) {
	var dir *AlterReplicaLogDir
	for i := range r.Dirs {
		if r.Dirs[i].Path == path {
			dir = &r.Dirs[i]
			break
		}
	}
	if dir == nil {
		r.Dirs = append(r.Dirs, AlterReplicaLogDir{Path: path})
		dir = &r.Dirs[len(r.Dirs)-1]
	}
	for i := range dir.Topics {
		if dir.Topics[i].Name == topic {
			dir.Topics[i].Partitions = append(dir.Topics[i].Partitions, partition)
			return
		}
	}
	dir.Topics = append(dir.Topics, AlterReplicaLogDirTopic{Name: topic, Partitions: []int32{partition}})
}

func (r *AlterReplicaLogDirsRequest) setVersion(v int16) {
	r.Version = v
}

func (r *AlterReplicaLogDirsRequest) encode(pe packetEncoder) error {
	if err := pe.putArrayLength(len(r.Dirs)); err != nil {
		return err
	}
	for _, dir := range r.Dirs {
		if err := pe.putString(dir.Path); err != nil {
			return err
		}
		if err := pe.putArrayLength(len(dir.Topics)); err != nil {
			return err
		}
		for _, topic := range dir.Topics {
			if err := pe.putString(topic.Name); err != nil {
				return err
			}
			if err := pe.putInt32Array(topic.Partitions); err != nil {
				return err
			}
			pe.putEmptyTaggedFieldArray()
		}
		pe.putEmptyTaggedFieldArray()
	}
	pe.putEmptyTaggedFieldArray()
	return nil
}

func (r *AlterReplicaLogDirsRequest) decode(pd packetDecoder, version int16) error {
	r.Version = version
	n, err := pd.getArrayLength()
	if err != nil {
		return err
	}
	if n < 0 {
		return errInvalidArrayLength
	}
	r.Dirs = make([]AlterReplicaLogDir, n)
	for i := range r.Dirs {
		dir := &r.Dirs[i]
		if dir.Path, err = pd.getString(); err != nil {
			return err
		}
		m, err := pd.getArrayLength()
		if err != nil {
			return err
		}
		if m < 0 {
			return errInvalidArrayLength
		}
		dir.Topics = make([]AlterReplicaLogDirTopic, m)
		for j := range dir.Topics {
			topic := &dir.Topics[j]
			if topic.Name, err = pd.getString(); err != nil {
				return err
			}
			if topic.Partitions, err = pd.getInt32Array(); err != nil {
				return err
			}
			if _, err = pd.getEmptyTaggedFieldArray(); err != nil {
				return err
			}
		}
		if _, err = pd.getEmptyTaggedFieldArray(); err != nil {
			return err
		}
	}
	_, err = pd.getEmptyTaggedFieldArray()
	return err
}

func (r *AlterReplicaLogDirsRequest) key() int16 {
	return apiKeyAlterReplicaLogDirs
}

func (r *AlterReplicaLogDirsRequest) version() int16 {
	return r.Version
}

func (r *AlterReplicaLogDirsRequest) headerVersion() int16 {
	if r.Version >= 2 {
		return 2
	}
	return 1
}

func (r *AlterReplicaLogDirsRequest) isValidVersion() bool {
	return r.Version >= 0 && r.Version <= 2
}

func (r *AlterReplicaLogDirsRequest) isFlexible() bool {
	return r.isFlexibleVersion(r.Version)
}

func (r *AlterReplicaLogDirsRequest) isFlexibleVersion(version int16) bool {
	return version >= 2
}

func (r *AlterReplicaLogDirsRequest) requiredVersion() KafkaVersion {
	switch r.Version {
	case 2:
		return V2_8_0_0
	case 1:
		return V2_0_0_0
	default:
		return V1_1_0_0
	}
}

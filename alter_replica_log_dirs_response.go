package sarama

import "time"

// AlterReplicaLogDirsResponse reports the result for each partition of an
// AlterReplicaLogDirsRequest.
type AlterReplicaLogDirsResponse struct {
	// Version 1 is the same as version 0; on quota violation brokers send out
	// responses before throttling.
	// Version 2 enables flexible versions.
	Version      int16
	ThrottleTime time.Duration
	Results      []AlterReplicaLogDirTopicResult
}

// AlterReplicaLogDirTopicResult holds the results for the partitions of one topic.
type AlterReplicaLogDirTopicResult struct {
	TopicName  string
	Partitions []AlterReplicaLogDirPartitionResult
}

// AlterReplicaLogDirPartitionResult holds the result for one partition.
type AlterReplicaLogDirPartitionResult struct {
	PartitionIndex int32
	ErrorCode      KError
}

func (r *AlterReplicaLogDirsResponse) setVersion(v int16) {
	r.Version = v
}

func (r *AlterReplicaLogDirsResponse) encode(pe packetEncoder) error {
	pe.putDurationMs(r.ThrottleTime)
	if err := pe.putArrayLength(len(r.Results)); err != nil {
		return err
	}
	for _, topic := range r.Results {
		if err := pe.putString(topic.TopicName); err != nil {
			return err
		}
		if err := pe.putArrayLength(len(topic.Partitions)); err != nil {
			return err
		}
		for _, partition := range topic.Partitions {
			pe.putInt32(partition.PartitionIndex)
			pe.putKError(partition.ErrorCode)
			pe.putEmptyTaggedFieldArray()
		}
		pe.putEmptyTaggedFieldArray()
	}
	pe.putEmptyTaggedFieldArray()
	return nil
}

func (r *AlterReplicaLogDirsResponse) decode(pd packetDecoder, version int16) (err error) {
	r.Version = version
	if r.ThrottleTime, err = pd.getDurationMs(); err != nil {
		return err
	}
	n, err := pd.getArrayLength()
	if err != nil {
		return err
	}
	if n < 0 {
		return errInvalidArrayLength
	}
	r.Results = make([]AlterReplicaLogDirTopicResult, n)
	for i := range r.Results {
		topic := &r.Results[i]
		if topic.TopicName, err = pd.getString(); err != nil {
			return err
		}
		m, err := pd.getArrayLength()
		if err != nil {
			return err
		}
		if m < 0 {
			return errInvalidArrayLength
		}
		topic.Partitions = make([]AlterReplicaLogDirPartitionResult, m)
		for j := range topic.Partitions {
			partition := &topic.Partitions[j]
			if partition.PartitionIndex, err = pd.getInt32(); err != nil {
				return err
			}
			if partition.ErrorCode, err = pd.getKError(); err != nil {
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

func (r *AlterReplicaLogDirsResponse) key() int16 {
	return apiKeyAlterReplicaLogDirs
}

func (r *AlterReplicaLogDirsResponse) version() int16 {
	return r.Version
}

func (r *AlterReplicaLogDirsResponse) headerVersion() int16 {
	if r.Version >= 2 {
		return 1
	}
	return 0
}

func (r *AlterReplicaLogDirsResponse) isValidVersion() bool {
	return r.Version >= 0 && r.Version <= 2
}

func (r *AlterReplicaLogDirsResponse) isFlexible() bool {
	return r.isFlexibleVersion(r.Version)
}

func (r *AlterReplicaLogDirsResponse) isFlexibleVersion(version int16) bool {
	return version >= 2
}

func (r *AlterReplicaLogDirsResponse) requiredVersion() KafkaVersion {
	switch r.Version {
	case 2:
		return V2_8_0_0
	case 1:
		return V2_0_0_0
	default:
		return V1_1_0_0
	}
}

func (r *AlterReplicaLogDirsResponse) throttleTime() time.Duration {
	return r.ThrottleTime
}

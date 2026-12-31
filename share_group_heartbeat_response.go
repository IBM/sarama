package sarama

import "time"

// ShareGroupHeartbeatResponse is the answer to a ShareGroupHeartbeatRequest.
type ShareGroupHeartbeatResponse struct {
	Version      int16
	ThrottleTime time.Duration
	ErrorCode    KError
	ErrorMessage *string
	MemberID     *string

	// MemberEpoch is the epoch to send in the next heartbeat
	MemberEpoch int32

	// HeartbeatInterval is how long to wait before the next heartbeat
	HeartbeatInterval time.Duration

	// Assignment is nil if the assigned partitions did not change, an empty
	// Assignment means that the member has no partitions
	Assignment *ShareGroupHeartbeatAssignment
}

// ShareGroupHeartbeatAssignment contains all partitions assigned to a member.
type ShareGroupHeartbeatAssignment struct {
	TopicPartitions []ShareGroupHeartbeatTopicPartitions
}

// ShareGroupHeartbeatTopicPartitions contains the assigned partitions of a topic.
type ShareGroupHeartbeatTopicPartitions struct {
	TopicID    Uuid
	Partitions []int32
}

func (t *ShareGroupHeartbeatTopicPartitions) encode(pe packetEncoder) error {
	if err := pe.putUuid(t.TopicID); err != nil {
		return err
	}

	if err := pe.putInt32Array(t.Partitions); err != nil {
		return err
	}

	pe.putEmptyTaggedFieldArray()

	return nil
}

func (t *ShareGroupHeartbeatTopicPartitions) decode(pd packetDecoder) (err error) {
	if t.TopicID, err = pd.getUuid(); err != nil {
		return err
	}

	if t.Partitions, err = pd.getInt32Array(); err != nil {
		return err
	}

	_, err = pd.getEmptyTaggedFieldArray()

	return err
}

func (a *ShareGroupHeartbeatAssignment) encode(pe packetEncoder) error {
	if err := pe.putArrayLength(len(a.TopicPartitions)); err != nil {
		return err
	}

	for i := range a.TopicPartitions {
		if err := a.TopicPartitions[i].encode(pe); err != nil {
			return err
		}
	}

	pe.putEmptyTaggedFieldArray()

	return nil
}

func (a *ShareGroupHeartbeatAssignment) decode(pd packetDecoder) error {
	n, err := pd.getArrayLength()
	if err != nil {
		return err
	}

	a.TopicPartitions = make([]ShareGroupHeartbeatTopicPartitions, n)

	for i := range a.TopicPartitions {
		if err := a.TopicPartitions[i].decode(pd); err != nil {
			return err
		}
	}

	_, err = pd.getEmptyTaggedFieldArray()

	return err
}

func (r *ShareGroupHeartbeatResponse) encode(pe packetEncoder) error {
	if !r.isValidVersion() {
		return PacketEncodingError{"invalid or unsupported ShareGroupHeartbeatResponse version"}
	}

	pe.putDurationMs(r.ThrottleTime)

	pe.putKError(r.ErrorCode)

	if err := pe.putNullableString(r.ErrorMessage); err != nil {
		return err
	}

	if err := pe.putNullableString(r.MemberID); err != nil {
		return err
	}

	pe.putInt32(r.MemberEpoch)

	pe.putDurationMs(r.HeartbeatInterval)

	// a nullable struct starts with one byte, -1 if it is null and 1 if it follows
	if r.Assignment == nil {
		pe.putInt8(-1)
	} else {
		pe.putInt8(1)

		if err := r.Assignment.encode(pe); err != nil {
			return err
		}
	}

	pe.putEmptyTaggedFieldArray()

	return nil
}

func (r *ShareGroupHeartbeatResponse) decode(pd packetDecoder, version int16) (err error) {
	r.Version = version

	if !r.isValidVersion() {
		return PacketDecodingError{"invalid or unsupported ShareGroupHeartbeatResponse version"}
	}

	if r.ThrottleTime, err = pd.getDurationMs(); err != nil {
		return err
	}

	if r.ErrorCode, err = pd.getKError(); err != nil {
		return err
	}

	if r.ErrorMessage, err = pd.getNullableString(); err != nil {
		return err
	}

	if r.MemberID, err = pd.getNullableString(); err != nil {
		return err
	}

	if r.MemberEpoch, err = pd.getInt32(); err != nil {
		return err
	}

	if r.HeartbeatInterval, err = pd.getDurationMs(); err != nil {
		return err
	}

	hasAssignment, err := pd.getInt8()
	if err != nil {
		return err
	}

	if hasAssignment >= 0 {
		r.Assignment = new(ShareGroupHeartbeatAssignment)

		if err := r.Assignment.decode(pd); err != nil {
			return err
		}
	}

	_, err = pd.getEmptyTaggedFieldArray()

	return err
}

func (r *ShareGroupHeartbeatResponse) key() int16 { return apiKeyShareGroupHeartbeat }

func (r *ShareGroupHeartbeatResponse) version() int16 { return r.Version }

func (r *ShareGroupHeartbeatResponse) setVersion(v int16) { r.Version = v }

func (r *ShareGroupHeartbeatResponse) headerVersion() int16 { return 1 }

func (r *ShareGroupHeartbeatResponse) isValidVersion() bool { return r.Version == 1 }

func (r *ShareGroupHeartbeatResponse) isFlexible() bool { return true }

func (r *ShareGroupHeartbeatResponse) isFlexibleVersion(version int16) bool { return version >= 0 }

func (r *ShareGroupHeartbeatResponse) requiredVersion() KafkaVersion { return V4_1_0_0 }

func (r *ShareGroupHeartbeatResponse) throttleTime() time.Duration { return r.ThrottleTime }

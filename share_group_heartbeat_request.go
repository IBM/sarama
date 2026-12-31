package sarama

// ShareGroupHeartbeatRequest is sent by a member of a share group (KIP-932) to
// join the group, to stay in it and to leave it.
type ShareGroupHeartbeatRequest struct {
	Version int16
	GroupID string

	// MemberID is chosen by the member and stays the same until it stops
	MemberID string

	// MemberEpoch is 0 to join the group and -1 to leave it, otherwise it is
	// the epoch from the last response
	MemberEpoch int32

	// RackID is nil if there is no rack, or if it did not change since the
	// last heartbeat
	RackID *string

	// SubscribedTopicNames is nil if the topics did not change since the last
	// heartbeat, an empty slice unsubscribes from all topics
	SubscribedTopicNames []string
}

func (r *ShareGroupHeartbeatRequest) encode(pe packetEncoder) error {
	if !r.isValidVersion() {
		return PacketEncodingError{"invalid or unsupported ShareGroupHeartbeatRequest version"}
	}

	if err := pe.putString(r.GroupID); err != nil {
		return err
	}

	if err := pe.putString(r.MemberID); err != nil {
		return err
	}

	pe.putInt32(r.MemberEpoch)

	if err := pe.putNullableString(r.RackID); err != nil {
		return err
	}

	// putStringArray would write nil as an empty array
	if r.SubscribedTopicNames == nil {
		if err := pe.putArrayLength(-1); err != nil {
			return err
		}
	} else {
		if err := pe.putStringArray(r.SubscribedTopicNames); err != nil {
			return err
		}
	}

	pe.putEmptyTaggedFieldArray()

	return nil
}

func (r *ShareGroupHeartbeatRequest) decode(pd packetDecoder, version int16) (err error) {
	r.Version = version

	if !r.isValidVersion() {
		return PacketDecodingError{"invalid or unsupported ShareGroupHeartbeatRequest version"}
	}

	if r.GroupID, err = pd.getString(); err != nil {
		return err
	}

	if r.MemberID, err = pd.getString(); err != nil {
		return err
	}

	if r.MemberEpoch, err = pd.getInt32(); err != nil {
		return err
	}

	if r.RackID, err = pd.getNullableString(); err != nil {
		return err
	}

	// getStringArray returns nil for a null array and for an empty one
	first, err := pd.peekInt8(0)
	if err != nil {
		return err
	}

	if r.SubscribedTopicNames, err = pd.getStringArray(); err != nil {
		return err
	}

	if r.SubscribedTopicNames == nil && first != 0 {
		r.SubscribedTopicNames = []string{}
	}

	_, err = pd.getEmptyTaggedFieldArray()

	return err
}

func (r *ShareGroupHeartbeatRequest) key() int16 { return apiKeyShareGroupHeartbeat }

func (r *ShareGroupHeartbeatRequest) version() int16 { return r.Version }

func (r *ShareGroupHeartbeatRequest) setVersion(v int16) { r.Version = v }

func (r *ShareGroupHeartbeatRequest) headerVersion() int16 { return 2 }

// isValidVersion only accepts version 1, because version 0 was a preview in
// Kafka 4.0 and Kafka 4.1 removed it.
func (r *ShareGroupHeartbeatRequest) isValidVersion() bool { return r.Version == 1 }

func (r *ShareGroupHeartbeatRequest) isFlexible() bool { return true }

func (r *ShareGroupHeartbeatRequest) isFlexibleVersion(version int16) bool { return version >= 0 }

func (r *ShareGroupHeartbeatRequest) requiredVersion() KafkaVersion { return V4_1_0_0 }

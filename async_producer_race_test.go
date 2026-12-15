//go:build !functional

package sarama

import (
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// retryHandler must not read a message after sending it to p.input;
// the receiving goroutine can mutate it
func TestRetryHandlerHeadersRace(t *testing.T) {
	conf := NewTestConfig()
	conf.Version = V0_11_0_0 // -> version 2, so ByteSize reads msg.Headers

	p := &asyncProducer{
		conf:    conf,
		retries: make(chan *ProducerMessage),
		input:   make(chan *ProducerMessage),
	}

	done := make(chan struct{})
	go func() { defer close(done); p.retryHandler() }()

	const numMessages = 10
	received := make(chan struct{})
	// Stands in for dispatcher(), which applies Producer.Interceptors to every
	// message it receives from p.input, retries included. A tracing interceptor
	// appends to msg.Headers.
	go func() {
		defer close(received)
		for range numMessages {
			msg := <-p.input
			msg.Headers = append(msg.Headers, RecordHeader{Key: []byte("traceparent")})
		}
	}()

	for range numMessages {
		p.retries <- &ProducerMessage{Topic: "t", Value: StringEncoder("x")}
	}
	<-received
	close(p.retries)
	<-done
	close(p.input)
}

func TestIdempotentEpochExhaustionRace(t *testing.T) {
	const newProducerID = 2000

	broker := NewMockBroker(t, 1)
	defer broker.Close()
	broker.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest":       NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID()),
		"InitProducerIDRequest": NewMockInitProducerIDResponse(t).SetProducerID(newProducerID),
	})

	conf := NewTestConfig()
	conf.Version = V0_11_0_0
	conf.Producer.Idempotent = true
	conf.Producer.RequiredAcks = WaitForAll
	conf.Net.MaxOpenRequests = 1
	client, err := NewClient([]string{broker.Addr()}, conf)
	require.NoError(t, err)
	defer safeClose(t, client)

	p := &asyncProducer{
		conf:   conf,
		client: client,
		txnmgr: &transactionManager{
			producerID:      1000,
			producerEpoch:   math.MaxInt16,
			sequenceNumbers: make(map[string]int32),
			client:          client,
		},
	}

	manager := p.txnmgr
	manager.getAndAddSequenceNumbers("t", 0, 3)

	var wg sync.WaitGroup
	wg.Go(func() {
		p.txnmgr.getAndAddSequenceNumbers("t", 1, 1)
	})
	wg.Go(p.bumpIdempotentProducerEpoch)
	p.bumpIdempotentProducerEpoch()
	wg.Wait()

	producerID, epoch, first := manager.getAndAddSequenceNumbers("t", 0, 1)
	assert.Equal(t, int64(newProducerID), producerID)
	assert.Equal(t, int16(1), epoch)
	assert.Zero(t, first)
}

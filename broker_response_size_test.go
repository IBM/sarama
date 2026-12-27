package sarama

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// silentTestBroker accepts one connection, reads the requests sent over it and
// never answers them, like a broker that has stopped responding. closeConn
// drops the connection so an in-flight request ends.
type silentTestBroker struct {
	addr     string
	requests chan *request
	stop     chan struct{}
	stopOnce sync.Once
}

func newSilentTestBroker(t *testing.T) *silentTestBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	s := &silentTestBroker{
		addr:     ln.Addr().String(),
		requests: make(chan *request, 4),
		stop:     make(chan struct{}),
	}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		go func() {
			<-s.stop
			_ = conn.Close()
		}()
		for {
			req, _, err := decodeRequest(conn)
			if err != nil {
				return
			}
			s.requests <- req
		}
	}()
	return s
}

func (s *silentTestBroker) closeConn() {
	s.stopOnce.Do(func() { close(s.stop) })
}

// TestBrokerResponseSizeDoesNotWaitForInFlightRequest verifies that
// ResponseSize reports a request whose response has not arrived yet without
// waiting for the broker lock held by the in-flight request. It used to block
// for Net.ReadTimeout on a broker that did not answer.
func TestBrokerResponseSizeDoesNotWaitForInFlightRequest(t *testing.T) {
	t.Parallel()

	server := newSilentTestBroker(t)
	conf := NewTestConfig()
	broker := NewBroker(server.addr)
	require.NoError(t, broker.Open(conf))
	defer func() { _ = broker.Close() }()
	defer server.closeConn()

	requestErr := make(chan error, 1)
	go func() {
		_, err := broker.GetMetadata(&MetadataRequest{})
		requestErr <- err
	}()

	// The request has reached the broker and waits for its response.
	select {
	case <-server.requests:
	case <-time.After(5 * time.Second):
		t.Fatal("request was not sent")
	}

	sizeCh := make(chan int, 1)
	go func() { sizeCh <- broker.ResponseSize() }()
	select {
	case size := <-sizeCh:
		require.Equal(t, 1, size)
	case <-time.After(time.Second):
		t.Fatal("ResponseSize blocked while a request was in flight")
	}

	// When the connection drops, the in-flight response is given up and the
	// count goes back down.
	server.closeConn()
	select {
	case <-requestErr:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not return after the connection closed")
	}
	require.Eventually(t, func() bool { return broker.ResponseSize() == 0 }, 5*time.Second, 10*time.Millisecond)
}

// TestLeastLoadedBrokerSkipsBrokerWithInFlightRequest verifies that a metadata
// refresh can pick another broker while one broker waits for a response.
func TestLeastLoadedBrokerSkipsBrokerWithInFlightRequest(t *testing.T) {
	t.Parallel()

	server := newSilentTestBroker(t)
	conf := NewTestConfig()
	busy := NewBroker(server.addr)
	require.NoError(t, busy.Open(conf))
	defer func() { _ = busy.Close() }()
	defer server.closeConn()
	idle := NewBroker("127.0.0.1:1")

	c := &client{
		conf:    conf,
		brokers: map[int32]*Broker{1: busy, 2: idle},
	}

	requestErr := make(chan error, 1)
	go func() {
		_, err := busy.GetMetadata(&MetadataRequest{})
		requestErr <- err
	}()
	select {
	case <-server.requests:
	case <-time.After(5 * time.Second):
		t.Fatal("request was not sent")
	}

	picked := make(chan *Broker, 1)
	go func() { picked <- c.LeastLoadedBroker() }()
	select {
	case b := <-picked:
		require.Same(t, idle, b)
	case <-time.After(time.Second):
		t.Fatal("LeastLoadedBroker blocked while a request was in flight")
	}

	server.closeConn()
	select {
	case <-requestErr:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not return after the connection closed")
	}
}

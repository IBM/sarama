//go:build !functional

package sarama

import (
	"bytes"
	"errors"
	"log"
	"os"
	"os/signal"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rcrowley/go-metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

var (
	testMsg = StringEncoder("Foo")
	testKey = StringEncoder("Bar")
)

// If a particular offset is provided then messages are consumed starting from
// that offset.
func TestConsumerOffsetManual(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)

	manualOffset := int64(1234)
	offsetNewest := int64(2345)
	offsetNewestAfterFetchRequest := int64(3456)

	mockFetchResponse := NewMockFetchResponse(t, 1)

	// skipped because parseRecords(): offset < child.offset
	mockFetchResponse.SetMessage("my_topic", 0, manualOffset-1, testMsg)

	for i := range int64(10) {
		mockFetchResponse.SetMessage("my_topic", 0, i+manualOffset, testMsg)
	}

	mockFetchResponse.SetHighWaterMark("my_topic", 0, offsetNewestAfterFetchRequest)

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, offsetNewest),
		"FetchRequest": mockFetchResponse,
	})

	// When
	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := master.ConsumePartition("my_topic", 0, manualOffset)
	if err != nil {
		t.Fatal(err)
	}

	// Then
	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewest, hwmo)
	}
	for i := range int64(10) {
		select {
		case message := <-consumer.Messages():
			assertMessageOffset(t, message, i+manualOffset)
		case err := <-consumer.Errors():
			t.Error(err)
		}
	}

	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewestAfterFetchRequest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewestAfterFetchRequest, hwmo)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

// If a message is given a key, it can be correctly collected while consuming.
func TestConsumerMessageWithKey(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)

	manualOffset := int64(1234)
	offsetNewest := int64(2345)
	offsetNewestAfterFetchRequest := int64(3456)

	mockFetchResponse := NewMockFetchResponse(t, 1)

	// skipped because parseRecords(): offset < child.offset
	mockFetchResponse.SetMessageWithKey("my_topic", 0, manualOffset-1, testKey, testMsg)

	for i := range int64(10) {
		mockFetchResponse.SetMessageWithKey("my_topic", 0, i+manualOffset, testKey, testMsg)
	}

	mockFetchResponse.SetHighWaterMark("my_topic", 0, offsetNewestAfterFetchRequest)

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, offsetNewest),
		"FetchRequest": mockFetchResponse,
	})

	// When
	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := master.ConsumePartition("my_topic", 0, manualOffset)
	if err != nil {
		t.Fatal(err)
	}

	// Then
	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewest, hwmo)
	}
	for i := range int64(10) {
		select {
		case message := <-consumer.Messages():
			assertMessageOffset(t, message, i+manualOffset)
			assertMessageKey(t, message, testKey)
			assertMessageValue(t, message, testMsg)
		case err := <-consumer.Errors():
			t.Error(err)
		}
	}

	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewestAfterFetchRequest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewestAfterFetchRequest, hwmo)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

func TestPauseResumeConsumption(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)

	const newestOffsetBroker = 1233
	const maxOffsetBroker = newestOffsetBroker + 10
	offsetBroker := newestOffsetBroker
	offsetClient := offsetBroker

	mockFetchResponse := NewMockFetchResponse(t, 1)
	mockFetchResponse.SetMessage("my_topic", 0, int64(newestOffsetBroker), testMsg)
	offsetBroker++

	brokerResponses := map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, int64(newestOffsetBroker)),
		"FetchRequest": mockFetchResponse,
	}

	broker0.SetHandlerByMap(brokerResponses)

	// When
	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := master.ConsumePartition("my_topic", 0, OffsetNewest)
	if err != nil {
		t.Fatal(err)
	}

	// pause the consumption
	consumer.Pause()

	// set more msgs on broker
	for ; offsetBroker < maxOffsetBroker; offsetBroker++ {
		mockFetchResponse = mockFetchResponse.SetMessage("my_topic", 0, int64(offsetBroker), testMsg)
	}
	brokerResponses["FetchRequest"] = mockFetchResponse
	broker0.SetHandlerByMap(brokerResponses)

	keepConsuming := true
	for keepConsuming {
		select {
		case message := <-consumer.Messages():
			// only the first msg is expected to be consumed
			offsetClient++
			assertMessageOffset(t, message, int64(newestOffsetBroker))
		case err := <-consumer.Errors():
			t.Fatal(err)
		case <-time.After(time.Second):
			// is expected to timedout once the consumption is pauses
			keepConsuming = false
		}
	}

	// lets resume the consumption in order to consume the new msgs
	consumer.Resume()

	for offsetClient < maxOffsetBroker {
		select {
		case message := <-consumer.Messages():
			assertMessageOffset(t, message, int64(offsetClient))
			offsetClient += 1
		case err := <-consumer.Errors():
			t.Fatal("Error: ", err)
		case <-time.After(time.Second * 10):
			t.Fatal("consumer timed out . Offset: ", offsetClient)
		}
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

// If `OffsetNewest` is passed as the initial offset then the first consumed
// message indeed corresponds to the offset that broker claims to be the
// newest in its metadata response.
func TestConsumerOffsetNewest(t *testing.T) {
	// Given
	offsetNewest := int64(10)
	offsetNewestAfterFetchRequest := int64(50)
	broker0 := NewMockBroker(t, 0)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, offsetNewest).
			SetOffset("my_topic", 0, OffsetOldest, 7),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 9, testMsg). // skipped because parseRecords(): offset < child.offset
			SetMessage("my_topic", 0, 10, testMsg).
			SetMessage("my_topic", 0, 11, testMsg).
			SetHighWaterMark("my_topic", 0, offsetNewestAfterFetchRequest),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, OffsetNewest)
	if err != nil {
		t.Fatal(err)
	}

	// Then
	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewest, hwmo)
	}
	assertMessageOffset(t, <-consumer.Messages(), 10)
	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewestAfterFetchRequest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewestAfterFetchRequest, hwmo)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

// If `OffsetOldest` is passed as the initial offset then the first consumed
// message is indeed the first available in the partition.
func TestConsumerOffsetOldest(t *testing.T) {
	// Given
	offsetNewest := int64(10)
	broker0 := NewMockBroker(t, 0)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, offsetNewest).
			SetOffset("my_topic", 0, OffsetOldest, 7),
		"FetchRequest": NewMockFetchResponse(t, 1).
			// skipped because parseRecords(): offset < child.offset
			SetMessage("my_topic", 0, 6, testMsg).
			// these will get to the Messages() channel
			SetMessage("my_topic", 0, 7, testMsg).
			SetMessage("my_topic", 0, 8, testMsg).
			SetMessage("my_topic", 0, 9, testMsg).
			SetHighWaterMark("my_topic", 0, offsetNewest),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, OffsetOldest)
	if err != nil {
		t.Fatal(err)
	}

	// Then
	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewest, hwmo)
	}
	assertMessageOffset(t, <-consumer.Messages(), int64(7))
	if hwmo := consumer.HighWaterMarkOffset(); hwmo != offsetNewest {
		t.Errorf("Expected high water mark offset %d, found %d", offsetNewest, hwmo)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

// It is possible to close a partition consumer and create the same anew.
func TestConsumerRecreate(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, 1000),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 10, testMsg),
	})

	c, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	pc, err := c.ConsumePartition("my_topic", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertMessageOffset(t, <-pc.Messages(), 10)

	// When
	safeClose(t, pc)
	pc, err = c.ConsumePartition("my_topic", 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	// Then
	assertMessageOffset(t, <-pc.Messages(), 10)

	safeClose(t, pc)
	safeClose(t, c)
	broker0.Close()
}

// An attempt to consume the same partition twice should fail.
func TestConsumerDuplicate(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, 1000),
		"FetchRequest": NewMockFetchResponse(t, 1),
	})

	config := NewTestConfig()
	config.ChannelBufferSize = 0
	c, err := NewConsumer([]string{broker0.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	pc1, err := c.ConsumePartition("my_topic", 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	// When
	pc2, err := c.ConsumePartition("my_topic", 0, 0)

	// Then
	var target ConfigurationError
	ok := errors.As(err, &target)
	if pc2 != nil || !ok || string(target) != "That topic/partition is already being consumed" {
		t.Fatal("A partition cannot be consumed twice at the same time")
	}

	safeClose(t, pc1)
	safeClose(t, c)
	broker0.Close()
}

func runConsumerLeaderRefreshErrorTestWithConfig(t *testing.T, config *Config) {
	// Given
	broker0 := NewMockBroker(t, 100)

	// Stage 1: my_topic/0 served by broker0
	Logger.Printf("    STAGE 1")

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 123).
			SetOffset("my_topic", 0, OffsetNewest, 1000),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 123, testMsg),
	})

	c, err := NewConsumer([]string{broker0.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	pc, err := c.ConsumePartition("my_topic", 0, OffsetOldest)
	if err != nil {
		t.Fatal(err)
	}

	assertMessageOffset(t, <-pc.Messages(), 123)

	// Stage 2: broker0 says that it is no longer the leader for my_topic/0,
	// but the requests to retrieve metadata fail with network timeout.
	Logger.Printf("    STAGE 2")

	fetchResponse2 := &FetchResponse{}
	fetchResponse2.AddError("my_topic", 0, ErrNotLeaderForPartition)

	broker0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest": NewMockWrapper(fetchResponse2),
	})

	if consErr := <-pc.Errors(); !errors.Is(consErr.Err, ErrOutOfBrokers) {
		t.Errorf("Unexpected error: %v", consErr.Err)
	}

	// Stage 3: finally the metadata returned by broker0 tells that broker1 is
	// a new leader for my_topic/0. Consumption resumes.

	Logger.Printf("    STAGE 3")

	broker1 := NewMockBroker(t, 101)

	broker1.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 124, testMsg),
	})
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetBroker(broker1.Addr(), broker1.BrokerID()).
			SetLeader("my_topic", 0, broker1.BrokerID()),
	})

	assertMessageOffset(t, <-pc.Messages(), 124)

	safeClose(t, pc)
	safeClose(t, c)
	broker1.Close()
	broker0.Close()
}

// If consumer fails to refresh metadata it keeps retrying with frequency
// specified by `Config.Consumer.Retry.Backoff`.
func TestConsumerLeaderRefreshError(t *testing.T) {
	config := NewTestConfig()
	config.Net.ReadTimeout = 100 * time.Millisecond
	config.Consumer.Retry.Backoff = 200 * time.Millisecond
	config.Consumer.Return.Errors = true
	config.Metadata.Retry.Max = 0

	runConsumerLeaderRefreshErrorTestWithConfig(t, config)
}

func TestConsumerLeaderRefreshErrorWithBackoffFunc(t *testing.T) {
	var calls atomic.Int32

	config := NewTestConfig()
	config.Net.ReadTimeout = 100 * time.Millisecond
	config.Consumer.Retry.BackoffFunc = func(retries int) time.Duration {
		calls.Add(1)
		return 200 * time.Millisecond
	}
	config.Consumer.Return.Errors = true
	config.Metadata.Retry.Max = 0

	runConsumerLeaderRefreshErrorTestWithConfig(t, config)

	// we expect at least one call to our backoff function
	if calls.Load() == 0 {
		t.Fail()
	}
}

func TestConsumerInvalidTopic(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 100)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()),
	})

	c, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	// When
	pc, err := c.ConsumePartition("my_topic", 0, OffsetOldest)

	// Then
	if pc != nil || !errors.Is(err, ErrUnknownTopicOrPartition) {
		t.Errorf("Should fail with, err=%v", err)
	}

	safeClose(t, c)
	broker0.Close()
}

// Nothing bad happens if a partition consumer that has no leader assigned at
// the moment is closed.
func TestConsumerClosePartitionWithoutLeader(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 100)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 123).
			SetOffset("my_topic", 0, OffsetNewest, 1000),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 123, testMsg),
	})

	config := NewTestConfig()
	config.Net.ReadTimeout = 100 * time.Millisecond
	config.Consumer.Retry.Backoff = 100 * time.Millisecond
	config.Consumer.Return.Errors = true
	config.Metadata.Retry.Max = 0
	c, err := NewConsumer([]string{broker0.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	pc, err := c.ConsumePartition("my_topic", 0, OffsetOldest)
	if err != nil {
		t.Fatal(err)
	}

	assertMessageOffset(t, <-pc.Messages(), 123)

	// broker0 says that it is no longer the leader for my_topic/0, but the
	// requests to retrieve metadata fail with network timeout.
	fetchResponse2 := &FetchResponse{}
	fetchResponse2.AddError("my_topic", 0, ErrNotLeaderForPartition)

	broker0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest": NewMockWrapper(fetchResponse2),
	})

	// When
	if consErr := <-pc.Errors(); !errors.Is(consErr.Err, ErrOutOfBrokers) {
		t.Errorf("Unexpected error: %v", consErr.Err)
	}

	// Then: the partition consumer can be closed without any problem.
	safeClose(t, pc)
	safeClose(t, c)
	broker0.Close()
}

// If the initial offset passed on partition consumer creation is out of the
// actual offset range for the partition, then the partition consumer stops
// immediately closing its output channels.
func TestConsumerShutsDownOutOfRange(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)
	fetchResponse := new(FetchResponse)
	fetchResponse.AddError("my_topic", 0, ErrOffsetOutOfRange)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 7),
		"FetchRequest": NewMockWrapper(fetchResponse),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, 101)
	if err != nil {
		t.Fatal(err)
	}

	// Then: consumer should shut down closing its messages and errors channels.
	if _, ok := <-consumer.Messages(); ok {
		t.Error("Expected the consumer to shut down")
	}
	safeClose(t, consumer)

	safeClose(t, master)
	broker0.Close()
}

// If a fetch response contains messages with offsets that are smaller then
// requested, then such messages are ignored.
func TestConsumerExtraOffsets(t *testing.T) {
	// Given
	legacyFetchResponse := &FetchResponse{}
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 1)
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 2)
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 3)
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 4)
	newFetchResponse := &FetchResponse{Version: 5}
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 1)
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 2)
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 3)
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 4)
	newFetchResponse.SetLastOffsetDelta("my_topic", 0, 4)
	newFetchResponse.SetLastStableOffset("my_topic", 0, 4)
	for _, fetchResponse1 := range []*FetchResponse{legacyFetchResponse, newFetchResponse} {
		cfg := NewTestConfig()
		cfg.Consumer.Return.Errors = true
		if fetchResponse1.Version >= 5 {
			cfg.Version = V0_11_0_0
		}

		broker0 := NewMockBroker(t, 0)
		fetchResponse2 := &FetchResponse{}
		fetchResponse2.Version = fetchResponse1.Version
		fetchResponse2.AddError("my_topic", 0, ErrNoError)
		broker0.SetHandlerByMap(map[string]MockResponse{
			"MetadataRequest": NewMockMetadataResponse(t).
				SetBroker(broker0.Addr(), broker0.BrokerID()).
				SetLeader("my_topic", 0, broker0.BrokerID()),
			"OffsetRequest": NewMockOffsetResponse(t).
				SetOffset("my_topic", 0, OffsetNewest, 1234).
				SetOffset("my_topic", 0, OffsetOldest, 0),
			"FetchRequest": NewMockSequence(fetchResponse1, fetchResponse2),
		})

		master, err := NewConsumer([]string{broker0.Addr()}, cfg)
		if err != nil {
			t.Fatal(err)
		}

		// When
		consumer, err := master.ConsumePartition("my_topic", 0, 3)
		if err != nil {
			t.Fatal(err)
		}

		// Then: messages with offsets 1 and 2 are not returned even though they
		// are present in the response.
		select {
		case msg := <-consumer.Messages():
			assertMessageOffset(t, msg, 3)
		case err := <-consumer.Errors():
			t.Fatal(err)
		}

		select {
		case msg := <-consumer.Messages():
			assertMessageOffset(t, msg, 4)
		case err := <-consumer.Errors():
			t.Fatal(err)
		}

		safeClose(t, consumer)
		safeClose(t, master)
		broker0.Close()
	}
}

// In some situations broker may return a block containing only
// messages older then requested, even though there would be
// more messages if higher offset was requested.
func TestConsumerReceivingFetchResponseWithTooOldRecords(t *testing.T) {
	// Given
	fetchResponse1 := &FetchResponse{Version: 5}
	fetchResponse1.AddRecord("my_topic", 0, nil, testMsg, 1)

	fetchResponse2 := &FetchResponse{Version: 5}
	fetchResponse2.AddRecord("my_topic", 0, nil, testMsg, 1000000)

	cfg := NewTestConfig()
	cfg.Consumer.Return.Errors = true
	cfg.Version = V0_11_0_0

	broker0 := NewMockBroker(t, 0)

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 0),
		"FetchRequest": NewMockSequence(fetchResponse1, fetchResponse2),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, 2)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-consumer.Messages():
		assertMessageOffset(t, msg, 1000000)
	case err := <-consumer.Errors():
		t.Fatal(err)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

func TestConsumeMessageWithNewerFetchAPIVersion(t *testing.T) {
	// Given
	fetchResponse1 := &FetchResponse{Version: 5}
	fetchResponse1.AddMessage("my_topic", 0, nil, testMsg, 1)
	fetchResponse1.AddMessage("my_topic", 0, nil, testMsg, 2)

	cfg := NewTestConfig()
	cfg.Version = V0_11_0_0

	broker0 := NewMockBroker(t, 0)
	fetchResponse2 := &FetchResponse{}
	fetchResponse2.Version = 4
	fetchResponse2.AddError("my_topic", 0, ErrNoError)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 0),
		"FetchRequest": NewMockSequence(fetchResponse1, fetchResponse2),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, 1)
	if err != nil {
		t.Fatal(err)
	}

	assertMessageOffset(t, <-consumer.Messages(), 1)
	assertMessageOffset(t, <-consumer.Messages(), 2)

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

func TestConsumeMessageWithSessionIDs(t *testing.T) {
	// Given
	fetchResponse1 := &FetchResponse{Version: 7}
	fetchResponse1.AddMessage("my_topic", 0, nil, testMsg, 1)
	fetchResponse1.AddMessage("my_topic", 0, nil, testMsg, 2)

	cfg := NewTestConfig()
	cfg.Version = V1_1_0_0

	broker0 := NewMockBroker(t, 0)
	fetchResponse2 := &FetchResponse{}
	fetchResponse2.Version = 7
	fetchResponse2.AddError("my_topic", 0, ErrNoError)

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 0),
		"FetchRequest": NewMockSequence(fetchResponse1, fetchResponse2),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, 1)
	if err != nil {
		t.Fatal(err)
	}

	assertMessageOffset(t, <-consumer.Messages(), 1)
	assertMessageOffset(t, <-consumer.Messages(), 2)

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()

	fetchReq := broker0.History()[3].Request.(*FetchRequest)
	if fetchReq.SessionID != 0 || fetchReq.SessionEpoch != -1 {
		t.Error("Expected session ID to be zero & Epoch to be -1")
	}
}

func TestConsumeMessagesFromReadReplica(t *testing.T) {
	withRefreshFrequency := func(frequency time.Duration) func(*Config) {
		return func(cfg *Config) {
			cfg.Metadata.RefreshFrequency = frequency
		}
	}
	preferredReplica := func(replicaID int32) preferredReadReplica {
		return preferredReadReplica{id: replicaID, ok: true}
	}
	assertOffsets := func(t *testing.T, c PartitionConsumer, offsets ...int64) {
		t.Helper()
		for _, want := range offsets {
			select {
			case msg, ok := <-c.Messages():
				require.Truef(t, ok, "partition consumer shut down before offset %d", want)
				assertMessageOffset(t, msg, want)
			case <-time.After(5 * time.Second):
				require.Failf(t, "timed out waiting for message", "offset %d", want)
			}
		}
	}

	t.Run("switches to preferred follower", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			leaderFetches: []readReplicaFetch{
				{records: []int64{1, 2}, preferredReadReplica: preferredReplica(1)},
			},
			followerFetches: []readReplicaFetch{
				{records: []int64{3, 4}},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("falls back to leader when preferred replica is unknown", func(t *testing.T) {
		const notInMetadata = 5
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			leaderFetches: []readReplicaFetch{
				{records: []int64{1, 2}, preferredReadReplica: preferredReplica(notInMetadata)},
				{records: []int64{3, 4}},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("falls back to leader on ErrReplicaNotAvailable", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			leaderFetches: []readReplicaFetch{
				{preferredReadReplica: preferredReplica(1)},
				{records: []int64{3, 4}},
			},
			followerFetches: []readReplicaFetch{
				{records: []int64{1, 2}},
				{err: ErrReplicaNotAvailable},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("falls back to leader on unknown error", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			leaderFetches: []readReplicaFetch{
				{preferredReadReplica: preferredReplica(1)},
				{records: []int64{3, 4}},
			},
			followerFetches: []readReplicaFetch{
				{records: []int64{1, 2}},
				{err: ErrUnknown},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("does not count the switch to the follower towards Retry.Max", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			configure: func(cfg *Config) {
				cfg.Consumer.Retry.Max = 1
				cfg.Consumer.Retry.Backoff = 10 * time.Millisecond
			},
			leaderFetches: []readReplicaFetch{
				{records: []int64{1, 2}, preferredReadReplica: preferredReplica(1)},
				{records: []int64{3, 4}},
			},
			followerFetches: []readReplicaFetch{
				{err: ErrNotLeaderForPartition},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("does not count the switch back to the leader towards Retry.Max", func(t *testing.T) {
		metadata := &failOnceMetadata{}
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			configure: func(cfg *Config) {
				cfg.Consumer.Retry.Max = 1
				// the preference lease; long enough for both dispatches to
				// the follower to run before it expires
				cfg.Metadata.RefreshFrequency = 500 * time.Millisecond
			},
			metadata: func(meta MockResponse) MockResponse {
				metadata.MockResponse = meta
				return metadata
			},
			leaderFetches: []readReplicaFetch{
				{
					records: []int64{1, 2}, preferredReadReplica: preferredReplica(1),
					// the dispatch to the follower fails once, so the child
					// reaches the follower with one failure counted
					before: func() { metadata.armed.Store(true) },
				},
				{records: []int64{3, 4}},
			},
			followerFetches: []readReplicaFetch{
				// no block for the partition until the preference expires
				{throttled: true},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("falls back to leader on out of range offset from follower", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			leaderFetches: []readReplicaFetch{
				{preferredReadReplica: preferredReplica(1)},
				{records: []int64{3, 4}},
			},
			followerFetches: []readReplicaFetch{
				{records: []int64{1, 2}},
				{err: ErrOffsetOutOfRange},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("expires after Metadata.RefreshFrequency and falls back to leader", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			configure: withRefreshFrequency(50 * time.Millisecond),
			leaderFetches: []readReplicaFetch{
				{records: []int64{1, 2}, preferredReadReplica: preferredReplica(1)},
				{records: []int64{4}},
			},
			followerFetches: []readReplicaFetch{
				{records: []int64{3}},
				{},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})

	t.Run("uses preferred follower when metadata refresh is disabled", func(t *testing.T) {
		c, cleanup := newReadReplicaTest(t, readReplicaTestConfig{
			configure: withRefreshFrequency(0),
			leaderFetches: []readReplicaFetch{
				{records: []int64{1, 2}, preferredReadReplica: preferredReplica(1)},
			},
			followerFetches: []readReplicaFetch{
				{records: []int64{3, 4}},
			},
		})
		defer cleanup()
		assertOffsets(t, c, 1, 2, 3, 4)
	})
}

type readReplicaTestConfig struct {
	configure       func(*Config)
	metadata        func(MockResponse) MockResponse
	leaderFetches   []readReplicaFetch
	followerFetches []readReplicaFetch
}

type readReplicaFetch struct {
	records              []int64
	preferredReadReplica preferredReadReplica
	err                  KError
	// throttled answers with a throttle time and no blocks
	throttled bool
	before    func()
}

// failOnceMetadata fails the topics in the next metadata response once armed
type failOnceMetadata struct {
	MockResponse
	armed atomic.Bool
}

func (m *failOnceMetadata) For(reqBody versionedDecoder) encoderWithHeader {
	res := m.MockResponse.For(reqBody)
	if m.armed.CompareAndSwap(true, false) {
		for _, topic := range res.(*MetadataResponse).Topics {
			topic.Err = ErrInvalidTopic
		}
	}
	return res
}

type preferredReadReplica struct {
	id int32
	ok bool
}

func (fetch readReplicaFetch) For(reqBody versionedDecoder) encoderWithHeader {
	if fetch.before != nil {
		fetch.before()
	}
	fetchRequest := reqBody.(*FetchRequest)
	response := &FetchResponse{Version: fetchRequest.Version}
	if fetch.throttled {
		response.ThrottleTime = time.Millisecond
		return response
	}
	for _, offset := range fetch.records {
		response.AddMessage("my_topic", 0, nil, testMsg, offset)
	}
	if !errors.Is(fetch.err, ErrNoError) {
		response.AddError("my_topic", 0, fetch.err)
	}
	preferredReadReplica := int32(invalidPreferredReplicaID)
	if fetch.preferredReadReplica.ok {
		preferredReadReplica = fetch.preferredReadReplica.id
	}
	response.getOrCreateBlock("my_topic", 0).PreferredReadReplica = preferredReadReplica
	return response
}

func newReadReplicaTest(t *testing.T, testConfig readReplicaTestConfig) (PartitionConsumer, func()) {
	t.Helper()

	cfg := NewTestConfig()
	cfg.Version = V2_3_0_0
	cfg.RackID = "consumer_rack"
	if testConfig.configure != nil {
		testConfig.configure(cfg)
	}

	leader := NewMockBroker(t, 0)
	var follower *MockBroker

	meta := NewMockMetadataResponse(t).
		SetBroker(leader.Addr(), leader.BrokerID()).
		SetLeader("my_topic", 0, leader.BrokerID())

	if testConfig.followerFetches != nil {
		follower = NewMockBroker(t, 1)
		meta.SetBroker(follower.Addr(), follower.BrokerID())
	}

	offsets := NewMockOffsetResponse(t).
		SetOffset("my_topic", 0, OffsetNewest, 1234).
		SetOffset("my_topic", 0, OffsetOldest, 0)

	var metadata MockResponse = meta
	if testConfig.metadata != nil {
		metadata = testConfig.metadata(meta)
	}

	toSequence := func(fetches []readReplicaFetch) MockResponse {
		responses := make([]any, len(fetches))
		for i, fetch := range fetches {
			responses[i] = fetch
		}
		return NewMockSequence(responses...)
	}

	leader.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": metadata,
		"OffsetRequest":   offsets,
		"FetchRequest":    toSequence(testConfig.leaderFetches),
	})
	if follower != nil {
		follower.SetHandlerByMap(map[string]MockResponse{
			"MetadataRequest": metadata,
			"OffsetRequest":   offsets,
			"FetchRequest":    toSequence(testConfig.followerFetches),
		})
	}

	master, err := NewConsumer([]string{leader.Addr()}, cfg)
	require.NoError(t, err)

	consumer, err := master.ConsumePartition("my_topic", 0, 1)
	require.NoError(t, err)

	return consumer, func() {
		safeClose(t, consumer)
		safeClose(t, master)
		if follower != nil {
			follower.Close()
		}
		leader.Close()
	}
}

// TestConsumeMessagesTrackLeader ensures that in the event that leadership of
// a topicPartition changes and no preferredReadReplica is specified, the
// consumer connects back to the new leader to resume consumption and doesn't
// continue consuming from the follower.
//
// See https://github.com/IBM/sarama/issues/1927
func TestConsumeMessagesTrackLeader(t *testing.T) {
	cfg := NewTestConfig()
	cfg.ClientID = t.Name()
	cfg.Metadata.RefreshFrequency = time.Millisecond * 50
	cfg.Consumer.Retry.Backoff = 0
	cfg.Net.MaxOpenRequests = 1
	cfg.Version = V2_1_0_0

	leader1 := NewMockBroker(t, 1)
	leader2 := NewMockBroker(t, 2)

	mockMetadataResponse1 := NewMockMetadataResponse(t).
		SetBroker(leader1.Addr(), leader1.BrokerID()).
		SetBroker(leader2.Addr(), leader2.BrokerID()).
		SetLeader("my_topic", 0, leader1.BrokerID())
	mockMetadataResponse2 := NewMockMetadataResponse(t).
		SetBroker(leader1.Addr(), leader1.BrokerID()).
		SetBroker(leader2.Addr(), leader2.BrokerID()).
		SetLeader("my_topic", 0, leader2.BrokerID())
	mockMetadataResponse3 := NewMockMetadataResponse(t).
		SetBroker(leader1.Addr(), leader1.BrokerID()).
		SetBroker(leader2.Addr(), leader2.BrokerID()).
		SetLeader("my_topic", 0, leader1.BrokerID())

	leader1.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse1,
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 0),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 1, testMsg).
			SetMessage("my_topic", 0, 2, testMsg),
	})

	leader2.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse1,
	})

	client, err := NewClient([]string{leader1.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := NewConsumerFromClient(client)
	if err != nil {
		t.Fatal(err)
	}

	pConsumer, err := consumer.ConsumePartition("my_topic", 0, 1)
	if err != nil {
		t.Fatal(err)
	}

	assertMessageOffset(t, <-pConsumer.Messages(), 1)
	assertMessageOffset(t, <-pConsumer.Messages(), 2)

	fetchEmptyResponse := &FetchResponse{Version: 10}
	fetchEmptyResponse.AddError("my_topic", 0, ErrNoError)
	leader1.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse2,
		"FetchRequest":    NewMockWrapper(fetchEmptyResponse),
	})
	leader2.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse2,
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 3, testMsg).
			SetMessage("my_topic", 0, 4, testMsg),
	})

	// wait for client to be aware that leadership has changed
	for {
		b, _ := client.Leader("my_topic", 0)
		if b.ID() == int32(2) {
			break
		}
		time.Sleep(time.Millisecond * 50)
	}

	assertMessageOffset(t, <-pConsumer.Messages(), 3)
	assertMessageOffset(t, <-pConsumer.Messages(), 4)

	leader1.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse3,
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 5, testMsg).
			SetMessage("my_topic", 0, 6, testMsg),
	})
	leader2.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse3,
		"FetchRequest":    NewMockWrapper(fetchEmptyResponse),
	})

	// wait for client to be aware that leadership has changed back again
	for {
		b, _ := client.Leader("my_topic", 0)
		if b.ID() == int32(1) {
			break
		}
		time.Sleep(time.Millisecond * 50)
	}

	assertMessageOffset(t, <-pConsumer.Messages(), 5)
	assertMessageOffset(t, <-pConsumer.Messages(), 6)

	safeClose(t, pConsumer)
	safeClose(t, consumer)
	safeClose(t, client)
	leader1.Close()
	leader2.Close()
}

// It is fine if offsets of fetched messages are not sequential (although
// strictly increasing!).
func TestConsumerNonSequentialOffsets(t *testing.T) {
	// Given
	legacyFetchResponse := &FetchResponse{}
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 5)
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 7)
	legacyFetchResponse.AddMessage("my_topic", 0, nil, testMsg, 11)
	newFetchResponse := &FetchResponse{Version: 5}
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 5)
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 7)
	newFetchResponse.AddRecord("my_topic", 0, nil, testMsg, 11)
	newFetchResponse.SetLastOffsetDelta("my_topic", 0, 11)
	newFetchResponse.SetLastStableOffset("my_topic", 0, 11)
	for _, fetchResponse1 := range []*FetchResponse{legacyFetchResponse, newFetchResponse} {
		cfg := NewTestConfig()
		if fetchResponse1.Version >= 4 {
			cfg.Version = V0_11_0_0
		}

		broker0 := NewMockBroker(t, 0)
		fetchResponse2 := &FetchResponse{Version: fetchResponse1.Version}
		fetchResponse2.AddError("my_topic", 0, ErrNoError)
		broker0.SetHandlerByMap(map[string]MockResponse{
			"MetadataRequest": NewMockMetadataResponse(t).
				SetBroker(broker0.Addr(), broker0.BrokerID()).
				SetLeader("my_topic", 0, broker0.BrokerID()),
			"OffsetRequest": NewMockOffsetResponse(t).
				SetOffset("my_topic", 0, OffsetNewest, 1234).
				SetOffset("my_topic", 0, OffsetOldest, 0),
			"FetchRequest": NewMockSequence(fetchResponse1, fetchResponse2),
		})

		master, err := NewConsumer([]string{broker0.Addr()}, cfg)
		if err != nil {
			t.Fatal(err)
		}

		// When
		consumer, err := master.ConsumePartition("my_topic", 0, 3)
		if err != nil {
			t.Fatal(err)
		}

		// Then: messages with offsets 1 and 2 are not returned even though they
		// are present in the response.
		assertMessageOffset(t, <-consumer.Messages(), 5)
		assertMessageOffset(t, <-consumer.Messages(), 7)
		assertMessageOffset(t, <-consumer.Messages(), 11)

		safeClose(t, consumer)
		safeClose(t, master)
		broker0.Close()
	}
}

// If leadership for a partition is changing then consumer resolves the new
// leader and switches to it.
func TestConsumerRebalancingMultiplePartitions(t *testing.T) {
	// initial setup
	seedBroker := NewMockBroker(t, 10)
	leader0 := NewMockBroker(t, 0)
	leader1 := NewMockBroker(t, 1)

	seedBroker.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(leader0.Addr(), leader0.BrokerID()).
			SetBroker(leader1.Addr(), leader1.BrokerID()).
			SetBroker(seedBroker.Addr(), seedBroker.BrokerID()).
			SetLeader("my_topic", 0, leader0.BrokerID()).
			SetLeader("my_topic", 1, leader1.BrokerID()),
	})

	mockOffsetResponse1 := NewMockOffsetResponse(t).
		SetOffset("my_topic", 0, OffsetOldest, 0).
		SetOffset("my_topic", 0, OffsetNewest, 1000).
		SetOffset("my_topic", 1, OffsetOldest, 0).
		SetOffset("my_topic", 1, OffsetNewest, 1000)
	leader0.SetHandlerByMap(map[string]MockResponse{
		"OffsetRequest": mockOffsetResponse1,
		"FetchRequest":  NewMockFetchResponse(t, 1),
	})
	leader1.SetHandlerByMap(map[string]MockResponse{
		"OffsetRequest": mockOffsetResponse1,
		"FetchRequest":  NewMockFetchResponse(t, 1),
	})

	// launch test goroutines
	config := NewTestConfig()
	config.ClientID = t.Name()
	config.Consumer.Retry.Backoff = 50
	master, err := NewConsumer([]string{seedBroker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	consumers := map[int32]PartitionConsumer{}
	checkMessage := func(partition int32, offset int) {
		c := consumers[partition]
		message := <-c.Messages()
		t.Logf("Received message my_topic-%d offset=%d", partition, message.Offset)
		if message.Offset != int64(offset) {
			t.Error("Incorrect message offset!", offset, partition, message.Offset)
		}
		if message.Partition != partition {
			t.Error("Incorrect message partition!")
		}
	}

	for i := range int32(2) {
		consumer, err := master.ConsumePartition("my_topic", i, 0)
		if err != nil {
			t.Fatal(err)
		}

		go func(c PartitionConsumer) {
			for err := range c.Errors() {
				t.Error(err)
			}
		}(consumer)

		consumers[i] = consumer
	}

	time.Sleep(50 * time.Millisecond)
	t.Log(`    STAGE 1:
	  * my_topic/0 -> leader0 will serve 4 messages
	  * my_topic/1 -> leader1 will serve 0 messages`)

	mockFetchResponse := NewMockFetchResponse(t, 1)
	for i := range 4 {
		mockFetchResponse.SetMessage("my_topic", 0, int64(i), testMsg)
	}
	leader0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest": mockFetchResponse,
	})

	for i := range 4 {
		checkMessage(0, i)
	}

	time.Sleep(50 * time.Millisecond)
	t.Log(`    STAGE 2:
	  * my_topic/0 -> leader0 will return NotLeaderForPartition
	                  seedBroker will give leader1 as serving my_topic/0 now
	  * my_topic/1 -> leader1 will serve 0 messages`)

	// leader0 says no longer leader of partition 0
	fetchResponse := new(FetchResponse)
	fetchResponse.AddError("my_topic", 0, ErrNotLeaderForPartition)
	metadataResponse := NewMockMetadataResponse(t).
		SetLeader("my_topic", 0, leader1.BrokerID()).
		SetLeader("my_topic", 1, leader1.BrokerID()).
		SetBroker(leader0.Addr(), leader0.BrokerID()).
		SetBroker(leader1.Addr(), leader1.BrokerID()).
		SetBroker(seedBroker.Addr(), seedBroker.BrokerID())

	leader0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest":    NewMockWrapper(fetchResponse),
		"MetadataRequest": metadataResponse,
	})
	leader1.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest":    NewMockFetchResponse(t, 1),
		"MetadataRequest": metadataResponse,
	})

	time.Sleep(50 * time.Millisecond)
	t.Log(`    STAGE 3:
	  * my_topic/0 -> leader1 will serve 3 messages
	  * my_topic/1 -> leader1 will serve 8 messages`)

	// leader1 provides 3 message on partition 0, and 8 messages on partition 1
	mockFetchResponse2 := NewMockFetchResponse(t, 11)
	for i := 4; i < 7; i++ {
		mockFetchResponse2.SetMessage("my_topic", 0, int64(i), testMsg)
	}
	for i := range 8 {
		mockFetchResponse2.SetMessage("my_topic", 1, int64(i), testMsg)
	}
	leader1.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest":    mockFetchResponse2,
		"MetadataRequest": metadataResponse,
	})

	for i := range 8 {
		checkMessage(1, i)
	}
	for i := 4; i < 7; i++ {
		checkMessage(0, i)
	}

	time.Sleep(50 * time.Millisecond)
	t.Log(`    STAGE 4:
	  * my_topic/0 -> leader1 will serve 3 messages
	  * my_topic/1 -> leader1 will return NotLeaderForPartition
	                  seedBroker will give leader0 as serving my_topic/1 now`)

	metadataResponse2 := NewMockMetadataResponse(t).
		SetLeader("my_topic", 0, leader1.BrokerID()).
		SetLeader("my_topic", 1, leader0.BrokerID()).
		SetBroker(leader0.Addr(), leader0.BrokerID()).
		SetBroker(leader1.Addr(), leader1.BrokerID()).
		SetBroker(seedBroker.Addr(), seedBroker.BrokerID())
	leader0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest": NewMockFetchResponse(t, 1),
	})
	leader1.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest": NewMockFetchResponse(t, 1),
	})

	// leader1 provides three more messages on partition0, says no longer leader of partition1
	mockFetchResponse3 := NewMockFetchResponse(t, 3).
		SetMessage("my_topic", 0, int64(7), testMsg).
		SetMessage("my_topic", 0, int64(8), testMsg).
		SetMessage("my_topic", 0, int64(9), testMsg)
	fetchResponse4 := new(FetchResponse)
	fetchResponse4.AddError("my_topic", 0, ErrNoError)
	fetchResponse4.AddError("my_topic", 1, ErrNotLeaderForPartition)
	leader1.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest":    NewMockSequence(mockFetchResponse3, fetchResponse4),
		"MetadataRequest": metadataResponse2,
	})
	leader0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest":    NewMockFetchResponse(t, 1),
		"MetadataRequest": metadataResponse2,
	})

	t.Log(`    STAGE 5:
	  * my_topic/0 -> leader1 will serve 0 messages
	  * my_topic/1 -> leader0 will serve 2 messages`)

	// leader0 provides two messages on partition 1
	mockFetchResponse4 := NewMockFetchResponse(t, 2)
	for i := 8; i < 10; i++ {
		mockFetchResponse4.SetMessage("my_topic", 1, int64(i), testMsg)
	}
	leader0.SetHandlerByMap(map[string]MockResponse{
		"FetchRequest":    mockFetchResponse4,
		"MetadataRequest": metadataResponse2,
	})

	for i := 7; i < 10; i++ {
		checkMessage(0, i)
	}

	for i := 8; i < 10; i++ {
		checkMessage(1, i)
	}

	for _, pc := range consumers {
		safeClose(t, pc)
	}
	safeClose(t, master)
	leader1.Close()
	leader0.Close()
	seedBroker.Close()
}

// When two partitions have the same broker as the leader, if one partition
// consumer channel buffer is full then that does not affect the ability to
// read messages by the other consumer.
func TestConsumerInterleavedClose(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()).
			SetLeader("my_topic", 1, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 1000).
			SetOffset("my_topic", 0, OffsetNewest, 1100).
			SetOffset("my_topic", 1, OffsetOldest, 2000).
			SetOffset("my_topic", 1, OffsetNewest, 2100),
		"FetchRequest": NewMockFetchResponse(t, 1).
			SetMessage("my_topic", 0, 1000, testMsg).
			SetMessage("my_topic", 0, 1001, testMsg).
			SetMessage("my_topic", 0, 1002, testMsg).
			SetMessage("my_topic", 1, 2000, testMsg),
	})

	config := NewTestConfig()
	config.ChannelBufferSize = 0
	master, err := NewConsumer([]string{broker0.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	c0, err := master.ConsumePartition("my_topic", 0, 1000)
	if err != nil {
		t.Fatal(err)
	}

	c1, err := master.ConsumePartition("my_topic", 1, 2000)
	if err != nil {
		t.Fatal(err)
	}

	// When/Then: we can read from partition 0 even if nobody reads from partition 1
	assertMessageOffset(t, <-c0.Messages(), 1000)
	assertMessageOffset(t, <-c0.Messages(), 1001)
	assertMessageOffset(t, <-c0.Messages(), 1002)

	safeClose(t, c1)
	safeClose(t, c0)
	safeClose(t, master)
	broker0.Close()
}

func TestConsumerBounceWithReferenceOpen(t *testing.T) {
	broker0 := NewMockBroker(t, 0)
	broker0Addr := broker0.Addr()
	broker1 := NewMockBroker(t, 1)

	mockMetadataResponse := NewMockMetadataResponse(t).
		SetBroker(broker0.Addr(), broker0.BrokerID()).
		SetBroker(broker1.Addr(), broker1.BrokerID()).
		SetLeader("my_topic", 0, broker0.BrokerID()).
		SetLeader("my_topic", 1, broker1.BrokerID())

	mockOffsetResponse := NewMockOffsetResponse(t).
		SetOffset("my_topic", 0, OffsetOldest, 1000).
		SetOffset("my_topic", 0, OffsetNewest, 1100).
		SetOffset("my_topic", 1, OffsetOldest, 2000).
		SetOffset("my_topic", 1, OffsetNewest, 2100)

	mockFetchResponse := NewMockFetchResponse(t, 1)
	for i := range 10 {
		mockFetchResponse.SetMessage("my_topic", 0, int64(1000+i), testMsg)
		mockFetchResponse.SetMessage("my_topic", 1, int64(2000+i), testMsg)
	}

	broker0.SetHandlerByMap(map[string]MockResponse{
		"OffsetRequest": mockOffsetResponse,
		"FetchRequest":  mockFetchResponse,
	})
	broker1.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse,
		"OffsetRequest":   mockOffsetResponse,
		"FetchRequest":    mockFetchResponse,
	})

	config := NewTestConfig()
	config.Consumer.Return.Errors = true
	config.Consumer.Retry.Backoff = 100 * time.Millisecond
	config.ChannelBufferSize = 1
	master, err := NewConsumer([]string{broker1.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	c0, err := master.ConsumePartition("my_topic", 0, 1000)
	if err != nil {
		t.Fatal(err)
	}

	c1, err := master.ConsumePartition("my_topic", 1, 2000)
	if err != nil {
		t.Fatal(err)
	}

	// read messages from both partition to make sure that both brokers operate
	// normally.
	assertMessageOffset(t, <-c0.Messages(), 1000)
	assertMessageOffset(t, <-c1.Messages(), 2000)

	// Simulate broker shutdown. Note that metadata response does not change,
	// that is the leadership does not move to another broker. So partition
	// consumer will keep retrying to restore the connection with the broker.
	broker0.Close()

	// Make sure that while the partition/0 leader is down, consumer/partition/1
	// is capable of pulling messages from broker1.
	for i := 1; i < 7; i++ {
		offset := (<-c1.Messages()).Offset
		if offset != int64(2000+i) {
			t.Errorf("Expected offset %d from consumer/partition/1", int64(2000+i))
		}
	}

	// Bring broker0 back to service.
	broker0 = NewMockBrokerAddr(t, 0, broker0Addr)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": mockMetadataResponse,
		"FetchRequest":    mockFetchResponse,
	})

	// Read the rest of messages from both partitions.
	for i := 7; i < 10; i++ {
		assertMessageOffset(t, <-c1.Messages(), int64(2000+i))
	}
	for i := 1; i < 10; i++ {
		assertMessageOffset(t, <-c0.Messages(), int64(1000+i))
	}

	select {
	case <-c0.Errors():
	default:
		t.Errorf("Partition consumer should have detected broker restart")
	}

	safeClose(t, c1)
	safeClose(t, c0)
	safeClose(t, master)
	broker0.Close()
	broker1.Close()
}

func TestConsumerOffsetOutOfRange(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 2)
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 2345),
	})

	master, err := NewConsumer([]string{broker0.Addr()}, NewTestConfig())
	if err != nil {
		t.Fatal(err)
	}

	// When/Then
	if _, err := master.ConsumePartition("my_topic", 0, 0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal("Should return ErrOffsetOutOfRange, got:", err)
	}
	if _, err := master.ConsumePartition("my_topic", 0, 3456); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal("Should return ErrOffsetOutOfRange, got:", err)
	}
	if _, err := master.ConsumePartition("my_topic", 0, -3); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal("Should return ErrOffsetOutOfRange, got:", err)
	}

	safeClose(t, master)
	broker0.Close()
}

func TestConsumerExpiryTicker(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)
	fetchResponse1 := &FetchResponse{}
	for i := 1; i <= 8; i++ {
		fetchResponse1.AddMessage("my_topic", 0, nil, testMsg, int64(i))
	}
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetNewest, 1234).
			SetOffset("my_topic", 0, OffsetOldest, 1),
		"FetchRequest": NewMockSequence(fetchResponse1),
	})

	config := NewTestConfig()
	config.ChannelBufferSize = 0
	config.Consumer.MaxProcessingTime = 10 * time.Millisecond
	master, err := NewConsumer([]string{broker0.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	// When
	consumer, err := master.ConsumePartition("my_topic", 0, 1)
	if err != nil {
		t.Fatal(err)
	}

	// Then: messages with offsets 1 through 8 are read
	for i := 1; i <= 8; i++ {
		assertMessageOffset(t, <-consumer.Messages(), int64(i))
		time.Sleep(2 * time.Millisecond)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

func TestPartitionConsumerBrokerRace(t *testing.T) {
	oldMaxProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(oldMaxProcs)

	const iterations = 2048

	config := NewTestConfig()
	config.ChannelBufferSize = 0
	config.Consumer.MaxProcessingTime = time.Hour

	broker := &brokerConsumer{
		input: make(chan *brokerSubscription, 1),
		stop:  make(chan none),
	}

	child := &partitionConsumer{
		conf:           config,
		broker:         broker,
		messages:       make(chan *ConsumerMessage, 1),
		errors:         make(chan *ConsumerError, 1),
		feeder:         make(chan *partitionConsumerResponse, 1),
		trigger:        make(chan none, 1),
		dying:          make(chan none),
		dispatcherStop: make(chan none),
		topic:          "my_topic",
		partition:      0,
		fetchSize:      config.Consumer.Fetch.Default,
	}
	child.brokerSubscription = newBrokerSubscription(child)

	response := &FetchResponse{}
	response.AddMessage("my_topic", 0, nil, testMsg, 0)

	done := make(chan none)
	feederDone := make(chan none)
	messagesDone := make(chan none)

	go func() {
		defer close(feederDone)
		child.responseFeeder()
	}()

	go func() {
		defer close(messagesDone)
		for range child.messages {
		}
	}()

	go func() {
		for {
			select {
			case <-done:
				return
			default:
				child.broker = broker
				runtime.Gosched()
			}
		}
	}()

	for range iterations {
		broker.acks.Add(1)
		child.feeder <- &partitionConsumerResponse{
			broker:       broker,
			subscription: child.brokerSubscription,
			response:     response,
		}
	}

	close(done)
	close(child.feeder)

	<-feederDone
	<-messagesDone
}

// TestPartitionConsumerDispatcherOrphanedClose verifies the dispatcher exits
// after AsyncClose when the brokerConsumer has detached this child from its
// subscriptions and there is a pending redispatch on the trigger channel.
func TestPartitionConsumerDispatcherOrphanedClose(t *testing.T) {
	newOrphan := func() *partitionConsumer {
		config := NewTestConfig()
		config.Consumer.Retry.Backoff = time.Hour
		config.Consumer.MaxWaitTime = 50 * time.Millisecond

		c := &consumer{
			conf:            config,
			children:        make(map[string]map[int32]*partitionConsumer),
			brokerConsumers: make(map[*Broker]*brokerConsumer),
		}
		bc := &brokerConsumer{consumer: c, input: make(chan *brokerSubscription), refs: 1, stop: make(chan none)}
		child := &partitionConsumer{
			consumer:       c,
			conf:           config,
			broker:         bc,
			feeder:         make(chan *partitionConsumerResponse, 1),
			trigger:        make(chan none, 1),
			dying:          make(chan none),
			dispatcherStop: make(chan none),
		}
		child.brokerSubscription = newBrokerSubscription(child)
		return child
	}

	runDispatcher := func(t *testing.T, child *partitionConsumer) {
		t.Helper()
		done := make(chan none)
		go func() {
			defer close(done)
			child.dispatcher()
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "dispatcher hung after AsyncClose on orphaned child")
		}
	}

	t.Run("subscription released before dying", func(t *testing.T) {
		child := newOrphan()
		child.brokerSubscription.release()
		child.triggerRedispatch()
		close(child.dying)
		runDispatcher(t, child)
	})

	t.Run("subscription released after dying", func(t *testing.T) {
		child := newOrphan()
		child.triggerRedispatch()
		close(child.dying)
		child.brokerSubscription.release()
		runDispatcher(t, child)
	})

	t.Run("stopDispatcher unblocks waitForBrokerHandover", func(t *testing.T) {
		child := newOrphan()
		child.triggerRedispatch()
		close(child.dying)
		child.stopDispatcher()
		runDispatcher(t, child)
	})
}

func TestPartitionConsumerRetryMax(t *testing.T) {
	config := NewTestConfig()
	config.Consumer.Return.Errors = true
	config.Consumer.Retry.Max = 3

	child := &partitionConsumer{
		consumer:       &consumer{},
		conf:           config,
		topic:          "my_topic",
		partition:      7,
		errors:         make(chan *ConsumerError, 1),
		feeder:         make(chan *partitionConsumerResponse, 1),
		trigger:        make(chan none, 1),
		dying:          make(chan none),
		dispatcherStop: make(chan none),
	}
	child.retries.Store(int32(config.Consumer.Retry.Max))

	done := make(chan none)
	go func() {
		defer close(done)
		child.dispatcher()
	}()

	child.trigger <- none{}

	select {
	case err := <-child.errors:
		require.ErrorIs(t, err.Err, ErrConsumerRetriesExhausted)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "expected ErrConsumerRetriesExhausted on errors channel")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "dispatcher did not exit after Retry.Max")
	}
}

func TestPartitionConsumerComputeBackoff(t *testing.T) {
	newChild := func() *partitionConsumer {
		return &partitionConsumer{
			conf:      NewTestConfig(),
			topic:     "my_topic",
			partition: 7,
		}
	}

	t.Run("returns configured backoff", func(t *testing.T) {
		child := newChild()
		child.conf.Consumer.Retry.Backoff = 7 * time.Millisecond
		require.Equal(t, 7*time.Millisecond, child.computeBackoff())
	})

	t.Run("BackoffFunc receives consecutive retry counts", func(t *testing.T) {
		child := newChild()
		var seen []int
		child.conf.Consumer.Retry.BackoffFunc = func(retries int) time.Duration {
			seen = append(seen, retries)
			return 0
		}
		for range 3 {
			child.computeBackoff()
		}
		require.Equal(t, []int{1, 2, 3}, seen)
	})

	t.Run("emits stuck warning at threshold and each multiple", func(t *testing.T) {
		child := newChild()
		var buf bytes.Buffer
		redirectLogger(t, &buf)

		expectStuckWarning := func(want string) {
			t.Helper()
			buf.Reset()
			for i := 1; i < stuckRetryThreshold; i++ {
				child.computeBackoff()
			}
			require.NotContains(t, buf.String(), "still retrying")
			child.computeBackoff()
			require.Contains(t, buf.String(), want)
		}

		expectStuckWarning("consumer/my_topic/7 still retrying after 10")
		expectStuckWarning("consumer/my_topic/7 still retrying after 20")
	})
}

func TestConsumerTimestamps(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	type testMessage struct {
		key       Encoder
		offset    int64
		timestamp time.Time
	}
	for _, d := range []struct {
		kversion          KafkaVersion
		logAppendTime     bool
		messages          []testMessage
		expectedTimestamp []time.Time
	}{
		{MinVersion, false, []testMessage{
			{testMsg, 1, now},
			{testMsg, 2, now},
		}, []time.Time{{}, {}}},
		{V0_9_0_0, false, []testMessage{
			{testMsg, 1, now},
			{testMsg, 2, now},
		}, []time.Time{{}, {}}},
		{V0_10_0_0, false, []testMessage{
			{testMsg, 1, now},
			{testMsg, 2, now},
		}, []time.Time{{}, {}}},
		{V0_10_2_1, false, []testMessage{
			{testMsg, 1, now.Add(time.Second)},
			{testMsg, 2, now.Add(2 * time.Second)},
		}, []time.Time{now.Add(time.Second), now.Add(2 * time.Second)}},
		{V0_10_2_1, true, []testMessage{
			{testMsg, 1, now.Add(time.Second)},
			{testMsg, 2, now.Add(2 * time.Second)},
		}, []time.Time{now, now}},
		{V0_11_0_0, false, []testMessage{
			{testMsg, 1, now.Add(time.Second)},
			{testMsg, 2, now.Add(2 * time.Second)},
		}, []time.Time{now.Add(time.Second), now.Add(2 * time.Second)}},
		{V0_11_0_0, true, []testMessage{
			{testMsg, 1, now.Add(time.Second)},
			{testMsg, 2, now.Add(2 * time.Second)},
		}, []time.Time{now, now}},
	} {
		var fr *FetchResponse
		cfg := NewTestConfig()
		cfg.Version = d.kversion
		switch {
		case d.kversion.IsAtLeast(V0_11_0_0):
			fr = &FetchResponse{Version: 5, LogAppendTime: d.logAppendTime, Timestamp: now}
			for _, m := range d.messages {
				fr.AddRecordWithTimestamp("my_topic", 0, m.key, testMsg, m.offset, m.timestamp)
			}
			fr.SetLastOffsetDelta("my_topic", 0, 2)
			fr.SetLastStableOffset("my_topic", 0, 2)
		case d.kversion.IsAtLeast(V0_10_1_0):
			fr = &FetchResponse{Version: 3, LogAppendTime: d.logAppendTime, Timestamp: now}
			for _, m := range d.messages {
				fr.AddMessageWithTimestamp("my_topic", 0, m.key, testMsg, m.offset, m.timestamp, 1)
			}
		default:
			var version int16
			switch {
			case d.kversion.IsAtLeast(V0_10_0_0):
				version = 2
			case d.kversion.IsAtLeast(V0_9_0_0):
				version = 1
			}
			fr = &FetchResponse{Version: version}
			for _, m := range d.messages {
				fr.AddMessageWithTimestamp("my_topic", 0, m.key, testMsg, m.offset, m.timestamp, 0)
			}
		}

		broker0 := NewMockBroker(t, 0)
		broker0.SetHandlerByMap(map[string]MockResponse{
			"MetadataRequest": NewMockMetadataResponse(t).
				SetBroker(broker0.Addr(), broker0.BrokerID()).
				SetLeader("my_topic", 0, broker0.BrokerID()),
			"OffsetRequest": NewMockOffsetResponse(t).
				SetOffset("my_topic", 0, OffsetNewest, 1234).
				SetOffset("my_topic", 0, OffsetOldest, 0),
			"FetchRequest": NewMockSequence(fr),
		})

		master, err := NewConsumer([]string{broker0.Addr()}, cfg)
		if err != nil {
			t.Fatal(err)
		}

		consumer, err := master.ConsumePartition("my_topic", 0, 1)
		if err != nil {
			t.Fatal(err)
		}

		for i, ts := range d.expectedTimestamp {
			select {
			case msg := <-consumer.Messages():
				assertMessageOffset(t, msg, int64(i)+1)
				if !msg.Timestamp.Equal(ts) {
					t.Errorf("Wrong timestamp (kversion:%v, logAppendTime:%v): got: %v, want: %v",
						d.kversion, d.logAppendTime, msg.Timestamp, ts)
				}
			case err := <-consumer.Errors():
				t.Fatal(err)
			}
		}

		safeClose(t, consumer)
		safeClose(t, master)
		broker0.Close()
	}
}

// When set to ReadCommitted, no uncommitted message should be available in messages channel
func TestExcludeUncommitted(t *testing.T) {
	// Given
	broker0 := NewMockBroker(t, 0)

	fetchResponse := &FetchResponse{
		Version: 5,
		Blocks: map[string]map[int32]*FetchResponseBlock{"my_topic": {0: {
			AbortedTransactions: []*AbortedTransaction{{ProducerID: 7, FirstOffset: 1235}},
		}}},
	}
	fetchResponse.AddRecordBatch("my_topic", 0, nil, testMsg, 1234, 7, true)   // committed msg
	fetchResponse.AddRecordBatch("my_topic", 0, nil, testMsg, 1235, 7, true)   // uncommitted msg
	fetchResponse.AddRecordBatch("my_topic", 0, nil, testMsg, 1236, 7, true)   // uncommitted msg
	fetchResponse.AddControlRecord("my_topic", 0, 1237, 7, ControlRecordAbort) // abort control record
	fetchResponse.AddRecordBatch("my_topic", 0, nil, testMsg, 1238, 7, true)   // committed msg

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, 1237),
		"FetchRequest": NewMockWrapper(fetchResponse),
	})

	cfg := NewTestConfig()
	cfg.Consumer.Return.Errors = true
	cfg.Version = V0_11_0_0
	cfg.Consumer.IsolationLevel = ReadCommitted

	// When
	master, err := NewConsumer([]string{broker0.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := master.ConsumePartition("my_topic", 0, 1234)
	if err != nil {
		t.Fatal(err)
	}

	// Then: only the 2 committed messages are returned
	select {
	case message := <-consumer.Messages():
		assertMessageOffset(t, message, int64(1234))
	case err := <-consumer.Errors():
		t.Error(err)
	}
	select {
	case message := <-consumer.Messages():
		assertMessageOffset(t, message, int64(1238))
	case err := <-consumer.Errors():
		t.Error(err)
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

func assertMessageKey(t *testing.T, msg *ConsumerMessage, expectedKey Encoder) {
	t.Helper()

	wantKey, _ := expectedKey.Encode()
	if !bytes.Equal(msg.Key, wantKey) {
		t.Fatalf("Incorrect key for message. expected=%s, actual=%s", expectedKey, msg.Key)
	}
}

func assertMessageValue(t *testing.T, msg *ConsumerMessage, expectedValue Encoder) {
	t.Helper()

	wantValue, _ := expectedValue.Encode()
	if !bytes.Equal(msg.Value, wantValue) {
		t.Fatalf("Incorrect value for message. expected=%s, actual=%s", expectedValue, msg.Key)
	}
}

func assertMessageOffset(t *testing.T, msg *ConsumerMessage, expectedOffset int64) {
	t.Helper()
	if msg.Offset != expectedOffset {
		t.Fatalf("Incorrect message offset: expected=%d, actual=%d", expectedOffset, msg.Offset)
	}
}

// This example shows how to use the consumer to read messages
// from a single partition.
func ExampleConsumer() {
	consumer, err := NewConsumer([]string{"localhost:9092"}, NewTestConfig())
	if err != nil {
		panic(err)
	}

	defer func() {
		if err := consumer.Close(); err != nil {
			log.Fatalln(err)
		}
	}()

	partitionConsumer, err := consumer.ConsumePartition("my_topic", 0, OffsetNewest)
	if err != nil {
		panic(err)
	}

	defer func() {
		if err := partitionConsumer.Close(); err != nil {
			log.Fatalln(err)
		}
	}()

	// Trap SIGINT to trigger a shutdown.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt)

	consumed := 0
ConsumerLoop:
	for {
		select {
		case msg := <-partitionConsumer.Messages():
			log.Printf("Consumed message offset %d\n", msg.Offset)
			consumed++
		case <-signals:
			break ConsumerLoop
		}
	}

	log.Printf("Consumed: %d\n", consumed)
}

func Test_partitionConsumer_parseResponse(t *testing.T) {
	type args struct {
		response *FetchResponse
	}
	tests := []struct {
		name    string
		args    args
		want    []*ConsumerMessage
		wantErr bool
	}{
		{
			name: "empty but throttled FetchResponse is not considered an error",
			args: args{
				response: &FetchResponse{
					ThrottleTime: time.Millisecond,
				},
			},
		},
		{
			name: "empty FetchResponse is considered an incomplete response by default",
			args: args{
				response: &FetchResponse{},
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			child := &partitionConsumer{
				broker: &brokerConsumer{
					broker: &Broker{},
				},
				conf:           &Config{},
				dispatcherStop: make(chan none),
			}
			got, err := child.parseResponse(tt.args.response)
			if (err != nil) != tt.wantErr {
				t.Errorf("partitionConsumer.parseResponse() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("partitionConsumer.parseResponse() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_partitionConsumer_parseResponseEmptyBatch(t *testing.T) {
	lrbOffset := int64(6)
	block := &FetchResponseBlock{
		HighWaterMarkOffset: 10,
		LastStableOffset:    10,
		recordsNextOffset:   &lrbOffset,
		LogStartOffset:      0,
	}
	response := &FetchResponse{
		Blocks:  map[string]map[int32]*FetchResponseBlock{"my_topic": {0: block}},
		Version: 2,
	}
	child := &partitionConsumer{
		broker: &brokerConsumer{
			broker: &Broker{},
		},
		conf:           NewTestConfig(),
		topic:          "my_topic",
		partition:      0,
		dispatcherStop: make(chan none),
	}
	got, err := child.parseResponse(response)
	if err != nil {
		t.Errorf("partitionConsumer.parseResponse() error = %v", err)
		return
	}
	if got != nil {
		t.Errorf("partitionConsumer.parseResponse() should be nil, got %v", got)
	}
	if child.offset != 6 {
		t.Errorf("child.offset should be recordsNextOffset: %d, got %d", lrbOffset, child.offset)
	}
}

// Compaction can remove records from a batch while the batch keeps its original
// last offset, so the next fetch offset has to come from the batch itself.
func Test_partitionConsumer_parseResponseCompactedBatch(t *testing.T) {
	// batch returns a batch covering first..last holding only the records at offsets
	batch := func(first, last int64, offsets ...int64) *Records {
		b := &RecordBatch{Version: 2, FirstOffset: first, LastOffsetDelta: int32(last - first)}
		for _, offset := range offsets {
			b.Records = append(b.Records, &Record{OffsetDelta: offset - first})
		}
		records := newDefaultRecords(b)
		return &records
	}

	tests := []struct {
		name        string
		offset      int64
		batches     []*Records
		wantOffsets []int64
		wantNext    int64
	}{
		{
			name:     "wanted offset is in the removed tail",
			offset:   1,
			batches:  []*Records{batch(0, 100, 0)},
			wantNext: 101,
		},
		{
			name:        "removed tail after returned records",
			offset:      0,
			batches:     []*Records{batch(0, 100, 0, 1)},
			wantOffsets: []int64{0, 1},
			wantNext:    101,
		},
		{
			name:     "batch before the wanted offset",
			offset:   10,
			batches:  []*Records{batch(0, 4, 0, 4)},
			wantNext: 10,
		},
		{
			name:        "batch before the wanted offset does not skip the next one",
			offset:      10,
			batches:     []*Records{batch(0, 4, 0, 4), batch(10, 11, 10, 11)},
			wantOffsets: []int64{10, 11},
			wantNext:    12,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			child := &partitionConsumer{
				conf:      NewTestConfig(),
				topic:     "my_topic",
				partition: 0,
				offset:    tt.offset,
			}
			messages, err := child.parseResponse(&FetchResponse{
				Version: 5,
				Blocks: map[string]map[int32]*FetchResponseBlock{"my_topic": {0: {
					HighWaterMarkOffset:  200,
					PreferredReadReplica: invalidPreferredReplicaID,
					RecordsSet:           tt.batches,
				}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			var offsets []int64
			for _, msg := range messages {
				offsets = append(offsets, msg.Offset)
			}
			if !reflect.DeepEqual(offsets, tt.wantOffsets) {
				t.Errorf("message offsets = %v, want %v", offsets, tt.wantOffsets)
			}
			if child.offset != tt.wantNext {
				t.Errorf("next fetch offset = %d, want %d", child.offset, tt.wantNext)
			}
		})
	}
}

func testConsumerInterceptor(
	t *testing.T,
	interceptors []ConsumerInterceptor,
	expectationFn func(*testing.T, int, *ConsumerMessage),
) {
	// Given
	broker0 := NewMockBroker(t, 0)

	mockFetchResponse := NewMockFetchResponse(t, 1)
	for i := range 10 {
		mockFetchResponse.SetMessage("my_topic", 0, int64(i), testMsg)
	}

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, 0),
		"FetchRequest": mockFetchResponse,
	})
	config := NewTestConfig()
	config.Consumer.Interceptors = interceptors
	// When
	master, err := NewConsumer([]string{broker0.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := master.ConsumePartition("my_topic", 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 10 {
		select {
		case msg := <-consumer.Messages():
			expectationFn(t, i, msg)
		case err := <-consumer.Errors():
			t.Error(err)
		}
	}

	safeClose(t, consumer)
	safeClose(t, master)
	broker0.Close()
}

func TestConsumerInterceptors(t *testing.T) {
	tests := []struct {
		name          string
		interceptors  []ConsumerInterceptor
		expectationFn func(*testing.T, int, *ConsumerMessage)
	}{
		{
			name:         "intercept messages",
			interceptors: []ConsumerInterceptor{&appendInterceptor{i: 0}},
			expectationFn: func(t *testing.T, i int, msg *ConsumerMessage) {
				ev, _ := testMsg.Encode()
				expected := string(ev) + strconv.Itoa(i)
				v := string(msg.Value)
				if v != expected {
					t.Errorf("Interceptor should have incremented the value, got %s, expected %s", v, expected)
				}
			},
		},
		{
			name:         "interceptor chain",
			interceptors: []ConsumerInterceptor{&appendInterceptor{i: 0}, &appendInterceptor{i: 1000}},
			expectationFn: func(t *testing.T, i int, msg *ConsumerMessage) {
				ev, _ := testMsg.Encode()
				expected := string(ev) + strconv.Itoa(i) + strconv.Itoa(i+1000)
				v := string(msg.Value)
				if v != expected {
					t.Errorf("Interceptor should have incremented the value, got %s, expected %s", v, expected)
				}
			},
		},
		{
			name:         "interceptor chain with one interceptor failing",
			interceptors: []ConsumerInterceptor{&appendInterceptor{i: -1}, &appendInterceptor{i: 1000}},
			expectationFn: func(t *testing.T, i int, msg *ConsumerMessage) {
				ev, _ := testMsg.Encode()
				expected := string(ev) + strconv.Itoa(i+1000)
				v := string(msg.Value)
				if v != expected {
					t.Errorf("Interceptor should have not changed the value, got %s, expected %s", v, expected)
				}
			},
		},
		{
			name:         "interceptor chain with all interceptors failing",
			interceptors: []ConsumerInterceptor{&appendInterceptor{i: -1}, &appendInterceptor{i: -1}},
			expectationFn: func(t *testing.T, i int, msg *ConsumerMessage) {
				ev, _ := testMsg.Encode()
				expected := string(ev)
				v := string(msg.Value)
				if v != expected {
					t.Errorf("Interceptor should have incremented the value, got %s, expected %s", v, expected)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testConsumerInterceptor(t, tt.interceptors, tt.expectationFn)
		})
	}
}

func TestConsumerError(t *testing.T) {
	t.Parallel()
	err := ConsumerError{Err: ErrOutOfBrokers}
	if !errors.Is(err, ErrOutOfBrokers) {
		t.Error("unexpected errors.Is")
	}
}

func TestConsumerQueueSubscriptionAfterUnref(t *testing.T) {
	metrics.UseNilMetrics = true
	defer func() { metrics.UseNilMetrics = false }()

	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	config := NewTestConfig()

	broker0 := NewMockBroker(t, 0)
	defer broker0.Close()
	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()),
	})

	client, err := NewClient([]string{broker0.Addr()}, config)
	require.NoError(t, err)
	defer client.Close()

	c := &consumer{
		client:          client,
		conf:            config,
		children:        make(map[string]map[int32]*partitionConsumer),
		brokerConsumers: make(map[*Broker]*brokerConsumer),
		metricRegistry:  newCleanupRegistry(config.MetricRegistry),
	}

	realBroker := client.Brokers()[0]

	child := &partitionConsumer{
		consumer:       c,
		conf:           config,
		topic:          "my_topic",
		partition:      0,
		trigger:        make(chan none, 1),
		dying:          make(chan none),
		dispatcherStop: make(chan none),
	}

	// a responseFeeder requeueing a timed-out subscription holds no ref on the
	// brokerConsumer, so the requeue can arrive after the last unref
	bc := c.refBrokerConsumer(realBroker)
	c.unrefBrokerConsumer(bc)

	require.NotPanics(t, func() {
		require.False(t, bc.queueSubscription(newBrokerSubscription(child)))
	})
}

// TestConsumerAbortNoGoroutineLeak verifies that brokerConsumer.abort() does
// not leak the subscriptionManager goroutine when children are already
// shutting down or already queued for redispatch.
func TestConsumerAbortNoGoroutineLeak(t *testing.T) {
	metrics.UseNilMetrics = true
	defer func() { metrics.UseNilMetrics = false }()

	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	config := NewTestConfig()
	config.Consumer.Return.Errors = true

	broker0 := NewMockBroker(t, 0)
	defer broker0.Close()

	broker0.SetHandlerByMap(map[string]MockResponse{
		"MetadataRequest": NewMockMetadataResponse(t).
			SetBroker(broker0.Addr(), broker0.BrokerID()).
			SetLeader("my_topic", 0, broker0.BrokerID()),
		"OffsetRequest": NewMockOffsetResponse(t).
			SetOffset("my_topic", 0, OffsetOldest, 0).
			SetOffset("my_topic", 0, OffsetNewest, 1000),
	})

	client, err := NewClient([]string{broker0.Addr()}, config)
	require.NoError(t, err)
	defer client.Close()

	realBroker := client.Brokers()[0]

	newChild := func(errorsBuffer int) *partitionConsumer {
		return &partitionConsumer{
			conf:           config,
			topic:          "my_topic",
			partition:      0,
			trigger:        make(chan none, 1),
			dying:          make(chan none),
			dispatcherStop: make(chan none),
			messages:       make(chan *ConsumerMessage, config.ChannelBufferSize),
			errors:         make(chan *ConsumerError, errorsBuffer),
			feeder:         make(chan *partitionConsumerResponse, 1),
		}
	}

	newBrokerConsumer := func(child *partitionConsumer) *brokerConsumer {
		c := &consumer{
			client:          client,
			conf:            config,
			children:        make(map[string]map[int32]*partitionConsumer),
			brokerConsumers: make(map[*Broker]*brokerConsumer),
			metricRegistry:  newCleanupRegistry(config.MetricRegistry),
		}
		child.consumer = c
		subscription := newBrokerSubscription(child)

		bc := &brokerConsumer{
			consumer:         c,
			broker:           realBroker,
			input:            make(chan *brokerSubscription),
			newSubscriptions: make(chan []*brokerSubscription),
			subscriptions:    map[*partitionConsumer]*brokerSubscription{child: subscription},
			refs:             1,
			stop:             make(chan none),
		}
		child.broker = bc
		child.brokerSubscription = subscription
		c.brokerConsumers[realBroker] = bc
		return bc
	}

	startAbort := func(t *testing.T, bc *brokerConsumer) chan struct{} {
		t.Helper()

		go withRecover(bc.subscriptionManager)

		done := make(chan struct{})
		go func() {
			withRecover(func() {
				bc.abort(errors.New("broker disconnected"))
			})
			close(done)
		}()
		return done
	}

	runAbort := func(t *testing.T, bc *brokerConsumer) {
		t.Helper()

		done := startAbort(t, bc)

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "abort() did not return; subscriptionManager likely leaked")
		}
	}

	t.Run("returns when child is already shutting down", func(t *testing.T) {
		child := newChild(config.ChannelBufferSize)
		close(child.dying)
		close(child.messages)
		close(child.errors)

		runAbort(t, newBrokerConsumer(child))
	})

	t.Run("stops dispatcher for dying child", func(t *testing.T) {
		child := newChild(config.ChannelBufferSize)

		bc := newBrokerConsumer(child)

		// simulate AsyncClose during rebalance
		close(child.dying)

		go child.dispatcher()

		runAbort(t, bc)

		// the dispatcher should have exited, closing feeder.
		select {
		case _, ok := <-child.feeder:
			require.False(t, ok, "feeder channel should be closed after dispatcher exits")
		case <-time.After(5 * time.Second):
			require.FailNow(t, "dispatcher did not exit after abort() on dying child")
		}
	})

	t.Run("returns when redispatch is already pending", func(t *testing.T) {
		child := newChild(config.ChannelBufferSize)
		child.trigger <- none{}

		runAbort(t, newBrokerConsumer(child))

		select {
		case err := <-child.errors:
			require.EqualError(t, err.Err, "broker disconnected")
		case <-time.After(5 * time.Second):
			require.FailNow(t, "abort() did not publish the broker error")
		}
	})

	t.Run("preserves abort errors when the errors channel is full", func(t *testing.T) {
		child := newChild(1)
		child.errors <- &ConsumerError{
			Topic:     child.topic,
			Partition: child.partition,
			Err:       errors.New("existing error"),
		}

		bc := newBrokerConsumer(child)
		done := startAbort(t, bc)

		<-bc.stop

		select {
		case <-done:
			require.FailNow(t, "abort() returned before the broker error could be delivered")
		default:
		}

		err := <-child.errors
		require.EqualError(t, err.Err, "existing error")

		select {
		case err = <-child.errors:
			require.EqualError(t, err.Err, "broker disconnected")
		case <-time.After(5 * time.Second):
			require.FailNow(t, "abort() did not publish the broker error")
		}

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "abort() did not return after the broker error was consumed")
		}
	})

	t.Run("keeps errors open while Close races the broker error", func(t *testing.T) {
		// the errors buffer is full, so abort blocks sending the broker error
		child := newChild(1)
		child.errors <- &ConsumerError{
			Topic:     child.topic,
			Partition: child.partition,
			Err:       errors.New("existing error"),
		}
		bc := newBrokerConsumer(child)

		go withRecover(child.dispatcher)
		go withRecover(child.responseFeeder)
		go withRecover(bc.subscriptionManager)
		aborted := make(chan any, 1)
		go func() {
			defer func() { aborted <- recover() }()
			bc.abort(errors.New("broker disconnected"))
		}()

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.True(c, goroutineBlocked("notifyError", "chan send"))
		}, 5*time.Second, time.Millisecond, "abort did not block delivering the broker error")

		child.AsyncClose()

		// the dispatcher must wait for the handover while abort still owns the
		// subscription; otherwise errors is closed under the blocked send
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.True(c, len(aborted) > 0 || goroutineBlocked("waitForBrokerHandover", "select"))
		}, 5*time.Second, time.Millisecond)

		var errs []string
		for err := range child.errors {
			errs = append(errs, err.Err.Error())
		}
		assert.Equal(t, []string{"existing error", "broker disconnected"}, errs)
		require.Nil(t, assertDoneWithin(t, aborted, 5*time.Second), "abort panicked")
	})

	t.Run("rejects new subscriptions after abort starts", func(t *testing.T) {
		child := newChild(config.ChannelBufferSize)
		bc := newBrokerConsumer(child)
		done := startAbort(t, bc)

		<-bc.stop

		queued := make(chan bool, 1)
		go func() {
			queued <- bc.queueSubscription(newBrokerSubscription(newChild(config.ChannelBufferSize)))
		}()

		select {
		case ok := <-queued:
			require.False(t, ok)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "queueSubscription() blocked after abort")
		}

		select {
		case err := <-child.errors:
			require.EqualError(t, err.Err, "broker disconnected")
		case <-time.After(5 * time.Second):
			require.FailNow(t, "abort() did not publish the broker error")
		}

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "abort() did not return")
		}
	})

	t.Run("abandoning a replaced broker consumer keeps its replacement", func(t *testing.T) {
		old := newBrokerConsumer(newChild(config.ChannelBufferSize))
		c := old.consumer
		// the old worker's last child left and a new one took the broker
		replacement := &brokerConsumer{consumer: c, broker: realBroker, refs: 1}
		c.brokerConsumers[realBroker] = replacement

		c.abandonBrokerConsumer(old)

		assert.Same(t, replacement, c.brokerConsumers[realBroker])
	})
}

func TestConsumerPause(t *testing.T) {
	newConsumerWithChild := func() (*consumer, *partitionConsumer) {
		c := &consumer{
			children: make(map[string]map[int32]*partitionConsumer),
			paused:   make(map[string]map[int32]none),
		}
		return c, &partitionConsumer{topic: "my_topic", partition: 0}
	}

	t.Run("a paused partition stays paused when reassigned", func(t *testing.T) {
		c, child := newConsumerWithChild()
		require.NoError(t, c.addChild(child))
		c.Pause(map[string][]int32{"my_topic": {0}})
		assert.True(t, child.IsPaused())
		c.removeChild(child)

		reassigned := &partitionConsumer{topic: child.topic, partition: child.partition}
		require.NoError(t, c.addChild(reassigned))
		assert.True(t, reassigned.IsPaused())
	})

	t.Run("a partition paused by PauseAll comes back paused when reassigned", func(t *testing.T) {
		c, child := newConsumerWithChild()
		require.NoError(t, c.addChild(child))
		c.PauseAll()
		assert.True(t, child.IsPaused())
		c.removeChild(child)

		reassigned := &partitionConsumer{topic: child.topic, partition: child.partition}
		require.NoError(t, c.addChild(reassigned))
		assert.True(t, reassigned.IsPaused())
	})

	t.Run("resuming after PauseAll keeps the partition resumed when reassigned", func(t *testing.T) {
		c, child := newConsumerWithChild()
		require.NoError(t, c.addChild(child))
		c.PauseAll()
		c.Resume(map[string][]int32{child.topic: {child.partition}})
		assert.False(t, child.IsPaused())
		c.removeChild(child)

		reassigned := &partitionConsumer{topic: child.topic, partition: child.partition}
		require.NoError(t, c.addChild(reassigned))
		assert.False(t, reassigned.IsPaused())
	})

	t.Run("resuming one partition retains pauses for other partitions", func(t *testing.T) {
		c, child := newConsumerWithChild()
		otherChild := &partitionConsumer{topic: child.topic, partition: 1}
		require.NoError(t, c.addChild(child))
		require.NoError(t, c.addChild(otherChild))
		c.PauseAll()
		c.Resume(map[string][]int32{child.topic: {child.partition}})
		c.removeChild(child)
		c.removeChild(otherChild)

		reassigned := &partitionConsumer{topic: child.topic, partition: child.partition}
		otherReassigned := &partitionConsumer{topic: otherChild.topic, partition: otherChild.partition}
		require.NoError(t, c.addChild(reassigned))
		require.NoError(t, c.addChild(otherReassigned))
		assert.False(t, reassigned.IsPaused())
		assert.True(t, otherReassigned.IsPaused())
	})

	t.Run("an unpaused partition is not affected", func(t *testing.T) {
		c, child := newConsumerWithChild()
		c.Pause(map[string][]int32{"my_topic": {1}, "other_topic": {0}})
		require.NoError(t, c.addChild(child))
		assert.False(t, child.IsPaused())
	})

	t.Run("pausing an unassigned partition does not affect a later assignment", func(t *testing.T) {
		c, child := newConsumerWithChild()
		c.Pause(map[string][]int32{"my_topic": {0}})
		require.NoError(t, c.addChild(child))
		assert.False(t, child.IsPaused())
	})

	t.Run("ResumeAll clears retained pauses", func(t *testing.T) {
		c, child := newConsumerWithChild()
		require.NoError(t, c.addChild(child))
		c.PauseAll()
		c.removeChild(child)
		c.ResumeAll()

		reassigned := &partitionConsumer{topic: child.topic, partition: child.partition}
		require.NoError(t, c.addChild(reassigned))
		assert.False(t, reassigned.IsPaused())
	})
}

// goroutineBlocked reports whether a goroutine is parked in the given wait
// state (as runtime.Stack prints it, e.g. "chan send") inside function.
func goroutineBlocked(function, state string) bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		header, _, _ := strings.Cut(g, "\n")
		if strings.Contains(header, "["+state) && strings.Contains(g, "."+function+"(") {
			return true
		}
	}
	return false
}

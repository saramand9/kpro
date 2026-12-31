package tcp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saramand9/kpro/codec"
	"github.com/saramand9/kpro/core"
)

const tcpDataAccuracyMessageID uint32 = 0x7fff3001

var tcpDataAccuracyPayloadSizes = []int{
	1, 2, 7, 19, 20, 21, 31, 32, 63, 64, 127, 128,
	1023, 1024, 1025, 2048, 4095, 4096,
}

func TestTCPDataAccuracyConcurrentMixedPayloads(t *testing.T) {
	const (
		clientCount       = 16
		messagesPerClient = 72
		inflightBatch     = 8
	)
	var handled atomic.Uint64
	server, address, stop := startTCPTestServer(t, Config{
		Addr:            freeTCPTestAddr(t),
		Codec:           codec.KProV1(),
		MaxConnections:  clientCount,
		MaxFrameSize:    4096,
		SendQueueSize:   128,
		MaxPendingBytes: 2 << 20,
		ReadTimeout:     10 * time.Second,
		WriteTimeout:    10 * time.Second,
	}, func(ctx core.Context) error {
		message := ctx.Message()
		handled.Add(1)
		if len(message.Data) > 0 {
			delay := time.Duration((int(message.Data[0])+int(message.Seq))%4) * 100 * time.Microsecond
			time.Sleep(delay)
		}
		return ctx.Reply(message.ID, message.Data)
	})
	defer stop()

	start := make(chan struct{})
	errorsByClient := make(chan error, clientCount)
	var clients sync.WaitGroup
	clients.Add(clientCount)
	for clientIndex := range clientCount {
		clientID := clientIndex + 1
		go func() {
			defer clients.Done()
			<-start
			messages := make([]core.Message, messagesPerClient)
			for ordinal := range messagesPerClient {
				size := tcpDataAccuracyPayloadSizes[(clientID*7+ordinal)%len(tcpDataAccuracyPayloadSizes)]
				messages[ordinal] = newTCPDataAccuracyMessage(clientID, 1, ordinal+1, size)
			}
			if err := runTCPDataAccuracyClient(address, clientID, messages, inflightBatch, 20*time.Second); err != nil {
				errorsByClient <- err
			}
		}()
	}
	close(start)
	clients.Wait()
	close(errorsByClient)
	for clientErr := range errorsByClient {
		t.Error(clientErr)
	}

	wantHandled := uint64(clientCount * messagesPerClient)
	if got := handled.Load(); got != wantHandled {
		t.Fatalf("handler calls = %d, want %d", got, wantHandled)
	}
	waitForTCPActiveCount(t, server, 0)
}

func TestTCPDataAccuracyFragmentedAndCoalescedFrames(t *testing.T) {
	server, address, stop := startTCPTestServer(t, Config{
		Addr:            freeTCPTestAddr(t),
		Codec:           codec.KProV1(),
		MaxConnections:  1,
		MaxFrameSize:    4096,
		SendQueueSize:   16,
		MaxPendingBytes: 64 << 10,
		ReadTimeout:     5 * time.Second,
		WriteTimeout:    5 * time.Second,
	}, func(ctx core.Context) error {
		message := ctx.Message()
		return ctx.Reply(message.ID, message.Data)
	})
	defer stop()

	connection, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	messages := []core.Message{
		newTCPDataAccuracyMessage(21, 1, 1, 4096),
		newTCPDataAccuracyMessage(21, 1, 2, 1),
		newTCPDataAccuracyMessage(21, 1, 3, 31),
		newTCPDataAccuracyMessage(21, 1, 4, 1024),
		newTCPDataAccuracyMessage(21, 1, 5, 127),
		newTCPDataAccuracyMessage(21, 1, 6, 2),
	}
	firstFrame, err := codec.KProV1().Encode(messages[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := writeTCPDataAccuracyFragmented(connection, firstFrame); err != nil {
		t.Fatalf("fragmented write: %v", err)
	}
	if err := writeTCPDataAccuracyBatch(connection, messages[1:]); err != nil {
		t.Fatalf("coalesced write: %v", err)
	}
	for index, want := range messages {
		if err := readAndValidateTCPDataAccuracy(connection, want); err != nil {
			t.Fatalf("response %d: %v", index, err)
		}
	}
	if err := expectNoTCPDataAccuracyFrame(connection, 75*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	connection.Close()
	waitForTCPActiveCount(t, server, 0)
}

func TestTCPDataAccuracyThroughSlowFragmentingProxy(t *testing.T) {
	const healthyClientCount = 8
	server, address, stop := startTCPTestServer(t, Config{
		Addr:            freeTCPTestAddr(t),
		Codec:           codec.KProV1(),
		MaxConnections:  healthyClientCount + 1,
		MaxFrameSize:    4096,
		SendQueueSize:   64,
		MaxPendingBytes: 1 << 20,
		ReadTimeout:     15 * time.Second,
		WriteTimeout:    15 * time.Second,
	}, func(ctx core.Context) error {
		message := ctx.Message()
		return ctx.Reply(message.ID, message.Data)
	})
	defer stop()

	proxyAddress, stopProxy := startTCPDataAccuracyProxy(t, address, 47, 61, 150*time.Microsecond)
	defer stopProxy()

	start := make(chan struct{})
	errorsByClient := make(chan error, healthyClientCount+1)
	var clients sync.WaitGroup
	clients.Add(healthyClientCount + 1)
	go func() {
		defer clients.Done()
		<-start
		messages := make([]core.Message, 18)
		for ordinal := range messages {
			size := tcpDataAccuracyPayloadSizes[(ordinal*5)%len(tcpDataAccuracyPayloadSizes)]
			messages[ordinal] = newTCPDataAccuracyMessage(200, 1, ordinal+1, size)
		}
		if err := runTCPDataAccuracyClient(proxyAddress, 200, messages, 3, 25*time.Second); err != nil {
			errorsByClient <- fmt.Errorf("slow proxied client: %w", err)
		}
	}()
	for clientIndex := range healthyClientCount {
		clientID := 100 + clientIndex
		go func() {
			defer clients.Done()
			<-start
			messages := make([]core.Message, 36)
			for ordinal := range messages {
				size := tcpDataAccuracyPayloadSizes[(clientID+ordinal*3)%len(tcpDataAccuracyPayloadSizes)]
				messages[ordinal] = newTCPDataAccuracyMessage(clientID, 1, ordinal+1, size)
			}
			if err := runTCPDataAccuracyClient(address, clientID, messages, 6, 15*time.Second); err != nil {
				errorsByClient <- fmt.Errorf("healthy client %d: %w", clientID, err)
			}
		}()
	}
	close(start)
	clients.Wait()
	close(errorsByClient)
	for clientErr := range errorsByClient {
		t.Error(clientErr)
	}
	stopProxy()
	waitForTCPActiveCount(t, server, 0)
}

func TestTCPDataAccuracyReconnectGenerationIsolation(t *testing.T) {
	oldMessage := newTCPDataAccuracyMessage(31, 1, 1, 64)
	newMessage := newTCPDataAccuracyMessage(31, 2, 1, 64)
	oldStarted := make(chan struct{}, 1)
	oldFinished := make(chan struct{}, 1)
	releaseOld := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseOld) }) })

	server, address, stop := startTCPTestServer(t, Config{
		Addr:            freeTCPTestAddr(t),
		Codec:           codec.KProV1(),
		MaxConnections:  2,
		MaxFrameSize:    4096,
		SendQueueSize:   8,
		MaxPendingBytes: 64 << 10,
		ReadTimeout:     5 * time.Second,
		WriteTimeout:    5 * time.Second,
	}, func(ctx core.Context) error {
		message := ctx.Message()
		if bytes.Equal(message.Data, oldMessage.Data) {
			oldStarted <- struct{}{}
			<-releaseOld
			err := ctx.Reply(message.ID, message.Data)
			oldFinished <- struct{}{}
			return err
		}
		return ctx.Reply(message.ID, message.Data)
	})
	defer stop()

	oldConnection, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeTCPDataAccuracyBatch(oldConnection, []core.Message{oldMessage}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-oldStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("old connection handler did not start")
	}
	if err := oldConnection.Close(); err != nil {
		t.Fatal(err)
	}

	newConnection, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer newConnection.Close()
	if err := newConnection.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := writeTCPDataAccuracyBatch(newConnection, []core.Message{newMessage}); err != nil {
		t.Fatal(err)
	}
	if err := readAndValidateTCPDataAccuracy(newConnection, newMessage); err != nil {
		t.Fatalf("replacement connection response: %v", err)
	}
	releaseOnce.Do(func() { close(releaseOld) })
	select {
	case <-oldFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("old connection handler did not finish")
	}
	if err := expectNoTCPDataAccuracyFrame(newConnection, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := newConnection.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	newConnection.Close()
	waitForTCPActiveCount(t, server, 0)
}

func TestTCPDataAccuracyAcceptedBatchSurvivesQuiesceAndDrain(t *testing.T) {
	const messageCount = 32
	allHandled := make(chan struct{})
	var handled atomic.Uint64
	var handledOnce sync.Once
	server, address, stop := startTCPTestServer(t, Config{
		Addr:            freeTCPTestAddr(t),
		Codec:           codec.KProV1(),
		MaxConnections:  1,
		MaxFrameSize:    4096,
		SendQueueSize:   messageCount,
		MaxPendingBytes: 1 << 20,
		ReadTimeout:     5 * time.Second,
		WriteTimeout:    5 * time.Second,
	}, func(ctx core.Context) error {
		message := ctx.Message()
		err := ctx.Reply(message.ID, message.Data)
		if handled.Add(1) == messageCount {
			handledOnce.Do(func() { close(allHandled) })
		}
		return err
	})
	defer stop()

	connection, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	messages := make([]core.Message, messageCount)
	for ordinal := range messages {
		size := tcpDataAccuracyPayloadSizes[ordinal%len(tcpDataAccuracyPayloadSizes)]
		messages[ordinal] = newTCPDataAccuracyMessage(41, 1, ordinal+1, size)
	}
	if err := writeTCPDataAccuracyBatch(connection, messages); err != nil {
		t.Fatal(err)
	}
	select {
	case <-allHandled:
	case <-time.After(5 * time.Second):
		t.Fatalf("handler calls = %d, want %d", handled.Load(), messageCount)
	}
	drainContext, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelDrain()
	if err := server.Quiesce(drainContext); err != nil {
		t.Fatalf("Quiesce: %v", err)
	}
	if err := server.DrainOutbound(drainContext); err != nil {
		t.Fatalf("DrainOutbound: %v", err)
	}
	for index, want := range messages {
		if err := readAndValidateTCPDataAccuracy(connection, want); err != nil {
			t.Fatalf("drained response %d: %v", index, err)
		}
	}
	if err := expectNoTCPDataAccuracyFrame(connection, 75*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	snapshot := server.OutboundSnapshot()
	if snapshot.PendingWrites != 0 || snapshot.PendingBytes != 0 {
		t.Fatalf("outbound after drain = %+v", snapshot)
	}
}

func TestTCPDataAccuracyQueueSaturationOutcomeLedger(t *testing.T) {
	const (
		queueCapacity = 4
		attemptCount  = 10
	)
	server := New(Config{
		Codec:           codec.KProV1(),
		MaxConnections:  2,
		MaxFrameSize:    4096,
		SendQueueSize:   queueCapacity,
		MaxPendingBytes: queueCapacity * (4096 + codec.FrameHeaderSize),
		WriteTimeout:    5 * time.Second,
	})
	slowSession, slowPeer := newTCPDataAccuracyPipeSession(server, 1)
	healthySession, healthyPeer := newTCPDataAccuracyPipeSession(server, 2)
	defer slowPeer.Close()
	defer healthyPeer.Close()
	defer slowSession.Close()
	defer healthySession.Close()

	receipts := make([]*core.WriteReceipt, 0, queueCapacity)
	overloadRejected := 0
	closedRejected := 0
	for index := range attemptCount {
		message := newTCPDataAccuracyMessage(51, 1, index+1, 4096)
		receipt, err := slowSession.SendWithReceipt(message)
		switch {
		case err == nil:
			receipts = append(receipts, receipt)
		case errors.Is(err, core.ErrSendQueueFull):
			overloadRejected++
		case errors.Is(err, core.ErrClosed):
			closedRejected++
		default:
			t.Fatalf("attempt %d error = %v", index, err)
		}
	}
	if len(receipts) != queueCapacity || overloadRejected != 1 || closedRejected != attemptCount-queueCapacity-1 {
		t.Fatalf(
			"outcomes accepted=%d overload=%d closed=%d, want %d/1/%d",
			len(receipts),
			overloadRejected,
			closedRejected,
			queueCapacity,
			attemptCount-queueCapacity-1,
		)
	}
	for index, receipt := range receipts {
		if err := waitTCPDataAccuracyReceipt(receipt, 3*time.Second); err == nil {
			t.Fatalf("accepted receipt %d unexpectedly succeeded after saturated session closed", index)
		}
	}
	var partial [1]byte
	if count, err := slowPeer.Read(partial[:]); count != 0 || err == nil {
		t.Fatalf("saturated peer read = (%d, %v), want no partial bytes and terminal error", count, err)
	}

	healthyWant := newTCPDataAccuracyMessage(52, 1, 1, 1024)
	healthyRead := make(chan error, 1)
	go func() { healthyRead <- readAndValidateTCPDataAccuracy(healthyPeer, healthyWant) }()
	healthyReceipt, err := healthySession.SendWithReceipt(healthyWant)
	if err != nil {
		t.Fatalf("healthy SendWithReceipt: %v", err)
	}
	if err := waitTCPDataAccuracyReceipt(healthyReceipt, 2*time.Second); err != nil {
		t.Fatalf("healthy receipt: %v", err)
	}
	if err := <-healthyRead; err != nil {
		t.Fatalf("healthy response while peer saturated: %v", err)
	}
	assertTCPFaultQueueDrained(t, slowSession)
	assertTCPFaultQueueDrained(t, healthySession)
	snapshot := server.OutboundSnapshot()
	if snapshot.AcceptedWrites != queueCapacity+1 || snapshot.SucceededWrites != 1 ||
		snapshot.FailedWrites+snapshot.DroppedWrites != queueCapacity || snapshot.PendingWrites != 0 || snapshot.PendingBytes != 0 {
		t.Fatalf("outbound outcome ledger = %+v", snapshot)
	}
	t.Logf(
		"outcome ledger accepted=%d overload_rejected=%d closed_rejected=%d succeeded=%d failed=%d dropped=%d",
		len(receipts),
		overloadRejected,
		closedRejected,
		snapshot.SucceededWrites,
		snapshot.FailedWrites,
		snapshot.DroppedWrites,
	)
}

func TestTCPDataAccuracySeededStateMachine(t *testing.T) {
	const (
		defaultSeed     = int64(0x4b50524f)
		clientCount     = 8
		stepsPerClient  = 48
		maxBatch        = 5
		partialFramePct = 12
	)
	seed := defaultSeed
	if rawSeed := os.Getenv("KPRO_TCP_ACCURACY_SEED"); rawSeed != "" {
		parsedSeed, err := strconv.ParseInt(rawSeed, 0, 64)
		if err != nil {
			t.Fatalf("parse KPRO_TCP_ACCURACY_SEED %q: %v", rawSeed, err)
		}
		seed = parsedSeed
	}
	t.Logf("seed=%d", seed)
	var sent atomic.Uint64
	var handled atomic.Uint64
	var accepted atomic.Uint64
	var received atomic.Uint64
	var partialFrames atomic.Uint64
	var reconnects atomic.Uint64
	handlerErrors := make(chan error, clientCount)
	server, address, stop := startTCPTestServer(t, Config{
		Addr:            freeTCPTestAddr(t),
		Codec:           codec.KProV1(),
		MaxConnections:  clientCount * 4,
		MaxFrameSize:    4096,
		SendQueueSize:   64,
		MaxPendingBytes: 1 << 20,
		ReadTimeout:     10 * time.Second,
		WriteTimeout:    10 * time.Second,
	}, func(ctx core.Context) error {
		message := ctx.Message()
		handled.Add(1)
		if len(message.Data) > 0 {
			time.Sleep(time.Duration((int(message.Data[0])+int(message.Seq))%3) * 100 * time.Microsecond)
		}
		err := ctx.Reply(message.ID, message.Data)
		if err == nil {
			accepted.Add(1)
		} else {
			select {
			case handlerErrors <- err:
			default:
			}
		}
		return err
	})
	defer stop()

	start := make(chan struct{})
	errorsByClient := make(chan error, clientCount)
	var clients sync.WaitGroup
	clients.Add(clientCount)
	for clientIndex := range clientCount {
		clientID := 61 + clientIndex
		go func() {
			defer clients.Done()
			<-start
			random := rand.New(rand.NewSource(seed + int64(clientID))) // #nosec G404 -- deterministic test-state generation.
			if err := runTCPDataAccuracyStateMachineClient(
				address,
				clientID,
				stepsPerClient,
				maxBatch,
				partialFramePct,
				random,
				&sent,
				&received,
				&partialFrames,
				&reconnects,
			); err != nil {
				errorsByClient <- err
			}
		}()
	}
	close(start)
	clients.Wait()
	close(errorsByClient)
	for clientErr := range errorsByClient {
		t.Error(clientErr)
	}
	close(handlerErrors)
	for handlerErr := range handlerErrors {
		t.Errorf("handler reply: %v", handlerErr)
	}
	if gotSent, gotHandled, gotAccepted, gotReceived := sent.Load(), handled.Load(), accepted.Load(), received.Load(); gotSent != gotHandled || gotSent != gotAccepted || gotSent != gotReceived {
		t.Fatalf(
			"event history sent=%d handled=%d accepted=%d received=%d",
			gotSent,
			gotHandled,
			gotAccepted,
			gotReceived,
		)
	}
	t.Logf(
		"event history sent=%d handled=%d accepted=%d received=%d partial_frames=%d reconnects=%d",
		sent.Load(),
		handled.Load(),
		accepted.Load(),
		received.Load(),
		partialFrames.Load(),
		reconnects.Load(),
	)
	waitForTCPActiveCount(t, server, 0)
}

func newTCPDataAccuracyMessage(clientID, epoch, ordinal, size int) core.Message {
	return core.Message{
		ID:   tcpDataAccuracyMessageID,
		Seq:  uint64(ordinal),
		Data: tcpDataAccuracyPayload(clientID, epoch, ordinal, size),
	}
}

func newTCPDataAccuracyPipeSession(server *Server, id uint64) (*session, net.Conn) {
	serverConnection, peer := net.Pipe()
	atomic.AddInt64(&server.active, 1)
	session := &session{
		id:        id,
		server:    server,
		raw:       serverConnection,
		sendQueue: newSessionOutboundQueue(server.config, &server.outboundStats),
		done:      make(chan struct{}),
	}
	server.sessions.Store(id, session)
	go session.writeLoop()
	return session, peer
}

func waitTCPDataAccuracyReceipt(receipt *core.WriteReceipt, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return receipt.Wait(ctx)
}

func runTCPDataAccuracyStateMachineClient(
	address string,
	clientID int,
	steps int,
	maxBatch int,
	partialFramePercent int,
	random *rand.Rand,
	sent *atomic.Uint64,
	received *atomic.Uint64,
	partialFrames *atomic.Uint64,
	reconnects *atomic.Uint64,
) error {
	var connection net.Conn
	epoch := 0
	ordinal := 0
	connect := func() error {
		var err error
		connection, err = net.DialTimeout("tcp", address, 3*time.Second)
		if err != nil {
			return err
		}
		epoch++
		return connection.SetDeadline(time.Now().Add(20 * time.Second))
	}
	closeConnection := func() {
		if connection != nil {
			_ = connection.Close()
			connection = nil
		}
	}
	defer closeConnection()
	if err := connect(); err != nil {
		return fmt.Errorf("client %d initial connect: %w", clientID, err)
	}

	for step := range steps {
		if step > 0 && random.Intn(100) < 18 {
			closeConnection()
			if err := connect(); err != nil {
				return fmt.Errorf("client %d reconnect at step %d: %w", clientID, step, err)
			}
			reconnects.Add(1)
		}
		if random.Intn(100) < partialFramePercent {
			ordinal++
			message := newTCPDataAccuracyMessage(clientID, epoch, ordinal, tcpDataAccuracyPayloadSizes[random.Intn(len(tcpDataAccuracyPayloadSizes))])
			message.Seq = uint64(ordinal % 7)
			frame, err := codec.KProV1().Encode(message)
			if err != nil {
				return err
			}
			cut := 1 + random.Intn(len(frame)-1)
			if err := writeAllTCPDataAccuracy(connection, frame[:cut]); err != nil {
				return fmt.Errorf("client %d partial write at step %d: %w", clientID, step, err)
			}
			partialFrames.Add(1)
			closeConnection()
			if err := connect(); err != nil {
				return fmt.Errorf("client %d reconnect after partial frame at step %d: %w", clientID, step, err)
			}
			reconnects.Add(1)
			continue
		}

		batchSize := 1 + random.Intn(maxBatch)
		messages := make([]core.Message, batchSize)
		for index := range batchSize {
			ordinal++
			size := tcpDataAccuracyPayloadSizes[random.Intn(len(tcpDataAccuracyPayloadSizes))]
			messages[index] = newTCPDataAccuracyMessage(clientID, epoch, ordinal, size)
			messages[index].Seq = uint64(ordinal % 7)
		}
		if batchSize == 1 && random.Intn(100) < 25 {
			frame, err := codec.KProV1().Encode(messages[0])
			if err != nil {
				return err
			}
			if err := writeTCPDataAccuracyFragmented(connection, frame); err != nil {
				return fmt.Errorf("client %d fragmented write at step %d: %w", clientID, step, err)
			}
		} else if err := writeTCPDataAccuracyBatch(connection, messages); err != nil {
			return fmt.Errorf("client %d batch write at step %d: %w", clientID, step, err)
		}
		sent.Add(uint64(batchSize))
		for index, want := range messages {
			if err := readAndValidateTCPDataAccuracy(connection, want); err != nil {
				return fmt.Errorf("client %d step %d response %d: %w", clientID, step, index, err)
			}
			received.Add(1)
		}
	}
	if err := expectNoTCPDataAccuracyFrame(connection, 75*time.Millisecond); err != nil {
		return fmt.Errorf("client %d final response boundary: %w", clientID, err)
	}
	return nil
}

func tcpDataAccuracyPayload(clientID, epoch, ordinal, size int) []byte {
	payload := make([]byte, size)
	state := uint64(uint32(clientID))*0x9e3779b1 ^ uint64(uint32(epoch))*0x85ebca6b ^ uint64(uint32(ordinal))*0xc2b2ae35
	for index := range payload {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		payload[index] = byte(state) ^ byte(index*131+17)
	}
	if size > 0 {
		payload[0] = byte(clientID)
	}
	if size > 1 {
		payload[1] = byte(clientID >> 8)
	}
	if size > 2 {
		payload[2] = byte(epoch)
	}
	if size > 3 {
		payload[3] = byte(epoch >> 8)
	}
	return payload
}

func runTCPDataAccuracyClient(address string, clientID int, messages []core.Message, batchSize int, timeout time.Duration) error {
	connection, err := net.DialTimeout("tcp", address, 3*time.Second)
	if err != nil {
		return fmt.Errorf("client %d dial: %w", clientID, err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(timeout)); err != nil {
		return fmt.Errorf("client %d deadline: %w", clientID, err)
	}
	for first := 0; first < len(messages); first += batchSize {
		end := min(first+batchSize, len(messages))
		if err := writeTCPDataAccuracyBatch(connection, messages[first:end]); err != nil {
			return fmt.Errorf("client %d write batch at %d: %w", clientID, first, err)
		}
		for index := first; index < end; index++ {
			if err := readAndValidateTCPDataAccuracy(connection, messages[index]); err != nil {
				return fmt.Errorf("client %d response %d: %w", clientID, index, err)
			}
		}
	}
	if err := expectNoTCPDataAccuracyFrame(connection, 50*time.Millisecond); err != nil {
		return fmt.Errorf("client %d: %w", clientID, err)
	}
	return nil
}

func writeTCPDataAccuracyBatch(connection net.Conn, messages []core.Message) error {
	var batch []byte
	for _, message := range messages {
		frame, err := codec.KProV1().Encode(message)
		if err != nil {
			return err
		}
		batch = append(batch, frame...)
	}
	return writeAllTCPDataAccuracy(connection, batch)
}

func writeTCPDataAccuracyFragmented(connection net.Conn, frame []byte) error {
	for offset := 0; offset < min(codec.FrameHeaderSize, len(frame)); offset++ {
		if err := writeAllTCPDataAccuracy(connection, frame[offset:offset+1]); err != nil {
			return err
		}
		time.Sleep(100 * time.Microsecond)
	}
	pattern := []int{1, 7, 31, 127, 509, 1024}
	for offset, patternIndex := codec.FrameHeaderSize, 0; offset < len(frame); patternIndex++ {
		end := min(offset+pattern[patternIndex%len(pattern)], len(frame))
		if err := writeAllTCPDataAccuracy(connection, frame[offset:end]); err != nil {
			return err
		}
		offset = end
	}
	return nil
}

func writeAllTCPDataAccuracy(writer io.Writer, payload []byte) error {
	for len(payload) > 0 {
		written, err := writer.Write(payload)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		payload = payload[written:]
	}
	return nil
}

func readAndValidateTCPDataAccuracy(connection net.Conn, want core.Message) error {
	result, err := codec.KProV1().Read(connection, 4096)
	if err != nil {
		return err
	}
	got := result.Message
	if got.Flags != 0 || got.ID != want.ID || got.Seq != want.Seq || !bytes.Equal(got.Data, want.Data) {
		return fmt.Errorf(
			"response flags=%d id=%d seq=%d bytes=%d, want flags=0 id=%d seq=%d bytes=%d",
			got.Flags,
			got.ID,
			got.Seq,
			len(got.Data),
			want.ID,
			want.Seq,
			len(want.Data),
		)
	}
	return nil
}

func expectNoTCPDataAccuracyFrame(connection net.Conn, wait time.Duration) error {
	if err := connection.SetReadDeadline(time.Now().Add(wait)); err != nil {
		return err
	}
	var extra [1]byte
	count, err := connection.Read(extra[:])
	if count > 0 {
		return fmt.Errorf("received %d byte of unexpected response data", count)
	}
	if err == nil {
		return errors.New("extra-response probe returned without data or error")
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return nil
	}
	return fmt.Errorf("connection ended while checking for an extra response: %w", err)
}

type tcpDataAccuracyProxy struct {
	listener net.Listener
	done     chan struct{}
	mu       sync.Mutex
	peers    []net.Conn
	stopOnce sync.Once
}

func startTCPDataAccuracyProxy(
	t *testing.T,
	target string,
	uploadChunk int,
	downloadChunk int,
	delay time.Duration,
) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &tcpDataAccuracyProxy{listener: listener, done: make(chan struct{})}
	go proxy.serve(target, uploadChunk, downloadChunk, delay)
	stop := func() {
		proxy.stopOnce.Do(func() {
			_ = proxy.listener.Close()
			proxy.mu.Lock()
			for _, peer := range proxy.peers {
				_ = peer.Close()
			}
			proxy.mu.Unlock()
		})
		select {
		case <-proxy.done:
		case <-time.After(2 * time.Second):
			t.Error("TCP accuracy proxy did not stop")
		}
	}
	return listener.Addr().String(), stop
}

func (p *tcpDataAccuracyProxy) serve(target string, uploadChunk, downloadChunk int, delay time.Duration) {
	defer close(p.done)
	downstream, err := p.listener.Accept()
	if err != nil {
		return
	}
	upstream, err := net.DialTimeout("tcp", target, 2*time.Second)
	if err != nil {
		_ = downstream.Close()
		return
	}
	p.mu.Lock()
	p.peers = append(p.peers, downstream, upstream)
	p.mu.Unlock()

	var copies sync.WaitGroup
	copies.Add(2)
	go func() {
		defer copies.Done()
		copyTCPDataAccuracyChunks(upstream, downstream, uploadChunk, delay)
		if tcp, ok := upstream.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()
	go func() {
		defer copies.Done()
		copyTCPDataAccuracyChunks(downstream, upstream, downloadChunk, delay)
		if tcp, ok := downstream.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()
	copies.Wait()
	_ = downstream.Close()
	_ = upstream.Close()
}

func copyTCPDataAccuracyChunks(destination, source net.Conn, chunkSize int, delay time.Duration) {
	buffer := make([]byte, chunkSize)
	for {
		count, err := source.Read(buffer)
		if count > 0 {
			if writeErr := writeAllTCPDataAccuracy(destination, buffer[:count]); writeErr != nil {
				return
			}
			if delay > 0 {
				time.Sleep(delay)
			}
		}
		if err != nil {
			return
		}
	}
}

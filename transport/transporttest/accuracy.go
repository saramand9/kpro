package transporttest

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saramand9/kpro/core"
	"github.com/saramand9/kpro/transport"
)

var messageAccuracyPayloadSizes = []int{
	0, 1, 2, 7, 19, 20, 21, 31, 32, 63, 64, 127, 128,
	1023, 1024, 1025, 2048, 4095, 4096,
}

// RunMessageDataAccuracy verifies mixed-size payload integrity and peer
// isolation through protocol-native clients. It complements
// RunMessageServerContract, whose message checks intentionally stay small.
func RunMessageDataAccuracy(t *testing.T, contract MessageContract) {
	t.Helper()
	contract = normalizeMessageContract(t, contract)

	const (
		clientCount       = 8
		messagesPerPeer   = 64
		inflightBatch     = 2
		accuracyTimeout   = 20 * time.Second
		accuracyMessageID = uint32(0x7ffe0000)
	)

	messages := make([][]core.Message, clientCount)
	expectedBySequence := make(map[uint64]core.Message, clientCount*messagesPerPeer)
	for clientID := range clientCount {
		messages[clientID] = make([]core.Message, messagesPerPeer)
		for index := range messagesPerPeer {
			sequence := uint64(clientID+1) + uint64(index*clientCount)
			payloadSize := messageAccuracyPayloadSizes[index%len(messageAccuracyPayloadSizes)]
			message := core.Message{
				Flags: uint8((clientID*17 + index) & 0xff),  // #nosec G115 -- bounded by the mask.
				ID:    accuracyMessageID + uint32(index%31), // #nosec G115 -- index is bounded by messagesPerPeer.
				Seq:   sequence,
				Data:  messageAccuracyPayload(clientID, sequence, payloadSize),
			}
			messages[clientID][index] = message
			expectedBySequence[sequence] = message
		}
	}

	harness := newMessageHarness(t, contract)
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	serveDone := make(chan error, 1)
	handlerErrors := make(chan error, 1)
	var handled atomic.Uint64
	recordHandlerError := func(err error) {
		select {
		case handlerErrors <- err:
		default:
		}
	}
	go func() {
		serveDone <- harness.Server.ListenAndServe(serveCtx, func(messageCtx core.Context) error {
			message := messageCtx.Message()
			message.Data = append([]byte(nil), message.Data...)
			expected, ok := expectedBySequence[message.Seq]
			if !ok {
				recordHandlerError(fmt.Errorf("server received unknown sequence %d", message.Seq))
			} else if err := compareAccuracyMessage(message, expected); err != nil {
				recordHandlerError(fmt.Errorf("server sequence %d: %w", message.Seq, err))
			}
			handled.Add(1)
			if err := messageCtx.Session().Send(message); err != nil {
				recordHandlerError(fmt.Errorf("server echo sequence %d: %w", message.Seq, err))
				return err
			}
			return nil
		})
	}()

	if readiness, ok := harness.Server.(transport.ReadinessProvider); ok {
		select {
		case <-readiness.Ready():
		case err := <-serveDone:
			t.Fatalf("ListenAndServe() returned before accuracy readiness: %v", err)
		case <-time.After(contract.Timeout):
			t.Fatal("accuracy server did not become ready before timeout")
		}
	}

	clientErrors := make(chan error, clientCount)
	var clients sync.WaitGroup
	clients.Add(clientCount)
	for clientID := range clientCount {
		go func() {
			defer clients.Done()
			clientCtx, cancelClient := context.WithTimeout(context.Background(), accuracyTimeout)
			defer cancelClient()
			peer, err := harness.Connect(clientCtx)
			if err != nil {
				clientErrors <- fmt.Errorf("client %d connect: %w", clientID, err)
				return
			}
			defer peer.Close()

			for first := 0; first < messagesPerPeer; first += inflightBatch {
				last := min(first+inflightBatch, messagesPerPeer)
				expectedBatch := make(map[uint64]core.Message, last-first)
				for _, message := range messages[clientID][first:last] {
					if err := peer.Send(clientCtx, message); err != nil {
						clientErrors <- fmt.Errorf("client %d send sequence %d: %w", clientID, message.Seq, err)
						return
					}
					expectedBatch[message.Seq] = message
				}
				for range last - first {
					got, err := peer.Receive(clientCtx)
					if err != nil {
						clientErrors <- fmt.Errorf("client %d receive: %w", clientID, err)
						return
					}
					expected, ok := expectedBatch[got.Seq]
					if !ok {
						clientErrors <- fmt.Errorf("client %d received duplicate, foreign, or unexpected sequence %d", clientID, got.Seq)
						return
					}
					if err := compareAccuracyMessage(got, expected); err != nil {
						clientErrors <- fmt.Errorf("client %d sequence %d: %w", clientID, got.Seq, err)
						return
					}
					delete(expectedBatch, got.Seq)
				}
				if len(expectedBatch) != 0 {
					clientErrors <- fmt.Errorf("client %d batch retained %d missing responses", clientID, len(expectedBatch))
					return
				}
			}
		}()
	}
	clients.Wait()
	close(clientErrors)
	for err := range clientErrors {
		t.Error(err)
	}
	select {
	case err := <-handlerErrors:
		t.Error(err)
	default:
	}
	if got, want := handled.Load(), uint64(clientCount*messagesPerPeer); got != want {
		t.Errorf("server handled %d messages, want %d", got, want)
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), contract.Timeout)
	if err := harness.Server.Shutdown(shutdownCtx); err != nil {
		t.Errorf("accuracy Shutdown() error = %v", err)
	}
	cancelShutdown()
	cancelServe()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Errorf("accuracy ListenAndServe() error = %v", err)
		}
	case <-time.After(contract.Timeout):
		t.Error("accuracy ListenAndServe() did not stop before timeout")
	}
}

func messageAccuracyPayload(clientID int, sequence uint64, size int) []byte {
	payload := make([]byte, size)
	for index := range payload {
		sequenceShift := uint(index&7) * 8
		clientShift := uint(index&3) * 8
		payload[index] = byte(sequence>>sequenceShift) ^ byte(uint64(clientID+1)>>clientShift) ^ byte(index*31+17) // #nosec G115 -- clientID is a bounded nonnegative index.
	}
	return payload
}

func compareAccuracyMessage(got, want core.Message) error {
	switch {
	case got.Flags != want.Flags:
		return fmt.Errorf("flags %d, want %d", got.Flags, want.Flags)
	case got.ID != want.ID:
		return fmt.Errorf("message ID %d, want %d", got.ID, want.ID)
	case got.Seq != want.Seq:
		return fmt.Errorf("sequence %d, want %d", got.Seq, want.Seq)
	case !bytes.Equal(got.Data, want.Data):
		return fmt.Errorf("payload mismatch: got %d bytes, want %d", len(got.Data), len(want.Data))
	default:
		return nil
	}
}

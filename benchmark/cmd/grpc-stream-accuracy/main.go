// Command grpc-stream-accuracy runs a test-only gRPC streaming byte server or
// a correctness-validating bidirectional, client-streaming, or server-streaming
// load.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/saramand9/kpro/benchmark/internal/accuracy"
	"github.com/saramand9/kpro/server"
	"github.com/saramand9/kpro/transport/grpcx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	streamServiceName        = "kpro.benchmark.AccuracyStream"
	bidiStreamMethod         = "/" + streamServiceName + "/Echo"
	clientStreamMethod       = "/" + streamServiceName + "/Collect"
	serverStreamMethod       = "/" + streamServiceName + "/Expand"
	maxPayloadSize           = 64 * 1024
	maxMessagesPerStream     = 64
	defaultMessagesPerStream = 8
)

type accuracyStreamServer interface {
	Echo(grpc.ServerStream) error
	Collect(grpc.ServerStream) error
	Expand(grpc.ServerStream) error
}

type streamEchoServer struct{}

func (streamEchoServer) Echo(stream grpc.ServerStream) error {
	for {
		request := new(wrapperspb.BytesValue)
		if err := stream.RecvMsg(request); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		response := wrapperspb.Bytes(append([]byte(nil), request.Value...))
		if err := stream.SendMsg(response); err != nil {
			return err
		}
	}
}

func (streamEchoServer) Collect(stream grpc.ServerStream) error {
	digest := sha256.New()
	count := uint64(0)
	for {
		request := new(wrapperspb.BytesValue)
		if err := stream.RecvMsg(request); err != nil {
			if !errors.Is(err, io.EOF) {
				return err
			}
			if count == 0 {
				return status.Error(codes.InvalidArgument, "client stream must contain at least one message")
			}
			return stream.SendMsg(wrapperspb.Bytes(encodeClientStreamSummary(count, digest.Sum(nil))))
		}
		if count == maxMessagesPerStream {
			return status.Errorf(codes.ResourceExhausted, "client stream exceeds %d messages", maxMessagesPerStream)
		}
		writeDigestPayload(digest, request.Value)
		count++
	}
}

func (streamEchoServer) Expand(stream grpc.ServerStream) error {
	request := new(wrapperspb.BytesValue)
	if err := stream.RecvMsg(request); err != nil {
		return err
	}
	count, payload, err := decodeServerStreamRequest(request.Value)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	for index := uint32(0); index < count; index++ {
		if err := stream.SendMsg(wrapperspb.Bytes(encodeServerStreamResponse(index, payload))); err != nil {
			return err
		}
	}
	return nil
}

var accuracyStreamServiceDesc = grpc.ServiceDesc{
	ServiceName: streamServiceName,
	HandlerType: (*accuracyStreamServer)(nil),
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Echo",
			Handler:       func(server any, stream grpc.ServerStream) error { return server.(accuracyStreamServer).Echo(stream) },
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName:    "Collect",
			Handler:       func(server any, stream grpc.ServerStream) error { return server.(accuracyStreamServer).Collect(stream) },
			ClientStreams: true,
		},
		{
			StreamName:    "Expand",
			Handler:       func(server any, stream grpc.ServerStream) error { return server.(accuracyStreamServer).Expand(stream) },
			ServerStreams: true,
		},
	},
}

type workerResult struct {
	completed        uint64
	validationErrors uint64
	ioErrors         uint64
	timeouts         uint64
	firstError       string
}

type runWindow struct {
	deadline time.Time
}

func main() {
	mode := flag.String("mode", "client", "mode: server or client")
	streamKind := flag.String("stream", "bidi", "client stream kind: bidi, client, or server")
	addr := flag.String("addr", "127.0.0.1:19091", "listen or server address")
	clients := flag.Int("clients", 16, "client connections and streams")
	payloadSize := flag.Int("payload", 64, "binary message bytes")
	duration := flag.Duration("duration", 10*time.Second, "client measurement duration")
	messagesPerStream := flag.Int("messages-per-stream", defaultMessagesPerStream, "messages per client- or server-streaming RPC")
	boundaryProbes := flag.Bool("boundary-probes", false, "run cancellation and invalid-stream probes before the load window")
	flag.Parse()

	switch *mode {
	case "server":
		runServer(*addr)
	case "client":
		if *addr == "" || *clients < 1 || *clients > 256 || *payloadSize < 1 || *payloadSize > maxPayloadSize || *duration <= 0 ||
			*messagesPerStream < 1 || *messagesPerStream > maxMessagesPerStream || !validStreamKind(*streamKind) {
			fmt.Fprintln(os.Stderr, "invalid addr, stream, clients, payload, duration, or messages-per-stream")
			os.Exit(2)
		}
		runClient(*addr, *streamKind, *clients, *payloadSize, *messagesPerStream, *duration, *boundaryProbes)
	default:
		fmt.Fprintf(os.Stderr, "unsupported mode %q\n", *mode)
		os.Exit(2)
	}
}

func runServer(addr string) {
	app := server.New(server.Config{Name: "grpc-stream-accuracy"})
	endpoint := grpcx.NewServer(addr)
	endpoint.RegisterService(&accuracyStreamServiceDesc, streamEchoServer{})
	app.MountRunner(endpoint)

	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-signalCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	log.Printf("gRPC stream accuracy server listening on %s", addr)
	if err := app.ListenAndServe(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func runClient(addr, streamKind string, clients, payloadSize, messagesPerStream int, duration time.Duration, boundaryProbes bool) {
	connections := make([]*grpc.ClientConn, 0, clients)
	for clientID := range clients {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		connection, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		cancel()
		if err != nil {
			closeConnections(connections)
			fmt.Fprintf(os.Stderr, "dial client %d: %v\n", clientID, err)
			os.Exit(2)
		}
		connections = append(connections, connection)
	}
	defer closeConnections(connections)
	if boundaryProbes {
		if err := runBoundaryProbes(connections[0], payloadSize); err != nil {
			fmt.Fprintf(os.Stderr, "boundary_probes=FAIL error=%q\n", err)
			os.Exit(1)
		}
		fmt.Println("boundary_probes=PASS")
	}

	results := make([]workerResult, clients)
	start := make(chan struct{})
	var window runWindow
	var workers sync.WaitGroup
	workers.Add(clients)
	for clientID, connection := range connections {
		go runStreamWorker(connection, streamKind, clientID, clients, payloadSize, messagesPerStream, &window, start, &workers, &results[clientID])
	}
	window.deadline = time.Now().Add(duration)
	close(start)
	workers.Wait()

	var completed, validationErrors, ioErrors, timeouts uint64
	firstError := ""
	for _, result := range results {
		completed += result.completed
		validationErrors += result.validationErrors
		ioErrors += result.ioErrors
		timeouts += result.timeouts
		if firstError == "" {
			firstError = result.firstError
		}
	}
	fmt.Printf("stream=%s clients=%d payload=%d messages_per_stream=%d duration_s=%.3f completed=%d throughput_msg_s=%.0f validation_errors=%d io_errors=%d timeouts=%d\n",
		streamKind, clients, payloadSize, messagesPerStream, duration.Seconds(), completed, float64(completed)/duration.Seconds(), validationErrors, ioErrors, timeouts)
	if firstError != "" {
		fmt.Fprintf(os.Stderr, "first_error=%q\n", firstError)
	}
	if completed == 0 || validationErrors != 0 || ioErrors != 0 {
		os.Exit(1)
	}
}

func runBoundaryProbes(connection *grpc.ClientConn, payloadSize int) error {
	if err := probeClientStreamEmptyError(connection); err != nil {
		return fmt.Errorf("empty client stream: %w", err)
	}
	if err := probeServerStreamInvalidError(connection, payloadSize); err != nil {
		return fmt.Errorf("invalid server stream: %w", err)
	}
	if err := probeBidiCancellation(connection); err != nil {
		return fmt.Errorf("bidi cancellation: %w", err)
	}
	if err := probeBidiRecovery(connection, payloadSize); err != nil {
		return fmt.Errorf("post-error recovery: %w", err)
	}
	return nil
}

func probeClientStreamEmptyError(connection *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := connection.NewStream(ctx, &accuracyStreamServiceDesc.Streams[1], clientStreamMethod)
	if err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	err = stream.RecvMsg(new(wrapperspb.BytesValue))
	if status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("code=%s error=%v, want %s", status.Code(err), err, codes.InvalidArgument)
	}
	return nil
}

func probeServerStreamInvalidError(connection *grpc.ClientConn, payloadSize int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := connection.NewStream(ctx, &accuracyStreamServiceDesc.Streams[2], serverStreamMethod)
	if err != nil {
		return err
	}
	payload := accuracy.Payload(0, 1, payloadSize)
	if err := stream.SendMsg(wrapperspb.Bytes(encodeServerStreamRequest(0, payload))); err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	err = stream.RecvMsg(new(wrapperspb.BytesValue))
	if status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("code=%s error=%v, want %s", status.Code(err), err, codes.InvalidArgument)
	}
	return nil
}

func probeBidiCancellation(connection *grpc.ClientConn) error {
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := connection.NewStream(ctx, &accuracyStreamServiceDesc.Streams[0], bidiStreamMethod)
	if err != nil {
		cancel()
		return err
	}
	cancel()
	err = stream.RecvMsg(new(wrapperspb.BytesValue))
	if status.Code(err) != codes.Canceled {
		return fmt.Errorf("code=%s error=%v, want %s", status.Code(err), err, codes.Canceled)
	}
	return nil
}

func probeBidiRecovery(connection *grpc.ClientConn, payloadSize int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := connection.NewStream(ctx, &accuracyStreamServiceDesc.Streams[0], bidiStreamMethod)
	if err != nil {
		return err
	}
	payload := accuracy.Payload(0, 1, payloadSize)
	if err := stream.SendMsg(wrapperspb.Bytes(payload)); err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	response := new(wrapperspb.BytesValue)
	if err := stream.RecvMsg(response); err != nil {
		return err
	}
	if err := accuracy.Validate(response.Value, 0, 1, payloadSize); err != nil {
		return err
	}
	return expectStreamEOF(stream)
}

func runStreamWorker(connection *grpc.ClientConn, streamKind string, clientID, clients, payloadSize, messagesPerStream int, window *runWindow, start <-chan struct{}, workers *sync.WaitGroup, result *workerResult) {
	defer workers.Done()
	<-start
	deadline := window.deadline
	switch streamKind {
	case "bidi":
		runBidiStreamWorker(connection, clientID, clients, payloadSize, deadline, result)
	case "client":
		runClientStreamWorker(connection, clientID, clients, payloadSize, messagesPerStream, deadline, result)
	case "server":
		runServerStreamWorker(connection, clientID, clients, payloadSize, messagesPerStream, deadline, result)
	}
}

func runBidiStreamWorker(connection *grpc.ClientConn, clientID, clients, payloadSize int, deadline time.Time, result *workerResult) {
	streamCtx, cancelStream := context.WithDeadline(context.Background(), deadline)
	defer cancelStream()
	stream, err := connection.NewStream(streamCtx, &accuracyStreamServiceDesc.Streams[0], bidiStreamMethod)
	if err != nil {
		recordStreamError(result, err, deadline)
		return
	}
	sequence := uint64(clientID + 1)
	stride := uint64(clients)
	for time.Now().Before(deadline) {
		currentSequence := sequence
		sequence += stride
		payload := accuracy.Payload(clientID, currentSequence, payloadSize)
		if err := stream.SendMsg(wrapperspb.Bytes(payload)); err != nil {
			recordStreamError(result, err, deadline)
			return
		}
		response := new(wrapperspb.BytesValue)
		if err := stream.RecvMsg(response); err != nil {
			recordStreamError(result, err, deadline)
			return
		}
		if err := accuracy.Validate(response.Value, clientID, currentSequence, payloadSize); err != nil {
			result.validationErrors++
			result.firstError = err.Error()
			return
		}
		result.completed++
	}
	_ = stream.CloseSend()
}

func runClientStreamWorker(connection *grpc.ClientConn, clientID, clients, payloadSize, messagesPerStream int, deadline time.Time, result *workerResult) {
	sequence := uint64(clientID + 1)
	stride := uint64(clients)
	for time.Now().Before(deadline) {
		streamCtx, cancelStream := context.WithDeadline(context.Background(), deadline)
		stream, err := connection.NewStream(streamCtx, &accuracyStreamServiceDesc.Streams[1], clientStreamMethod)
		if err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		digest := sha256.New()
		sent := 0
		for sent < messagesPerStream {
			currentSequence := sequence
			payload := accuracy.Payload(clientID, currentSequence, payloadSize)
			if err := stream.SendMsg(wrapperspb.Bytes(payload)); err != nil {
				cancelStream()
				recordStreamError(result, err, deadline)
				return
			}
			writeDigestPayload(digest, payload)
			sequence += stride
			sent++
		}
		if err := stream.CloseSend(); err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		response := new(wrapperspb.BytesValue)
		if err := stream.RecvMsg(response); err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		if err := validateClientStreamSummary(response.Value, uint64(sent), digest.Sum(nil)); err != nil {
			cancelStream()
			result.validationErrors++
			result.firstError = err.Error()
			return
		}
		if err := expectStreamEOF(stream); err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		cancelStream()
		result.completed += uint64(sent)
	}
}

func runServerStreamWorker(connection *grpc.ClientConn, clientID, clients, payloadSize, messagesPerStream int, deadline time.Time, result *workerResult) {
	sequence := uint64(clientID + 1)
	stride := uint64(clients)
	for time.Now().Before(deadline) {
		streamCtx, cancelStream := context.WithDeadline(context.Background(), deadline)
		stream, err := connection.NewStream(streamCtx, &accuracyStreamServiceDesc.Streams[2], serverStreamMethod)
		if err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		currentSequence := sequence
		sequence += stride
		payload := accuracy.Payload(clientID, currentSequence, payloadSize)
		if err := stream.SendMsg(wrapperspb.Bytes(encodeServerStreamRequest(uint32(messagesPerStream), payload))); err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		if err := stream.CloseSend(); err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		for index := 0; index < messagesPerStream; index++ {
			response := new(wrapperspb.BytesValue)
			if err := stream.RecvMsg(response); err != nil {
				cancelStream()
				recordStreamError(result, err, deadline)
				return
			}
			responseIndex, responsePayload, err := decodeServerStreamResponse(response.Value)
			if err != nil || responseIndex != uint32(index) {
				cancelStream()
				result.validationErrors++
				result.firstError = fmt.Sprintf("server stream response %d: index=%d error=%v", index, responseIndex, err)
				return
			}
			if err := accuracy.Validate(responsePayload, clientID, currentSequence, payloadSize); err != nil {
				cancelStream()
				result.validationErrors++
				result.firstError = err.Error()
				return
			}
			result.completed++
		}
		if err := expectStreamEOF(stream); err != nil {
			cancelStream()
			recordStreamError(result, err, deadline)
			return
		}
		cancelStream()
	}
}

func validStreamKind(kind string) bool {
	return kind == "bidi" || kind == "client" || kind == "server"
}

func writeDigestPayload(digest hash.Hash, payload []byte) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(payload)))
	_, _ = digest.Write(size[:])
	_, _ = digest.Write(payload)
}

func encodeClientStreamSummary(count uint64, digest []byte) []byte {
	encoded := make([]byte, 8+sha256.Size)
	binary.BigEndian.PutUint64(encoded[:8], count)
	copy(encoded[8:], digest)
	return encoded
}

func validateClientStreamSummary(encoded []byte, count uint64, digest []byte) error {
	if len(encoded) != 8+sha256.Size {
		return fmt.Errorf("client stream summary length %d, want %d", len(encoded), 8+sha256.Size)
	}
	if got := binary.BigEndian.Uint64(encoded[:8]); got != count {
		return fmt.Errorf("client stream summary count %d, want %d", got, count)
	}
	if !bytes.Equal(encoded[8:], digest) {
		return errors.New("client stream summary digest mismatch")
	}
	return nil
}

func encodeServerStreamRequest(count uint32, payload []byte) []byte {
	encoded := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(encoded[:4], count)
	copy(encoded[4:], payload)
	return encoded
}

func decodeServerStreamRequest(encoded []byte) (uint32, []byte, error) {
	if len(encoded) < 5 {
		return 0, nil, fmt.Errorf("server stream request length %d is too small", len(encoded))
	}
	count := binary.BigEndian.Uint32(encoded[:4])
	if count == 0 || count > maxMessagesPerStream {
		return 0, nil, fmt.Errorf("server stream response count %d is outside 1..%d", count, maxMessagesPerStream)
	}
	if len(encoded)-4 > maxPayloadSize {
		return 0, nil, fmt.Errorf("server stream payload length %d exceeds %d", len(encoded)-4, maxPayloadSize)
	}
	return count, encoded[4:], nil
}

func encodeServerStreamResponse(index uint32, payload []byte) []byte {
	encoded := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(encoded[:4], index)
	copy(encoded[4:], payload)
	return encoded
}

func decodeServerStreamResponse(encoded []byte) (uint32, []byte, error) {
	if len(encoded) < 4 {
		return 0, nil, fmt.Errorf("server stream response length %d is too small", len(encoded))
	}
	return binary.BigEndian.Uint32(encoded[:4]), encoded[4:], nil
}

func expectStreamEOF(stream grpc.ClientStream) error {
	err := stream.RecvMsg(new(wrapperspb.BytesValue))
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		return errors.New("stream returned an unexpected extra message")
	}
	return err
}

func recordStreamError(result *workerResult, err error, deadline time.Time) {
	if !time.Now().Before(deadline) || errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Canceled {
		result.timeouts++
		return
	}
	result.ioErrors++
	result.firstError = err.Error()
}

func closeConnections(connections []*grpc.ClientConn) {
	for _, connection := range connections {
		_ = connection.Close()
	}
}

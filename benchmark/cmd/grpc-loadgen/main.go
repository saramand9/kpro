package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/saramand9/kpro/benchmark/internal/accuracy"
	"github.com/saramand9/kpro/transport/grpcx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const maxPayloadSize = 64 * 1024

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
	addr := flag.String("addr", "127.0.0.1:19090", "gRPC server address")
	clients := flag.Int("clients", 16, "logical clients and physical connections")
	payloadSize := flag.Int("payload", 64, "binary request bytes")
	duration := flag.Duration("duration", 10*time.Second, "measurement duration")
	flag.Parse()
	if *addr == "" || *clients < 1 || *clients > 256 || *payloadSize < 1 || *payloadSize > maxPayloadSize || *duration <= 0 {
		fmt.Fprintln(os.Stderr, "invalid addr, clients, payload, or duration")
		os.Exit(2)
	}

	connections := make([]*grpc.ClientConn, 0, *clients)
	for clientID := range *clients {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		connection, err := grpc.DialContext(ctx, *addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		cancel()
		if err != nil {
			closeConnections(connections)
			fmt.Fprintf(os.Stderr, "dial client %d: %v\n", clientID, err)
			os.Exit(2)
		}
		connections = append(connections, connection)
	}
	defer closeConnections(connections)

	results := make([]workerResult, *clients)
	start := make(chan struct{})
	var window runWindow
	var workers sync.WaitGroup
	workers.Add(*clients)
	for clientID, connection := range connections {
		go runWorker(grpcx.NewGreeterClient(connection), clientID, *clients, *payloadSize, &window, start, &workers, &results[clientID])
	}
	window.deadline = time.Now().Add(*duration)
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
	fmt.Printf("clients=%d payload=%d duration_s=%.3f completed=%d throughput_rpc_s=%.0f validation_errors=%d io_errors=%d timeouts=%d\n",
		*clients, *payloadSize, duration.Seconds(), completed, float64(completed)/duration.Seconds(), validationErrors, ioErrors, timeouts)
	if firstError != "" {
		fmt.Fprintf(os.Stderr, "first_error=%q\n", firstError)
	}
	if completed == 0 || validationErrors != 0 || ioErrors != 0 {
		os.Exit(1)
	}
}

func runWorker(client grpcx.GreeterClient, clientID, clients, payloadSize int, window *runWindow, start <-chan struct{}, workers *sync.WaitGroup, result *workerResult) {
	defer workers.Done()
	<-start
	deadline := window.deadline
	sequence := uint64(clientID + 1)
	stride := uint64(clients)
	for time.Now().Before(deadline) {
		currentSequence := sequence
		sequence += stride
		payload := accuracy.Payload(clientID, currentSequence, payloadSize)
		requestCtx, cancel := context.WithDeadline(context.Background(), deadline)
		response, err := client.EchoBytes(requestCtx, wrapperspb.Bytes(payload))
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded || !time.Now().Before(deadline) {
				result.timeouts++
				return
			}
			result.ioErrors++
			result.firstError = err.Error()
			return
		}
		if err := accuracy.Validate(response.Value, clientID, currentSequence, payloadSize); err != nil {
			result.validationErrors++
			result.firstError = err.Error()
			return
		}
		result.completed++
	}
}

func closeConnections(connections []*grpc.ClientConn) {
	for _, connection := range connections {
		_ = connection.Close()
	}
}

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	qh3 "github.com/quic-go/quic-go/http3"
	"github.com/saramand9/kpro/benchmark/internal/accuracy"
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
	protocol := flag.String("protocol", "h2", "protocol: http, https, h2, or h3")
	base := flag.String("base", "https://127.0.0.1:18442", "server base URL")
	clients := flag.Int("clients", 16, "logical clients and physical transports")
	payloadSize := flag.Int("payload", 64, "binary request body bytes")
	duration := flag.Duration("duration", 10*time.Second, "measurement duration")
	requestsPerClient := flag.Int("requests-per-client", 0, "fixed requests per client; zero uses the duration window")
	tlsVersion := flag.String("tls-version", "auto", "TLS version: auto, 1.2, or 1.3")
	flag.Parse()
	selectedTLSVersion, err := parseTLSVersion(*protocol, *tlsVersion)
	if err != nil || (*protocol != "http" && *protocol != "https" && *protocol != "h2" && *protocol != "h3") || *clients < 1 || *clients > 256 || *payloadSize < 1 || *payloadSize > maxPayloadSize || *duration <= 0 || *requestsPerClient < 0 || *requestsPerClient > 1_000_000 {
		fmt.Fprintf(os.Stderr, "invalid protocol, TLS version, clients, payload, duration, or requests-per-client: %v\n", err)
		os.Exit(2)
	}

	results := make([]workerResult, *clients)
	start := make(chan struct{})
	var window runWindow
	var workers sync.WaitGroup
	workers.Add(*clients)
	for clientID := range *clients {
		go runWorker(*protocol, *base, selectedTLSVersion, clientID, *clients, *payloadSize, *requestsPerClient, &window, start, &workers, &results[clientID])
	}
	startedAt := time.Now()
	window.deadline = startedAt.Add(*duration)
	close(start)
	workers.Wait()
	elapsed := time.Since(startedAt)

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
	fmt.Printf("protocol=%s tls_version=%s clients=%d payload=%d requests_per_client=%d duration_s=%.3f completed=%d throughput_req_s=%.0f validation_errors=%d io_errors=%d timeouts=%d\n",
		*protocol, *tlsVersion, *clients, *payloadSize, *requestsPerClient, elapsed.Seconds(), completed, float64(completed)/elapsed.Seconds(), validationErrors, ioErrors, timeouts)
	if firstError != "" {
		fmt.Fprintf(os.Stderr, "first_error=%q\n", firstError)
	}
	wantCompleted := uint64(*clients * *requestsPerClient) // #nosec G115 -- both inputs are validated small positive integers.
	if completed == 0 || validationErrors != 0 || ioErrors != 0 || (*requestsPerClient > 0 && (timeouts != 0 || completed != wantCompleted)) {
		os.Exit(1)
	}
}

func runWorker(protocol, base string, tlsVersion uint16, clientID, clients, payloadSize, requestsPerClient int, window *runWindow, start <-chan struct{}, workers *sync.WaitGroup, result *workerResult) {
	defer workers.Done()
	client, closeTransport := newHTTPClient(protocol, tlsVersion)
	defer closeTransport()
	<-start
	deadline := window.deadline
	sequence := uint64(clientID + 1)
	stride := uint64(clients)
	for requestIndex := 0; requestsPerClient > 0 && requestIndex < requestsPerClient || requestsPerClient == 0 && time.Now().Before(deadline); requestIndex++ {
		currentSequence := sequence
		sequence += stride
		payload := accuracy.Payload(clientID, currentSequence, payloadSize)
		requestDeadline := deadline
		if requestsPerClient > 0 {
			requestDeadline = time.Now().Add(10 * time.Second)
		}
		requestCtx, cancel := context.WithDeadline(context.Background(), requestDeadline)
		request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, base+"/echo", bytes.NewReader(payload))
		if err == nil {
			request.Header.Set("Content-Type", "application/octet-stream")
		}
		var response *http.Response
		if err == nil {
			response, err = client.Do(request)
		}
		if err != nil {
			cancel()
			if requestsPerClient == 0 && (errors.Is(err, context.DeadlineExceeded) || !time.Now().Before(deadline)) {
				result.timeouts++
				return
			}
			recordIOError(result, err)
			return
		}
		body, readErr := io.ReadAll(io.LimitReader(response.Body, int64(payloadSize+1)))
		closeErr := response.Body.Close()
		cancel()
		if readErr != nil || closeErr != nil {
			combinedErr := errors.Join(readErr, closeErr)
			if requestsPerClient == 0 && (errors.Is(combinedErr, context.DeadlineExceeded) || errors.Is(combinedErr, context.Canceled) || !time.Now().Before(deadline)) {
				result.timeouts++
				return
			}
			recordIOError(result, combinedErr)
			return
		}
		wantProtocol := "HTTP/2.0"
		switch protocol {
		case "http", "https":
			wantProtocol = "HTTP/1.1"
		case "h3":
			wantProtocol = "HTTP/3.0"
		}
		if response.StatusCode != http.StatusOK || response.Proto != wantProtocol {
			recordValidationError(result, fmt.Errorf("status/protocol = %s/%s, want 200/%s", response.Status, response.Proto, wantProtocol))
			return
		}
		if protocol != "http" && (response.TLS == nil || tlsVersion != 0 && response.TLS.Version != tlsVersion) {
			gotVersion := uint16(0)
			if response.TLS != nil {
				gotVersion = response.TLS.Version
			}
			recordValidationError(result, fmt.Errorf("TLS version %s, want %s", tlsVersionName(gotVersion), tlsVersionName(tlsVersion)))
			return
		}
		if err := accuracy.Validate(body, clientID, currentSequence, payloadSize); err != nil {
			recordValidationError(result, err)
			return
		}
		result.completed++
	}
}

func newHTTPClient(protocol string, selectedVersion uint16) (*http.Client, func()) {
	if protocol == "http" {
		transport := &http.Transport{MaxConnsPerHost: 1}
		return &http.Client{Transport: transport}, transport.CloseIdleConnections
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true} // #nosec G402 -- benchmark client connects only to an explicitly selected test endpoint.
	if selectedVersion != 0 {
		tlsConfig.MinVersion = selectedVersion
		tlsConfig.MaxVersion = selectedVersion
	}
	if protocol == "h3" {
		tlsConfig.MinVersion = tls.VersionTLS13
		tlsConfig.MaxVersion = tls.VersionTLS13
		transport := &qh3.Transport{TLSClientConfig: tlsConfig}
		return &http.Client{Transport: transport}, func() { _ = transport.Close() }
	}
	if protocol == "https" {
		tlsConfig.NextProtos = []string{"http/1.1"}
		transport := &http.Transport{TLSClientConfig: tlsConfig, TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}, MaxConnsPerHost: 1}
		return &http.Client{Transport: transport}, transport.CloseIdleConnections
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true, MaxConnsPerHost: 1}
	return &http.Client{Transport: transport}, transport.CloseIdleConnections
}

func parseTLSVersion(protocol, value string) (uint16, error) {
	if protocol == "http" && value != "auto" {
		return 0, errors.New("plain HTTP does not use a TLS version")
	}
	switch value {
	case "auto":
		return 0, nil
	case "1.2":
		if protocol == "h3" {
			return 0, errors.New("HTTP/3 requires TLS 1.3")
		}
		return tls.VersionTLS12, nil
	case "1.3":
		return tls.VersionTLS13, nil
	default:
		return 0, fmt.Errorf("unsupported TLS version %q", value)
	}
}

func tlsVersionName(version uint16) string {
	switch version {
	case 0:
		return "auto"
	case tls.VersionTLS12:
		return "1.2"
	case tls.VersionTLS13:
		return "1.3"
	default:
		return fmt.Sprintf("0x%04x", version)
	}
}

func recordValidationError(result *workerResult, err error) {
	result.validationErrors++
	if result.firstError == "" {
		result.firstError = err.Error()
	}
}

func recordIOError(result *workerResult, err error) {
	result.ioErrors++
	if result.firstError == "" {
		result.firstError = err.Error()
	}
}

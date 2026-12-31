// Command message-loadgen validates KPro message echoes over UDP, KCP, or
// QUIC. It is a correctness-oriented cross-host diagnostic, not a production
// capacity tool.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"github.com/saramand9/kpro/benchmark/internal/accuracy"
	"github.com/saramand9/kpro/codec"
	"github.com/saramand9/kpro/core"
	kprokcp "github.com/saramand9/kpro/transport/kcp"
	kproquic "github.com/saramand9/kpro/transport/quic"
	kcpgo "github.com/xtaci/kcp-go"
)

const (
	echoMessageID  = uint32(100)
	maxPayloadSize = 64 * 1024
	maxPacketSize  = maxPayloadSize + 20
)

type messagePeer interface {
	SetDeadline(time.Time) error
	Send(core.Message) error
	Receive() (core.Message, error)
	Close() error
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
	protocol := flag.String("protocol", "udp", "protocol: udp, kcp, or quic")
	addr := flag.String("addr", "127.0.0.1:8089", "server address")
	clients := flag.Int("clients", 16, "protocol-native clients")
	payloadSize := flag.Int("payload", 64, "binary payload bytes")
	duration := flag.Duration("duration", 10*time.Second, "measurement duration")
	flag.Parse()
	if (*protocol != "udp" && *protocol != "kcp" && *protocol != "quic") || *addr == "" || *clients < 1 || *clients > 256 || *payloadSize < 1 || *payloadSize > maxPayloadSize || *duration <= 0 {
		fmt.Fprintln(os.Stderr, "invalid protocol, addr, clients, payload, or duration")
		os.Exit(2)
	}

	peers := make([]messagePeer, 0, *clients)
	for clientID := range *clients {
		connectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		peer, err := dialPeer(connectCtx, *protocol, *addr)
		cancel()
		if err != nil {
			closePeers(peers)
			fmt.Fprintf(os.Stderr, "dial client %d: %v\n", clientID, err)
			os.Exit(2)
		}
		peers = append(peers, peer)
	}
	defer closePeers(peers)

	results := make([]workerResult, *clients)
	start := make(chan struct{})
	var window runWindow
	var workers sync.WaitGroup
	workers.Add(*clients)
	for clientID, peer := range peers {
		go runWorker(peer, clientID, *clients, *payloadSize, &window, start, &workers, &results[clientID])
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
	fmt.Printf("protocol=%s clients=%d payload=%d duration_s=%.3f completed=%d throughput_msg_s=%.0f validation_errors=%d io_errors=%d timeouts=%d\n",
		*protocol, *clients, *payloadSize, duration.Seconds(), completed, float64(completed)/duration.Seconds(), validationErrors, ioErrors, timeouts)
	if firstError != "" {
		fmt.Fprintf(os.Stderr, "first_error=%q\n", firstError)
	}
	if completed == 0 || validationErrors != 0 || ioErrors != 0 {
		os.Exit(1)
	}
}

func runWorker(peer messagePeer, clientID, clients, payloadSize int, window *runWindow, start <-chan struct{}, workers *sync.WaitGroup, result *workerResult) {
	defer workers.Done()
	<-start
	deadline := window.deadline
	if err := peer.SetDeadline(deadline); err != nil {
		recordIOError(result, err)
		return
	}
	sequence := uint64(clientID + 1)
	stride := uint64(clients)
	for time.Now().Before(deadline) {
		currentSequence := sequence
		sequence += stride
		request := core.Message{
			ID:   echoMessageID,
			Seq:  currentSequence,
			Data: accuracy.Payload(clientID, currentSequence, payloadSize),
		}
		if err := peer.Send(request); err != nil {
			if isDeadline(err, deadline) {
				result.timeouts++
				return
			}
			recordIOError(result, err)
			return
		}
		response, err := peer.Receive()
		if err != nil {
			if isDeadline(err, deadline) {
				result.timeouts++
				return
			}
			recordIOError(result, err)
			return
		}
		if response.ID != echoMessageID || response.Seq != currentSequence {
			recordValidationError(result, fmt.Errorf("response ID/sequence = %d/%d, want %d/%d", response.ID, response.Seq, echoMessageID, currentSequence))
			return
		}
		if err := accuracy.Validate(response.Data, clientID, currentSequence, payloadSize); err != nil {
			recordValidationError(result, err)
			return
		}
		result.completed++
	}
}

func dialPeer(ctx context.Context, protocol, addr string) (messagePeer, error) {
	switch protocol {
	case "udp":
		connection, err := (&net.Dialer{}).DialContext(ctx, "udp", addr)
		if err != nil {
			return nil, err
		}
		return &udpPeer{connection: connection, codec: codec.KProV1()}, nil
	case "kcp":
		connection, err := kcpgo.DialWithOptions(addr, nil, 0, 0)
		if err != nil {
			return nil, err
		}
		connection.SetStreamMode(true)
		connection.SetNoDelay(kprokcp.DefaultNoDelay, kprokcp.DefaultInterval, kprokcp.DefaultResend, kprokcp.DefaultNoCongestion)
		connection.SetWindowSize(kprokcp.DefaultSendWindow, kprokcp.DefaultReceiveWindow)
		_ = connection.SetMtu(kprokcp.DefaultMTU)
		return &streamPeer{connection: connection, codec: codec.KProV1()}, nil
	case "quic":
		tlsConfig := &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true, // #nosec G402 -- diagnostic connects only to an explicitly selected self-signed test endpoint.
			NextProtos:         []string{kproquic.DefaultALPN},
		}
		connection, err := quicgo.DialAddr(ctx, addr, tlsConfig, &quicgo.Config{HandshakeIdleTimeout: 5 * time.Second, MaxIdleTimeout: 30 * time.Second})
		if err != nil {
			return nil, err
		}
		stream, err := connection.OpenStreamSync(ctx)
		if err != nil {
			_ = connection.CloseWithError(0, "stream open failed")
			return nil, err
		}
		return &quicPeer{connection: connection, streamPeer: streamPeer{connection: stream, codec: codec.KProV1()}}, nil
	default:
		return nil, fmt.Errorf("unsupported protocol %q", protocol)
	}
}

type udpPeer struct {
	connection net.Conn
	codec      codec.PacketCodec
}

func (p *udpPeer) SetDeadline(deadline time.Time) error { return p.connection.SetDeadline(deadline) }

func (p *udpPeer) Send(message core.Message) error {
	packet, err := p.codec.EncodePacket(message)
	if err != nil {
		return err
	}
	written, err := p.connection.Write(packet)
	if err == nil && written != len(packet) {
		return io.ErrShortWrite
	}
	return err
}

func (p *udpPeer) Receive() (core.Message, error) {
	buffer := make([]byte, maxPacketSize)
	read, err := p.connection.Read(buffer)
	if err != nil {
		return core.Message{}, err
	}
	return p.codec.DecodePacket(buffer[:read])
}

func (p *udpPeer) Close() error { return p.connection.Close() }

type deadlineStream interface {
	io.Reader
	io.Writer
	io.Closer
	SetDeadline(time.Time) error
}

type streamPeer struct {
	connection deadlineStream
	codec      codec.StreamCodec
}

func (p *streamPeer) SetDeadline(deadline time.Time) error { return p.connection.SetDeadline(deadline) }

func (p *streamPeer) Send(message core.Message) error {
	encoded, err := p.codec.Encode(message)
	if err != nil {
		return err
	}
	for len(encoded) > 0 {
		written, err := p.connection.Write(encoded)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrNoProgress
		}
		encoded = encoded[written:]
	}
	return nil
}

func (p *streamPeer) Receive() (core.Message, error) {
	decoded, err := p.codec.Read(p.connection, maxPacketSize)
	if err != nil {
		return core.Message{}, err
	}
	decoded.Message.Data = append([]byte(nil), decoded.Message.Data...)
	return decoded.Message, nil
}

func (p *streamPeer) Close() error { return p.connection.Close() }

type quicPeer struct {
	connection *quicgo.Conn
	streamPeer
}

func (p *quicPeer) Close() error {
	return errors.Join(p.streamPeer.Close(), p.connection.CloseWithError(0, "accuracy complete"))
}

func isDeadline(err error, deadline time.Time) bool {
	var networkError net.Error
	return !time.Now().Before(deadline) || errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &networkError) && networkError.Timeout())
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

func closePeers(peers []messagePeer) {
	for _, peer := range peers {
		_ = peer.Close()
	}
}

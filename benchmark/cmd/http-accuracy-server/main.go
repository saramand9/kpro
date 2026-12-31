package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/saramand9/kpro/server"
	http3x "github.com/saramand9/kpro/transport/http3"
	"github.com/saramand9/kpro/transport/httpx"
)

func main() {
	protocol := flag.String("protocol", "h2", "protocol: http, stdlib, https, h2, or h3")
	addr := flag.String("addr", "127.0.0.1:18442", "listen address")
	flag.Parse()
	if *protocol == "stdlib" {
		runStdlibServer(*addr)
		return
	}

	certFile, keyFile, cleanup, err := selfSignedCertificate()
	if err != nil {
		log.Fatal(err)
	}
	defer cleanup()

	app := server.New(server.Config{Name: "http-accuracy"})
	switch *protocol {
	case "http":
		endpoint := httpx.New(httpx.Config{Addr: *addr, MaxBodyBytes: 1 << 20})
		endpoint.Post("/echo", func(ctx *httpx.Context) error {
			body, err := ctx.Body()
			if err != nil {
				return err
			}
			return ctx.Bytes(200, "application/octet-stream", body)
		})
		app.MountRunner(endpoint)
	case "https", "h2":
		endpoint := httpx.New(httpx.Config{Addr: *addr, TLS: true, CertFile: certFile, KeyFile: keyFile, MaxBodyBytes: 1 << 20})
		endpoint.Post("/echo", func(ctx *httpx.Context) error {
			body, err := ctx.Body()
			if err != nil {
				return err
			}
			return ctx.Bytes(200, "application/octet-stream", body)
		})
		app.MountRunner(endpoint)
	case "h3":
		endpoint := http3x.New(http3x.Config{Addr: *addr, CertFile: certFile, KeyFile: keyFile, MaxBodyBytes: 1 << 20})
		endpoint.Post("/echo", func(ctx *http3x.Context) error {
			body, err := ctx.Body()
			if err != nil {
				return err
			}
			return ctx.Bytes(200, "application/octet-stream", body)
		})
		app.MountRunner(endpoint)
	default:
		log.Fatalf("unsupported protocol %q", *protocol)
	}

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

	log.Printf("HTTP accuracy server protocol=%s addr=%s", *protocol, *addr)
	if err := app.ListenAndServe(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func runStdlibServer(addr string) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /echo", func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(io.LimitReader(request.Body, (1<<20)+1))
		if err != nil || len(body) > 1<<20 {
			http.Error(writer, "invalid body", http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "application/octet-stream")
		writer.Header().Set("Content-Length", strconv.Itoa(len(body)))
		writer.Header().Set("X-Content-Type-Options", "nosniff")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write(body)
	})
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	go func() {
		<-signalCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	log.Printf("stdlib HTTP accuracy server addr=%s", addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func selfSignedCertificate() (string, string, func(), error) {
	directory, err := os.MkdirTemp("", "kpro-http-accuracy-*")
	if err != nil {
		return "", "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(directory) }
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		cleanup()
		return "", "", nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		cleanup()
		return "", "", nil, err
	}
	template := x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "kpro-accuracy"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &privateKey.PublicKey, privateKey)
	if err != nil {
		cleanup()
		return "", "", nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(privateKey)
	if err != nil {
		cleanup()
		return "", "", nil, err
	}
	certFile := filepath.Join(directory, "cert.pem")
	keyFile := filepath.Join(directory, "key.pem")
	if err := writePEM(certFile, 0600, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
		cleanup()
		return "", "", nil, err
	}
	if err := writePEM(keyFile, 0600, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}); err != nil {
		cleanup()
		return "", "", nil, err
	}
	return certFile, keyFile, cleanup, nil
}

func writePEM(path string, permission os.FileMode, block *pem.Block) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, permission) // #nosec G304 -- path is generated inside an application-owned temporary directory.
	if err != nil {
		return err
	}
	if err := pem.Encode(file, block); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	return nil
}

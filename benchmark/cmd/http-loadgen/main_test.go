package main

import (
	"crypto/tls"
	"testing"
)

func TestParseTLSVersion(t *testing.T) {
	tests := []struct {
		protocol string
		value    string
		want     uint16
		wantErr  bool
	}{
		{protocol: "http", value: "auto"},
		{protocol: "http", value: "1.2", wantErr: true},
		{protocol: "https", value: "auto"},
		{protocol: "https", value: "1.2", want: tls.VersionTLS12},
		{protocol: "h2", value: "1.3", want: tls.VersionTLS13},
		{protocol: "h3", value: "1.3", want: tls.VersionTLS13},
		{protocol: "h3", value: "1.2", wantErr: true},
		{protocol: "h2", value: "1.1", wantErr: true},
	}
	for _, test := range tests {
		got, err := parseTLSVersion(test.protocol, test.value)
		if (err != nil) != test.wantErr {
			t.Fatalf("parseTLSVersion(%q, %q) error = %v, wantErr %t", test.protocol, test.value, err, test.wantErr)
		}
		if got != test.want {
			t.Fatalf("parseTLSVersion(%q, %q) = %x, want %x", test.protocol, test.value, got, test.want)
		}
	}
}

func TestTLSVersionName(t *testing.T) {
	if got := tlsVersionName(tls.VersionTLS12); got != "1.2" {
		t.Fatalf("TLS 1.2 name = %q", got)
	}
	if got := tlsVersionName(tls.VersionTLS13); got != "1.3" {
		t.Fatalf("TLS 1.3 name = %q", got)
	}
}

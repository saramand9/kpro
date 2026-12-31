package main

import (
	"crypto/sha256"
	"testing"
)

func TestClientStreamSummaryRejectsCountAndDigestMismatch(t *testing.T) {
	digest := sha256.Sum256([]byte("payload"))
	summary := encodeClientStreamSummary(3, digest[:])
	if err := validateClientStreamSummary(summary, 3, digest[:]); err != nil {
		t.Fatalf("valid summary: %v", err)
	}
	if err := validateClientStreamSummary(summary, 4, digest[:]); err == nil {
		t.Fatal("summary accepted a different message count")
	}
	otherDigest := sha256.Sum256([]byte("other"))
	if err := validateClientStreamSummary(summary, 3, otherDigest[:]); err == nil {
		t.Fatal("summary accepted a different digest")
	}
	if err := validateClientStreamSummary(summary[:len(summary)-1], 3, digest[:]); err == nil {
		t.Fatal("summary accepted a truncated encoding")
	}
}

func TestServerStreamRequestRoundTripAndBounds(t *testing.T) {
	payload := []byte{1, 2, 3}
	count, gotPayload, err := decodeServerStreamRequest(encodeServerStreamRequest(8, payload))
	if err != nil {
		t.Fatal(err)
	}
	if count != 8 || string(gotPayload) != string(payload) {
		t.Fatalf("decoded count=%d payload=%v", count, gotPayload)
	}
	if _, _, err := decodeServerStreamRequest(encodeServerStreamRequest(0, payload)); err == nil {
		t.Fatal("request accepted zero responses")
	}
	if _, _, err := decodeServerStreamRequest(encodeServerStreamRequest(maxMessagesPerStream+1, payload)); err == nil {
		t.Fatal("request accepted too many responses")
	}
	if _, _, err := decodeServerStreamRequest([]byte{0, 0, 0, 1}); err == nil {
		t.Fatal("request accepted a missing payload")
	}
	if _, _, err := decodeServerStreamRequest(encodeServerStreamRequest(1, make([]byte, maxPayloadSize+1))); err == nil {
		t.Fatal("request accepted an oversized payload")
	}
}

func TestServerStreamResponsePreservesIndexAndPayload(t *testing.T) {
	payload := []byte{9, 8, 7}
	index, gotPayload, err := decodeServerStreamResponse(encodeServerStreamResponse(17, payload))
	if err != nil {
		t.Fatal(err)
	}
	if index != 17 || string(gotPayload) != string(payload) {
		t.Fatalf("decoded index=%d payload=%v", index, gotPayload)
	}
	if _, _, err := decodeServerStreamResponse([]byte{0, 1, 2}); err == nil {
		t.Fatal("response accepted a truncated index")
	}
}

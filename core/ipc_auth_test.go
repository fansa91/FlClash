//go:build !cgo && !android

package core

import (
	"bytes"
	"crypto/hmac"
	"net"
	"strings"
	"testing"
)

func TestReadSessionToken(t *testing.T) {
	token, err := readSessionToken(strings.NewReader("abc-123\r\n"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if token != "abc-123" {
		t.Fatalf("got %q, want %q", token, "abc-123")
	}

	if _, err := readSessionToken(strings.NewReader("  \n")); err == nil {
		t.Fatal("expected error for empty token")
	}
}

func TestPerformIPCHandshake(t *testing.T) {
	const token = "session-token-xyz"
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	done := make(chan error, 1)
	go func() {
		done <- performIPCHandshake(client, token)
	}()

	// Host side mirroring lib/core/desktop/ipc_auth.dart
	initiatorNonce, err := readFrame(server)
	if err != nil {
		t.Fatalf("read initiator nonce: %v", err)
	}
	if len(initiatorNonce) != ipcNonceLength {
		t.Fatalf("unexpected nonce length: %d", len(initiatorNonce))
	}

	responderNonce := bytes.Repeat([]byte{0x42}, ipcNonceLength)
	responderProof := ipcProof(token, ipcResponderRole, initiatorNonce, responderNonce)
	reply := append(append([]byte{}, responderNonce...), responderProof...)
	if _, err := writeFrame(server, reply); err != nil {
		t.Fatalf("write responder reply: %v", err)
	}

	initiatorProof, err := readFrame(server)
	if err != nil {
		t.Fatalf("read initiator proof: %v", err)
	}
	expected := ipcProof(token, ipcInitiatorRole, initiatorNonce, responderNonce)
	if !hmac.Equal(initiatorProof, expected) {
		t.Fatalf("initiator proof mismatch")
	}

	if err := <-done; err != nil {
		t.Fatalf("handshake failed: %v", err)
	}
}

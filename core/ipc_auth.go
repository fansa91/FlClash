//go:build !android

package core

import (
	"bufio"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	ipcNonceLength   = 16
	ipcProofLength   = 32
	ipcAuthLabel     = "concord-ipc/1"
	ipcInitiatorRole = 1
	ipcResponderRole = 2
)

func readSessionToken(r io.Reader) (string, error) {
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", fmt.Errorf("read IPC session token: %w", err)
	}
	token := strings.TrimSpace(line)
	if token == "" {
		return "", errors.New("empty IPC session token")
	}
	return token, nil
}

func ipcProof(token string, role byte, initiator, responder []byte) []byte {
	mac := hmac.New(sha256.New, []byte(token))
	mac.Write([]byte(ipcAuthLabel))
	mac.Write([]byte{role})
	mac.Write(initiator)
	mac.Write(responder)
	return mac.Sum(nil)
}

// performIPCHandshake implements the initiator side of lib/core/desktop/ipc_auth.dart.
func performIPCHandshake(rw io.ReadWriter, token string) error {
	initiatorNonce := make([]byte, ipcNonceLength)
	if _, err := io.ReadFull(rand.Reader, initiatorNonce); err != nil {
		return fmt.Errorf("generate IPC nonce: %w", err)
	}
	if _, err := writeFrame(rw, initiatorNonce); err != nil {
		return fmt.Errorf("send IPC nonce: %w", err)
	}

	reply, err := readFrame(rw)
	if err != nil {
		return fmt.Errorf("read IPC handshake reply: %w", err)
	}
	if len(reply) != ipcNonceLength+ipcProofLength {
		return fmt.Errorf("malformed IPC handshake reply: got %d bytes", len(reply))
	}

	responderNonce := reply[:ipcNonceLength]
	responderProof := reply[ipcNonceLength:]
	expectedResponder := ipcProof(token, ipcResponderRole, initiatorNonce, responderNonce)
	if !hmac.Equal(expectedResponder, responderProof) {
		return errors.New("IPC host failed session token proof")
	}

	initiatorProof := ipcProof(token, ipcInitiatorRole, initiatorNonce, responderNonce)
	if _, err := writeFrame(rw, initiatorProof); err != nil {
		return fmt.Errorf("send IPC proof: %w", err)
	}
	return nil
}

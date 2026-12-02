package fuse

import (
	"syscall"
	"testing"
)

func TestForgetDoesNotKeepItsMessage(t *testing.T) {
	m := getMessage(nil)
	h := m.detachedHeader()
	if h.msg != nil {
		t.Fatal("the header of a forget still refers to its message")
	}
	// The message is back in the pool already; Respond must not put it there again.
	(&ForgetRequest{Header: h}).Respond()
	(&BatchForgetRequest{Header: h}).Respond()
	// The server answers a forget of an unknown node, or one whose handler
	// panicked, with an error.
	(&ForgetRequest{Header: h}).RespondError(syscall.ESTALE)
	(&BatchForgetRequest{Header: h}).RespondError(syscall.ESTALE)
}

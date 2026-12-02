package fuse

import "testing"

func TestForgetDoesNotKeepItsMessage(t *testing.T) {
	m := getMessage(nil)
	h := m.detachedHeader()
	if h.msg != nil {
		t.Fatal("the header of a forget still refers to its message")
	}
	// The message is back in the pool already; Respond must not put it there again.
	(&ForgetRequest{Header: h}).Respond()
	(&BatchForgetRequest{Header: h}).Respond()
}

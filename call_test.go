package rpc

import (
	"context"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
)

type unexportedReply struct {
	Value string
}

func TestNewCallRejectsUnexportedReply(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for unexported reply type, got nil")
		}
		msg, ok := r.(string)
		if !ok || !strings.Contains(msg, "reply argument is not exported or builtin") {
			t.Fatalf("unexpected panic message: %v", r)
		}
	}()
	newCall(context.Background(), peer.ID(""), "Svc", "Method", struct{}{}, &unexportedReply{}, make(chan *Call, 1))
}

func TestNewCallRejectsNilReply(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for nil reply, got nil")
		}
		msg, ok := r.(string)
		if !ok || !strings.Contains(msg, "reply type must be a pointer to a type") {
			t.Fatalf("unexpected panic message: %v", r)
		}
	}()
	newCall(context.Background(), peer.ID(""), "Svc", "Method", struct{}{}, nil, make(chan *Call, 1))
}

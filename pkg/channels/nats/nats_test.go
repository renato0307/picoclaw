package nats

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	natspkg "github.com/nats-io/nats.go"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
)

// drainInbound reads one inbound message from the bus with a short timeout.
// Returns (msg, true) if a message was received, or (zero, false) on timeout.
func drainInbound(b *bus.MessageBus) (bus.InboundMessage, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	select {
	case msg, ok := <-b.InboundChan():
		if !ok {
			return bus.InboundMessage{}, false
		}
		return msg, true
	case <-ctx.Done():
		return bus.InboundMessage{}, false
	}
}

func TestNewNATSChannel(t *testing.T) {
	msgBus := bus.NewMessageBus()

	t.Run("missing URL", func(t *testing.T) {
		cfg := config.NATSConfig{SubscribeSubject: "picoclaw.in"}
		_, err := NewNATSChannel(cfg, msgBus)
		if err == nil {
			t.Error("expected error for missing URL, got nil")
		}
	})

	t.Run("missing subscribe_subject", func(t *testing.T) {
		cfg := config.NATSConfig{URL: "nats://localhost:4222"}
		_, err := NewNATSChannel(cfg, msgBus)
		if err == nil {
			t.Error("expected error for missing subscribe_subject, got nil")
		}
	})

	t.Run("valid config", func(t *testing.T) {
		cfg := config.NATSConfig{
			URL:              "nats://localhost:4222",
			SubscribeSubject: "picoclaw.in",
		}
		ch, err := NewNATSChannel(cfg, msgBus)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ch.Name() != "nats" {
			t.Errorf("Name() = %q, want %q", ch.Name(), "nats")
		}
		if ch.IsRunning() {
			t.Error("new channel should not be running")
		}
	})
}

func TestHandleMessageChatIDDefaulting(t *testing.T) {
	msgBus := bus.NewMessageBus()
	cfg := config.NATSConfig{
		URL:              "nats://localhost:4222",
		SubscribeSubject: "picoclaw.in",
	}
	ch, err := NewNATSChannel(cfg, msgBus)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ch.ctx = context.Background()

	tests := []struct {
		name       string
		payload    inboundPayload
		wantChatID string
	}{
		{
			name:       "explicit chat_id",
			payload:    inboundPayload{Content: "hello", ChatID: "room-1", SenderID: "user-1"},
			wantChatID: "room-1",
		},
		{
			name:       "chat_id from sender_id",
			payload:    inboundPayload{Content: "hello", SenderID: "user-2"},
			wantChatID: "user-2",
		},
		{
			name:       "chat_id defaults to 'default'",
			payload:    inboundPayload{Content: "hello"},
			wantChatID: "default",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, _ := json.Marshal(tt.payload)
			ch.handleMessage(&natspkg.Msg{Data: data})

			msg, ok := drainInbound(msgBus)
			if !ok {
				t.Fatal("expected a message to be published")
			}
			if msg.ChatID != tt.wantChatID {
				t.Errorf("ChatID = %q, want %q", msg.ChatID, tt.wantChatID)
			}
		})
	}
}

func TestHandleMessageAllowFrom(t *testing.T) {
	msgBus := bus.NewMessageBus()
	cfg := config.NATSConfig{
		URL:              "nats://localhost:4222",
		SubscribeSubject: "picoclaw.in",
		AllowFrom:        config.FlexibleStringSlice{"nats:allowed-user"},
	}
	ch, err := NewNATSChannel(cfg, msgBus)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ch.ctx = context.Background()

	t.Run("allowed sender", func(t *testing.T) {
		payload := inboundPayload{Content: "hello", SenderID: "allowed-user"}
		data, _ := json.Marshal(payload)
		ch.handleMessage(&natspkg.Msg{Data: data})

		_, ok := drainInbound(msgBus)
		if !ok {
			t.Error("expected message from allowed sender to be published")
		}
	})

	t.Run("blocked sender", func(t *testing.T) {
		payload := inboundPayload{Content: "hello", SenderID: "blocked-user"}
		data, _ := json.Marshal(payload)
		ch.handleMessage(&natspkg.Msg{Data: data})

		_, ok := drainInbound(msgBus)
		if ok {
			t.Error("expected no message from blocked sender")
		}
	})
}

func TestHandleMessageEmptyContent(t *testing.T) {
	msgBus := bus.NewMessageBus()
	cfg := config.NATSConfig{
		URL:              "nats://localhost:4222",
		SubscribeSubject: "picoclaw.in",
	}
	ch, err := NewNATSChannel(cfg, msgBus)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ch.ctx = context.Background()

	payload := inboundPayload{Content: "   ", SenderID: "user-1"}
	data, _ := json.Marshal(payload)
	ch.handleMessage(&natspkg.Msg{Data: data})

	_, ok := drainInbound(msgBus)
	if ok {
		t.Error("expected no message for empty content")
	}
}

func TestHandleMessageStoresReplySubject(t *testing.T) {
	msgBus := bus.NewMessageBus()
	cfg := config.NATSConfig{
		URL:              "nats://localhost:4222",
		SubscribeSubject: "picoclaw.in",
	}
	ch, err := NewNATSChannel(cfg, msgBus)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ch.ctx = context.Background()

	payload := inboundPayload{Content: "hello", ChatID: "chat-1"}
	data, _ := json.Marshal(payload)
	ch.handleMessage(&natspkg.Msg{Data: data, Reply: "_INBOX.test"})

	// Drain the bus so we don't block.
	drainInbound(msgBus)

	// Reply subject should be stored.
	val, ok := ch.replySubjects.Load("chat-1")
	if !ok {
		t.Fatal("reply subject should be stored")
	}
	if val.(string) != "_INBOX.test" {
		t.Errorf("stored reply subject = %q, want %q", val.(string), "_INBOX.test")
	}
}

func TestSendReplySubjectDeletedAfterUse(t *testing.T) {
	msgBus := bus.NewMessageBus()
	cfg := config.NATSConfig{
		URL:              "nats://localhost:4222",
		SubscribeSubject: "picoclaw.in",
	}
	ch, err := NewNATSChannel(cfg, msgBus)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Pre-load a reply subject.
	ch.replySubjects.Store("chat-1", "_INBOX.test")

	// Simulate the LoadAndDelete that Send() performs.
	_, ok := ch.replySubjects.LoadAndDelete("chat-1")
	if !ok {
		t.Fatal("reply subject should exist before deletion")
	}

	// After deletion it should be gone.
	if _, ok := ch.replySubjects.Load("chat-1"); ok {
		t.Error("reply subject should be absent after deletion")
	}
}

func TestSendNotRunning(t *testing.T) {
	msgBus := bus.NewMessageBus()
	cfg := config.NATSConfig{
		URL:              "nats://localhost:4222",
		SubscribeSubject: "picoclaw.in",
	}
	ch, err := NewNATSChannel(cfg, msgBus)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	err = ch.Send(context.Background(), bus.OutboundMessage{
		Channel: "nats",
		ChatID:  "chat-1",
		Content: "hello",
	})
	if err == nil {
		t.Error("expected ErrNotRunning, got nil")
	}
}

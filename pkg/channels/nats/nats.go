package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/channels"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/logger"
)

// inboundPayload is the JSON structure received on the subscribe subject.
type inboundPayload struct {
	Content    string `json:"content"`
	ChatID     string `json:"chat_id"`
	SenderID   string `json:"sender_id"`
	SenderName string `json:"sender_name"`
}

// outboundPayload is the JSON structure published in response.
type outboundPayload struct {
	ChatID  string `json:"chat_id"`
	Content string `json:"content"`
}

// NATSChannel implements the Channel interface for NATS messaging.
type NATSChannel struct {
	*channels.BaseChannel
	config        config.NATSConfig
	nc            *nats.Conn
	sub           *nats.Subscription
	replySubjects sync.Map // chat_id -> reply subject (ephemeral)
	ctx           context.Context
	cancel        context.CancelFunc
}

// NewNATSChannel creates a new NATS channel.
func NewNATSChannel(cfg config.NATSConfig, messageBus *bus.MessageBus) (*NATSChannel, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("nats url is required")
	}
	if cfg.SubscribeSubject == "" {
		return nil, fmt.Errorf("nats subscribe_subject is required")
	}

	base := channels.NewBaseChannel("nats", cfg, messageBus, cfg.AllowFrom,
		channels.WithMaxMessageLength(1<<20), // 1 MB — no practical limit for NATS
		channels.WithGroupTrigger(cfg.GroupTrigger),
		channels.WithReasoningChannelID(cfg.ReasoningChannelID),
	)

	return &NATSChannel{
		BaseChannel: base,
		config:      cfg,
	}, nil
}

// Start connects to the NATS server and begins listening.
func (c *NATSChannel) Start(ctx context.Context) error {
	logger.InfoC("nats", "Starting NATS channel")
	c.ctx, c.cancel = context.WithCancel(ctx)

	opts := []nats.Option{
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				logger.WarnCF("nats", "Disconnected", map[string]any{"error": err.Error()})
			}
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			logger.InfoC("nats", "Reconnected to NATS server")
		}),
	}

	// Auth: credentials file takes priority, then token, then username/password.
	if c.config.CredentialsFile != "" {
		opts = append(opts, nats.UserCredentials(c.config.CredentialsFile))
	} else if c.config.Token != "" {
		opts = append(opts, nats.Token(c.config.Token))
	} else if c.config.Username != "" {
		opts = append(opts, nats.UserInfo(c.config.Username, c.config.Password))
	}

	nc, err := nats.Connect(c.config.URL, opts...)
	if err != nil {
		return fmt.Errorf("nats connect failed: %w", err)
	}
	c.nc = nc

	var sub *nats.Subscription
	if c.config.QueueGroup != "" {
		sub, err = nc.QueueSubscribe(c.config.SubscribeSubject, c.config.QueueGroup, c.handleMessage)
	} else {
		sub, err = nc.Subscribe(c.config.SubscribeSubject, c.handleMessage)
	}
	if err != nil {
		nc.Close()
		return fmt.Errorf("nats subscribe failed: %w", err)
	}
	c.sub = sub

	c.SetRunning(true)
	logger.InfoCF("nats", "NATS channel started", map[string]any{
		"url":     c.config.URL,
		"subject": c.config.SubscribeSubject,
	})
	return nil
}

// Stop disconnects from the NATS server.
func (c *NATSChannel) Stop(ctx context.Context) error {
	logger.InfoC("nats", "Stopping NATS channel")
	c.SetRunning(false)

	if c.sub != nil {
		if err := c.sub.Unsubscribe(); err != nil {
			logger.WarnCF("nats", "Error unsubscribing", map[string]any{"error": err.Error()})
		}
	}
	if c.nc != nil {
		// Drain flushes pending messages before closing.
		if err := c.nc.Drain(); err != nil {
			logger.WarnCF("nats", "Error draining connection", map[string]any{"error": err.Error()})
		}
	}
	if c.cancel != nil {
		c.cancel()
	}

	logger.InfoC("nats", "NATS channel stopped")
	return nil
}

// Send publishes a response to the appropriate NATS subject.
func (c *NATSChannel) Send(ctx context.Context, msg bus.OutboundMessage) error {
	if !c.IsRunning() {
		return channels.ErrNotRunning
	}

	if strings.TrimSpace(msg.Content) == "" {
		return nil
	}

	payload := outboundPayload{
		ChatID:  msg.ChatID,
		Content: msg.Content,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("nats marshal response: %w", err)
	}

	// Reply routing: ephemeral reply subject > configured publish_subject > drop.
	if replySubj, ok := c.replySubjects.LoadAndDelete(msg.ChatID); ok {
		subject := replySubj.(string)
		if pubErr := c.nc.Publish(subject, data); pubErr != nil {
			return fmt.Errorf("nats publish reply: %w", pubErr)
		}
		logger.DebugCF("nats", "Response sent via reply subject", map[string]any{
			"subject": subject,
			"chat_id": msg.ChatID,
		})
		return nil
	}

	if c.config.PublishSubject != "" {
		if pubErr := c.nc.Publish(c.config.PublishSubject, data); pubErr != nil {
			return fmt.Errorf("nats publish: %w", pubErr)
		}
		logger.DebugCF("nats", "Response sent", map[string]any{
			"subject": c.config.PublishSubject,
			"chat_id": msg.ChatID,
		})
		return nil
	}

	logger.WarnCF("nats", "No reply subject or publish_subject configured, dropping response", map[string]any{
		"chat_id": msg.ChatID,
	})
	return nil
}

// handleMessage is the NATS message handler called for each inbound message.
func (c *NATSChannel) handleMessage(msg *nats.Msg) {
	var payload inboundPayload
	if err := json.Unmarshal(msg.Data, &payload); err != nil {
		logger.WarnCF("nats", "Failed to unmarshal inbound message", map[string]any{
			"error": err.Error(),
		})
		return
	}

	if strings.TrimSpace(payload.Content) == "" {
		return
	}

	// Derive chat_id: explicit > sender_id > "default"
	chatID := payload.ChatID
	if chatID == "" {
		chatID = payload.SenderID
	}
	if chatID == "" {
		chatID = "default"
	}

	// Store the reply subject for request/reply pattern.
	if msg.Reply != "" {
		c.replySubjects.Store(chatID, msg.Reply)
	}

	senderID := payload.SenderID
	if senderID == "" {
		senderID = chatID
	}

	sender := bus.SenderInfo{
		Platform:    "nats",
		PlatformID:  senderID,
		CanonicalID: "nats:" + senderID,
		DisplayName: payload.SenderName,
	}

	c.HandleMessage(
		c.ctx,
		bus.Peer{Kind: "direct", ID: chatID},
		"", // no platform message ID
		senderID,
		chatID,
		payload.Content,
		nil,
		nil,
		sender,
	)
}

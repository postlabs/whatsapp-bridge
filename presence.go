package main

import (
	"context"
	"encoding/json"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// typing/paused require chat; available/unavailable are global and ignore it.
func (s *session) opSetPresence(rawArgs json.RawMessage) (any, *rpcErr) {
	var a struct {
		State string `json:"state"`
		Chat  string `json:"chat"`
	}
	if err := json.Unmarshal(rawArgs, &a); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()

	switch a.State {
	case "available":
		if err := s.client.SendPresence(ctx, types.PresenceAvailable); err != nil {
			return nil, &rpcErr{Code: "PRESENCE", Message: err.Error()}
		}
	case "unavailable":
		if err := s.client.SendPresence(ctx, types.PresenceUnavailable); err != nil {
			return nil, &rpcErr{Code: "PRESENCE", Message: err.Error()}
		}
	case "typing", "paused":
		if a.Chat == "" {
			return nil, &rpcErr{Code: "BAD_ARGS", Message: "chat required for typing/paused"}
		}
		chat, err := types.ParseJID(a.Chat)
		if err != nil {
			return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
		}
		cp := types.ChatPresenceComposing
		if a.State == "paused" {
			cp = types.ChatPresencePaused
		}
		if err := s.client.SendChatPresence(ctx, chat, cp, ""); err != nil {
			return nil, &rpcErr{Code: "PRESENCE", Message: err.Error()}
		}
	default:
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "state must be available|unavailable|typing|paused"}
	}
	return map[string]any{}, nil
}

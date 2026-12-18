package main

import (
	"context"
	"encoding/json"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
)

func (s *session) opSetChatPinned(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, perr := chatJIDFromArgs(rawArgs)
	if perr != nil {
		return nil, perr
	}
	var a struct {
		Pinned bool `json:"pinned"`
	}
	_ = json.Unmarshal(rawArgs, &a)
	return s.sendAppState(appstate.BuildPin(jid, a.Pinned))
}

func (s *session) opSetChatArchived(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, perr := chatJIDFromArgs(rawArgs)
	if perr != nil {
		return nil, perr
	}
	var a struct {
		Archived bool `json:"archived"`
	}
	_ = json.Unmarshal(rawArgs, &a)
	return s.sendAppState(appstate.BuildArchive(jid, a.Archived, time.Now(), nil))
}

// `duration_seconds=0 + muted=true` = mute forever; ignored when muted=false.
func (s *session) opSetChatMuted(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, perr := chatJIDFromArgs(rawArgs)
	if perr != nil {
		return nil, perr
	}
	var a struct {
		Muted           bool `json:"muted"`
		DurationSeconds int  `json:"duration_seconds"`
	}
	_ = json.Unmarshal(rawArgs, &a)
	return s.sendAppState(appstate.BuildMute(jid, a.Muted, time.Duration(a.DurationSeconds)*time.Second))
}

func (s *session) opDeleteChat(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, perr := chatJIDFromArgs(rawArgs)
	if perr != nil {
		return nil, perr
	}
	if _, err := s.sendAppState(appstate.BuildDeleteChat(jid, time.Now(), nil, false)); err != nil {
		return nil, err
	}
	bare := jid.ToNonAD().String()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	if tx, err := s.store.db.BeginTx(ctx, nil); err == nil {
		_, _ = tx.ExecContext(ctx, `DELETE FROM pixie_messages WHERE chat_jid = ?`, bare)
		_, _ = tx.ExecContext(ctx, `DELETE FROM pixie_chats WHERE jid = ?`, bare)
		_ = tx.Commit()
	}
	return map[string]any{}, nil
}

func (s *session) sendAppState(patch appstate.PatchInfo) (any, *rpcErr) {
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	if err := s.client.SendAppState(ctx, patch); err != nil {
		return nil, &rpcErr{Code: "APP_STATE", Message: err.Error()}
	}
	return map[string]any{}, nil
}

func chatJIDFromArgs(rawArgs json.RawMessage) (types.JID, *rpcErr) {
	var a struct {
		Chat string `json:"chat"`
	}
	if err := json.Unmarshal(rawArgs, &a); err != nil {
		return types.JID{}, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if a.Chat == "" {
		return types.JID{}, &rpcErr{Code: "BAD_ARGS", Message: "chat required"}
	}
	jid, err := types.ParseJID(a.Chat)
	if err != nil {
		return types.JID{}, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}
	return jid, nil
}

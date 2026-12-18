package main

import (
	"context"
	"encoding/json"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func (s *session) opGetMyProfile() (any, *rpcErr) {
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	if s.device.LID.IsEmpty() {
		return nil, &rpcErr{Code: "NO_LID", Message: "device LID not set yet"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()

	out := profileResp{
		LID:         s.device.LID.ToNonAD().String(),
		DisplayName: s.device.PushName,
	}

	pic, err := s.client.GetProfilePictureInfo(ctx, s.device.LID.ToNonAD(), nil)
	if err == nil && pic != nil {
		out.PictureURL = pic.URL
		out.PictureID = pic.ID
	}

	infos, err := s.client.GetUserInfo(ctx, []types.JID{s.device.LID.ToNonAD()})
	if err == nil {
		for _, ui := range infos {
			out.Status = ui.Status
			break
		}
	}
	return out, nil
}

func (s *session) opSetStatusText(rawArgs json.RawMessage) (any, *rpcErr) {
	var a struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(rawArgs, &a); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	if err := s.client.SetStatusMessage(ctx, a.Text); err != nil {
		return nil, &rpcErr{Code: "SET_STATUS", Message: err.Error()}
	}
	return map[string]any{}, nil
}

// Subscribes to presence events for ref. Updates arrive via the event
// stream; this call only returns the canonical JID we subscribed to.
func (s *session) opGetPresence(rawArgs json.RawMessage) (any, *rpcErr) {
	var a struct {
		Ref string `json:"ref"`
	}
	if err := json.Unmarshal(rawArgs, &a); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if a.Ref == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "ref required"}
	}
	jid, err := types.ParseJID(a.Ref)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	if err := s.client.SubscribePresence(ctx, jid); err != nil {
		return nil, &rpcErr{Code: "SUBSCRIBE_PRESENCE", Message: err.Error()}
	}
	return map[string]any{"subscribed": true, "jid": jid.ToNonAD().String()}, nil
}

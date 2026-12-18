package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

func (s *session) opCreateGroup(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Name    string   `json:"name"`
		Members []string `json:"members"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Name == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "name required"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	parts, perr := parseMembers(args.Members)
	if perr != nil {
		return nil, perr
	}

	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	info, err := s.client.CreateGroup(ctx, whatsmeow.ReqCreateGroup{
		Name:         args.Name,
		Participants: parts,
	})
	if err != nil {
		return nil, &rpcErr{Code: "CREATE_GROUP", Message: err.Error()}
	}
	return groupInfoResp(info), nil
}

func (s *session) opListGroupMembers(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, perr := parseGroupJID(rawArgs)
	if perr != nil {
		return nil, perr
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	info, err := s.client.GetGroupInfo(ctx, jid)
	if err != nil {
		return nil, &rpcErr{Code: "GET_GROUP", Message: err.Error()}
	}
	return groupMembersResp{Members: toGroupMembers(info.Participants)}, nil
}

func (s *session) opUpdateGroupMembers(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Group   string   `json:"group"`
		Action  string   `json:"action"`
		Members []string `json:"members"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	jid, err := types.ParseJID(args.Group)
	if err != nil || jid.Server != types.GroupServer {
		return nil, &rpcErr{Code: "BAD_JID", Message: "group must be a <n>-<n>@g.us JID"}
	}
	action, perr := parseParticipantAction(args.Action)
	if perr != nil {
		return nil, perr
	}
	parts, perr := parseMembers(args.Members)
	if perr != nil {
		return nil, perr
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	updated, err := s.client.UpdateGroupParticipants(ctx, jid, parts, action)
	if err != nil {
		return nil, &rpcErr{Code: "UPDATE_GROUP", Message: err.Error()}
	}
	return groupMembersResp{Members: toGroupMembers(updated)}, nil
}

func (s *session) opUpdateGroupName(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, name, e := parseGroupAndString(rawArgs, "name")
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	if err := s.client.SetGroupName(ctx, jid, name); err != nil {
		return nil, &rpcErr{Code: "SET_GROUP_NAME", Message: err.Error()}
	}
	return map[string]any{}, nil
}

func (s *session) opUpdateGroupTopic(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, topic, e := parseGroupAndString(rawArgs, "topic")
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	if err := s.client.SetGroupTopic(ctx, jid, "", "", topic); err != nil {
		return nil, &rpcErr{Code: "SET_GROUP_TOPIC", Message: err.Error()}
	}
	return map[string]any{}, nil
}

// empty path = remove avatar.
func (s *session) opUpdateGroupAvatar(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, perr := parseGroupJID(rawArgs)
	if perr != nil {
		return nil, perr
	}
	var a struct {
		Path string `json:"path"`
	}
	_ = json.Unmarshal(rawArgs, &a)
	var avatar []byte
	if a.Path != "" {
		data, err := os.ReadFile(a.Path)
		if err != nil {
			return nil, &rpcErr{Code: "READ_FILE", Message: err.Error()}
		}
		avatar = data
	}
	ctx, cancel := context.WithTimeout(s.ctx, 60*time.Second)
	defer cancel()
	hash, err := s.client.SetGroupPhoto(ctx, jid, avatar)
	if err != nil {
		return nil, &rpcErr{Code: "SET_GROUP_PHOTO", Message: err.Error()}
	}
	return map[string]any{"photo_id": hash}, nil
}

func (s *session) opGetInviteLink(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, err := parseGroupJID(rawArgs)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	link, err2 := s.client.GetGroupInviteLink(ctx, jid, false)
	if err2 != nil {
		return nil, &rpcErr{Code: "GET_INVITE_LINK", Message: err2.Error()}
	}
	return inviteLinkResp{URL: link}, nil
}

// rotates the invite link — prior link stops working.
func (s *session) opRevokeInviteLink(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, err := parseGroupJID(rawArgs)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	link, err2 := s.client.GetGroupInviteLink(ctx, jid, true)
	if err2 != nil {
		return nil, &rpcErr{Code: "REVOKE_INVITE_LINK", Message: err2.Error()}
	}
	return inviteLinkResp{URL: link}, nil
}

// args: {"group": "<jid>"}
func (s *session) opLeaveGroup(rawArgs json.RawMessage) (any, *rpcErr) {
	jid, err := parseGroupJID(rawArgs)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	if err2 := s.client.LeaveGroup(ctx, jid); err2 != nil {
		return nil, &rpcErr{Code: "LEAVE_GROUP", Message: err2.Error()}
	}
	_, _ = s.store.db.ExecContext(ctx, `DELETE FROM pixie_chats WHERE jid = ?`, jid.ToNonAD().String())
	return map[string]any{}, nil
}

// link: full https://chat.whatsapp.com/<code> URL or bare code.
func (s *session) opJoinViaLink(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Link string `json:"link"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	code := strings.TrimPrefix(strings.TrimSpace(args.Link), whatsmeow.InviteLinkPrefix)
	if code == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "link required"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	jid, err := s.client.JoinGroupWithLink(ctx, code)
	if err != nil {
		return nil, &rpcErr{Code: "JOIN_GROUP", Message: err.Error()}
	}
	return map[string]any{"jid": jid.ToNonAD().String()}, nil
}

func toGroupMembers(parts []types.GroupParticipant) []groupMember {
	out := make([]groupMember, 0, len(parts))
	for _, p := range parts {
		out = append(out, groupMember{
			JID:          p.JID.ToNonAD().String(),
			LID:          jidStr(p.LID),
			Phone:        phoneFromPN(p.PhoneNumber),
			IsAdmin:      p.IsAdmin,
			IsSuperAdmin: p.IsSuperAdmin,
			DisplayName:  p.DisplayName,
		})
	}
	return out
}

func parseGroupJID(rawArgs json.RawMessage) (types.JID, *rpcErr) {
	var a struct {
		Group string `json:"group"`
	}
	if err := json.Unmarshal(rawArgs, &a); err != nil {
		return types.JID{}, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	jid, err := types.ParseJID(a.Group)
	if err != nil || jid.Server != types.GroupServer {
		return types.JID{}, &rpcErr{Code: "BAD_JID", Message: "group must be a <n>-<n>@g.us JID"}
	}
	return jid, nil
}

func parseGroupAndString(rawArgs json.RawMessage, field string) (types.JID, string, *rpcErr) {
	a := map[string]string{}
	if err := json.Unmarshal(rawArgs, &a); err != nil {
		return types.JID{}, "", &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	jid, err := types.ParseJID(a["group"])
	if err != nil || jid.Server != types.GroupServer {
		return types.JID{}, "", &rpcErr{Code: "BAD_JID", Message: "group must be a <n>-<n>@g.us JID"}
	}
	val := a[field]
	if val == "" {
		return types.JID{}, "", &rpcErr{Code: "BAD_ARGS", Message: field + " required"}
	}
	return jid, val, nil
}

func parseMembers(refs []string) ([]types.JID, *rpcErr) {
	out := make([]types.JID, 0, len(refs))
	for _, r := range refs {
		jid, err := types.ParseJID(r)
		if err != nil {
			return nil, &rpcErr{Code: "BAD_JID", Message: fmt.Sprintf("member %q: %s", r, err)}
		}
		out = append(out, jid)
	}
	return out, nil
}

func parseParticipantAction(s string) (whatsmeow.ParticipantChange, *rpcErr) {
	switch s {
	case "add":
		return whatsmeow.ParticipantChangeAdd, nil
	case "remove":
		return whatsmeow.ParticipantChangeRemove, nil
	case "promote":
		return whatsmeow.ParticipantChangePromote, nil
	case "demote":
		return whatsmeow.ParticipantChangeDemote, nil
	}
	return "", &rpcErr{Code: "BAD_ARGS", Message: "action must be add|remove|promote|demote"}
}

func groupInfoResp(g *types.GroupInfo) groupInfoResult {
	return groupInfoResult{
		JID:     g.JID.ToNonAD().String(),
		Name:    g.Name,
		Topic:   g.Topic,
		Owner:   jidStr(g.OwnerJID),
		Members: toGroupMembers(g.Participants),
	}
}

func jidStr(j types.JID) string {
	if j.IsEmpty() {
		return ""
	}
	return j.ToNonAD().String()
}

func phoneFromPN(pn types.JID) string {
	if pn.IsEmpty() || pn.Server != types.DefaultUserServer {
		return ""
	}
	return "+" + pn.User
}

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"

	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waCompanionReg "go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
)

// session holds the singleton whatsmeow connection for this sidecar
// process. One process = one WA account.
type session struct {
	mu        sync.Mutex
	ctx       context.Context
	cancel    context.CancelFunc
	container *sqlstore.Container
	device    *store.Device
	client    *whatsmeow.Client

	// store caches messages + tracks "real chats" from events.
	// In-process only; rebuilt every sidecar start.
	store *sessionStore

	// pairCancel terminates an in-flight QR pairing goroutine when a
	// new pair_qr request comes in or the process exits.
	pairCancel context.CancelFunc

	// Post-pair readiness latches, updated by installEventHandlers. A
	// fresh pair logs in briefly on the pairing socket BEFORE the server's
	// 515 stream-replace forces the real login reconnect, so a bare
	// IsLoggedIn() check passes prematurely — the caller then tears the
	// bridge down mid-reconnect and the phone is stranded on "Logging in".
	// These let opWaitForReady block until the post-515 reconnect (and its
	// offline sync) actually lands.
	lifeMu        sync.Mutex
	pairedAt      time.Time // last *events.PairSuccess
	connectedAt   time.Time // last *events.Connected
	offlineSynced time.Time // last *events.OfflineSyncCompleted
}

// run boots the session and returns it. Caller drives lifecycle —
// dispatch requests via s.handle and finally call s.shutdown.
func run(sessionDB string) (*session, error) {
	if err := ensureParentDir(sessionDB); err != nil {
		return nil, fmt.Errorf("session dir: %w", err)
	}

	// Match exactly what WA Web's JS sends (verified live via
	// require("WAWebBrowserInfo")() on web.whatsapp.com in Chrome 148):
	//
	//   DeviceProps.Os           = "Windows"
	//   DeviceProps.Version      = {primary: 10}  (secondary/tertiary unset)
	//   DeviceProps.PlatformType = CHROME
	//   UserAgent.OsVersion      = "0.1"   (whatsmeow default — KEEP)
	//   UserAgent.OsBuildNumber  = "0.1"   (whatsmeow default — KEEP)
	//   UserAgent.Manufacturer   = ""      (whatsmeow default — KEEP)
	//   UserAgent.Device         = "Desktop" (whatsmeow default — KEEP)
	//
	// store.SetOSInfo() looked right but had a hidden side effect: it
	// overwrites UserAgent.OsVersion AND OsBuildNumber to the dotted OS
	// string ("10.0.22631"). WA Web sends "0.1" literally. The server
	// fingerprints on those UserAgent fields during the iOS
	// universal-link auto-pair-then-rescan path and rejects on drift,
	// surfacing as "Connection failed, try again" on the phone. Setting
	// DeviceProps directly skips that side effect.
	store.DeviceProps.Os = proto.String("Windows")
	store.DeviceProps.Version = &waCompanionReg.DeviceProps_AppVersion{
		Primary: proto.Uint32(10),
	}
	chrome := waCompanionReg.DeviceProps_CHROME
	store.DeviceProps.PlatformType = &chrome

	ctx, cancel := context.WithCancel(context.Background())

	// Pull current WA Web client_revision off web.whatsapp.com and feed
	// it to the store before the first WebSocket frame. whatsmeow's
	// hardcoded version is bumped only when @tulir cuts a release; the
	// real WA Web ships a new revision weekly. The simple pair path
	// tolerates a stale version, but the iOS universal-link
	// auto-pair-then-rescan flow rejects with "Check your connection".
	// On failure we proceed with the hardcoded version — same behavior
	// as before, just with a warning.
	{
		fetchCtx, fetchCancel := context.WithTimeout(ctx, 5*time.Second)
		if latest, err := whatsmeow.GetLatestVersion(fetchCtx, nil); err != nil {
			emitEvent("warn", map[string]any{"where": "GetLatestVersion", "error": err.Error()})
		} else {
			store.SetWAVersion(*latest)
			emitEvent("info", map[string]any{"where": "GetLatestVersion", "version": latest.String()})
		}
		fetchCancel()
	}
	dsn := "file:" + filepath.ToSlash(sessionDB) +
		"?_pragma=foreign_keys(1)&_pragma=journal_mode(wal)&_txlock=immediate"

	dbLog := newStderrLogger("db", "WARN")
	container, err := sqlstore.New(ctx, "sqlite3", dsn, dbLog)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("sqlstore.New: %w", err)
	}

	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("GetFirstDevice: %w", err)
	}

	// INFO, not DEBUG: whatsmeow logs every WebSocket frame (keepalive
	// pings, receipts, IQ traffic) at Debug, which floods the host log
	// with a line every ~25s per socket. INFO keeps connection lifecycle
	// + warnings/errors; the raw frame dump is gone.
	cliLog := newStderrLogger("wa", "INFO")
	client := whatsmeow.NewClient(device, cliLog)

	sstore, err := openStore(sessionDB)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("pixie store: %w", err)
	}

	// Serve retry receipts from our persistent message store. When a peer
	// device can't decrypt a message we sent, it asks us to re-encrypt and
	// resend it. whatsmeow's in-memory recentMessages cache is rebuilt every
	// process start, so a retry for anything sent before the last restart
	// misses and logs "couldn't find message" at ERROR. recordOutbound()
	// persists every message we send into sstore, so look it up there and
	// hand whatsmeow the original proto — the retry is fulfilled instead of
	// dropped. Genuinely-unknown ids (sent from the phone, never captured)
	// still return nil, which is the one honest unfulfillable case.
	client.GetMessageForRetry = func(requester, to types.JID, id types.MessageID) *waE2E.Message {
		m, ok, err := sstore.get(ctx, to, id)
		if err != nil || !ok || m == nil {
			return nil
		}
		return m.Proto
	}

	s := &session{
		ctx:       ctx,
		cancel:    cancel,
		container: container,
		device:    device,
		client:    client,
		store:     sstore,
	}
	if err := s.store.migratePNToLID(ctx, device); err != nil {
		emitEvent("warn", map[string]any{"where": "migrate_pn_to_lid", "error": err.Error()})
	}
	s.installEventHandlers()

	// Already-paired devices auto-reconnect in a goroutine so a flaky
	// network doesn't block pixie_wa_init from returning. Wrapped in
	// recover() because a panic here would otherwise take down the host.
	if device.ID != nil {
		go func() {
			defer recoverGoroutine("auto-connect")
			if err := client.Connect(); err != nil {
				emitEvent("warn", map[string]any{"where": "auto-connect", "error": err.Error()})
			}
		}()
	}

	return s, nil
}

func (s *session) handle(req request) (any, *rpcErr) {
	switch req.Op {
	case "state":
		return s.opState(), nil
	case "ensure_connected":
		return s.opEnsureConnected(req.Args)
	case "wait_for_ready":
		return s.opWaitForReady(req.Args)
	case "pair_qr":
		return s.opPairQR()
	case "pair_phone":
		return s.opPairPhone(req.Args)
	case "read_contact":
		return s.opReadContact(req.Args)
	case "list_contacts":
		return s.opListContacts()
	case "list_chats":
		return s.opListChats()
	case "send_text":
		return s.opSendText(req.Args)
	case "send_reaction":
		return s.opSendReaction(req.Args)
	case "send_media":
		return s.opSendMedia(req.Args)
	case "download_media":
		return s.opDownloadMedia(req.Args)
	case "forward_message":
		return s.opForwardMessage(req.Args)
	case "list_messages":
		return s.opListMessages(req.Args)
	case "mark_read":
		return s.opMarkRead(req.Args)
	case "get_chat":
		return s.opGetChat(req.Args)
	case "create_group":
		return s.opCreateGroup(req.Args)
	case "list_group_members":
		return s.opListGroupMembers(req.Args)
	case "update_group_members":
		return s.opUpdateGroupMembers(req.Args)
	case "update_group_name":
		return s.opUpdateGroupName(req.Args)
	case "update_group_topic":
		return s.opUpdateGroupTopic(req.Args)
	case "update_group_avatar":
		return s.opUpdateGroupAvatar(req.Args)
	case "get_invite_link":
		return s.opGetInviteLink(req.Args)
	case "revoke_invite_link":
		return s.opRevokeInviteLink(req.Args)
	case "leave_group":
		return s.opLeaveGroup(req.Args)
	case "join_via_link":
		return s.opJoinViaLink(req.Args)
	case "set_chat_pinned":
		return s.opSetChatPinned(req.Args)
	case "set_chat_archived":
		return s.opSetChatArchived(req.Args)
	case "set_chat_muted":
		return s.opSetChatMuted(req.Args)
	case "delete_chat":
		return s.opDeleteChat(req.Args)
	case "set_presence":
		return s.opSetPresence(req.Args)
	case "send_location":
		return s.opSendLocation(req.Args)
	case "send_contact_card":
		return s.opSendContactCard(req.Args)
	case "get_my_profile":
		return s.opGetMyProfile()
	case "set_status_text":
		return s.opSetStatusText(req.Args)
	case "get_presence":
		return s.opGetPresence(req.Args)
	case "sync":
		return s.opSync()
	case "logout":
		return s.opLogout()
	case "disconnect":
		s.client.Disconnect()
		return map[string]any{}, nil
	default:
		return nil, &rpcErr{Code: "UNKNOWN_OP", Message: req.Op}
	}
}

// opState: `jid` is the phone-JID — diagnostic only, unsafe as a
// send target. `self_lid` is the canonical self id.
func (s *session) opState() stateResp {
	out := stateResp{
		Connected: s.client.IsConnected(),
		LoggedIn:  s.client.IsLoggedIn(),
		PushName:  s.device.PushName,
		Platform:  s.device.Platform,
	}
	if s.device.ID != nil {
		out.JID = s.device.ID.ToNonAD().String()
	}
	if !s.device.LID.IsEmpty() {
		out.SelfLID = s.device.LID.ToNonAD().String()
	}
	return out
}

// opPairQR starts a QR pairing flow. QR codes stream back as `qr`
// events; this call returns immediately with {started: true}. The flow
// ends when the user scans (`pair_done` event with event="success") or
// the channel times out.
func (s *session) opPairQR() (any, *rpcErr) {
	if err := s.beginPairing(); err != nil {
		return nil, err
	}
	return map[string]any{"started": true}, nil
}

// opPairPhone returns an 8-character code the user types on their
// phone (WhatsApp → Linked Devices → Link with phone number instead).
// The pairing completes asynchronously via the same `pair_done` event
// as the QR flow.
//
// args: {"phone": "+1234567890"}
func (s *session) opPairPhone(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Phone string `json:"phone"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Phone == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "phone required (with country code, e.g. +1234567890)"}
	}
	if err := s.beginPairing(); err != nil {
		return nil, err
	}

	// Brief settle window per whatsmeow docs — the websocket needs a
	// beat after Connect before PairPhone will succeed.
	time.Sleep(1 * time.Second)

	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	code, err := s.client.PairPhone(ctx, args.Phone, true, whatsmeow.PairClientChrome, "Chrome (Windows)")
	if err != nil {
		return nil, &rpcErr{Code: "PAIR_PHONE", Message: err.Error()}
	}
	return map[string]any{"code": code}, nil
}

// beginPairing connects + starts the QR/pair-channel goroutine. Shared
// by both QR and phone-code flows since they reuse the same channel
// for completion signaling.
func (s *session) beginPairing() *rpcErr {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.client.IsLoggedIn() {
		return &rpcErr{Code: "ALREADY_PAIRED", Message: "device already paired; call logout first"}
	}
	if s.pairCancel != nil {
		s.pairCancel()
		s.pairCancel = nil
	}

	pairCtx, pairCancel := context.WithCancel(s.ctx)
	s.pairCancel = pairCancel

	qrCh, err := s.client.GetQRChannel(pairCtx)
	if err != nil {
		pairCancel()
		return &rpcErr{Code: "QR_CHANNEL", Message: err.Error()}
	}
	// Retry after a transient failure can leave the client connected;
	// whatsmeow returns ErrAlreadyConnected and aborts pairing.
	if !s.client.IsConnected() {
		if err := s.client.Connect(); err != nil {
			pairCancel()
			return &rpcErr{Code: "CONNECT", Message: err.Error()}
		}
	}

	go func() {
		defer recoverGoroutine("consume-pair-channel")
		s.consumePairChannel(qrCh, pairCancel)
	}()
	return nil
}

func (s *session) consumePairChannel(qrCh <-chan whatsmeow.QRChannelItem, cancel context.CancelFunc) {
	defer cancel()
	for item := range qrCh {
		switch item.Event {
		case whatsmeow.QRChannelEventCode:
			emitEvent("qr", map[string]any{
				"code":       item.Code,
				"timeout_ms": item.Timeout.Milliseconds(),
			})
		case whatsmeow.QRChannelEventError:
			msg := ""
			if item.Error != nil {
				msg = item.Error.Error()
			}
			emitEvent("pair_error", map[string]any{"message": msg})
		default:
			emitEvent("pair_done", map[string]any{
				"event": item.Event,
				"state": s.opState(),
			})
			return
		}
	}
	// Channel closed without a terminal event — happens when the WS dies
	// mid-pair. Without this, Python sits on done.wait() until timeout
	// with no signal at all.
	emitEvent("pair_done", map[string]any{
		"event": "channel_closed",
		"state": s.opState(),
	})
}

// opSync forces an app-state fetch across all patch names. On a fresh
// pair, contacts/chats don't arrive until the phone's app-state sync
// completes — this op nudges that explicitly instead of waiting.
func (s *session) opSync() (any, *rpcErr) {
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 60*time.Second)
	defer cancel()
	errs := map[string]string{}
	for _, name := range appstate.AllPatchNames {
		if err := s.client.FetchAppState(ctx, name, true, false); err != nil {
			errs[string(name)] = err.Error()
		}
	}
	return map[string]any{"errors": errs}, nil
}

// opListChats unions the persisted store (chats touched by messages
// or app-state events) with currently-joined groups, so fresh boots
// before any event fires still show the user's groups.
func (s *session) opListChats() (any, *rpcErr) {
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()

	stored, err := s.store.listChats(ctx)
	if err != nil {
		return nil, &rpcErr{Code: "STORE", Message: err.Error()}
	}
	seen := make(map[string]struct{}, len(stored))
	out := make([]chatRowResp, 0, len(stored))
	for _, e := range stored {
		bare := e.JID.String()
		seen[bare] = struct{}{}
		out = append(out, chatRow(ctx, s, e.JID, e.IsGroup, e.LastTS))
	}

	if groups, err := s.client.GetJoinedGroups(ctx); err != nil {
		emitEvent("warn", map[string]any{"where": "list_chats/GetJoinedGroups", "error": err.Error()})
	} else {
		for _, g := range groups {
			bare := g.JID.ToNonAD().String()
			if _, dup := seen[bare]; dup {
				continue
			}
			seen[bare] = struct{}{}
			out = append(out, chatRowResp{JID: bare, Name: g.Name, IsGroup: true})
		}
	}
	return chatsResp{Chats: out}, nil
}

func chatRow(ctx context.Context, s *session, jid types.JID, isGroup bool, lastTS int64) chatRowResp {
	name := ""
	if isGroup {
		if info, err := s.client.GetGroupInfo(ctx, jid); err == nil {
			name = info.Name
		}
	} else {
		if ci, err := s.device.Contacts.GetContact(ctx, jid); err == nil && ci.Found {
			name = bestContactName(ci)
		}
	}
	return chatRowResp{
		JID: jid.ToNonAD().String(), Name: name,
		IsGroup: isGroup, LastMessageTS: lastTS,
	}
}

// args: {"to": "<jid>", "text": "<body>"}  result: {"message_id", "ts"}
// `to` must be the bare form — whatsmeow rejects device-suffixed JIDs.
func (s *session) opSendText(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		To   string `json:"to"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.To == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "to required"}
	}
	if args.Text == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "text required"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	to, err := types.ParseJID(args.To)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}

	msg := &waE2E.Message{Conversation: protoString(args.Text)}

	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	resp, err := s.client.SendMessage(ctx, to, msg)
	if err != nil {
		return nil, &rpcErr{Code: "SEND", Message: err.Error()}
	}
	s.recordOutbound(resp, to, msg, args.Text, "")
	return sendResultMap(resp), nil
}

func protoString(s string) *string { return &s }

func sendResultMap(resp whatsmeow.SendResponse) sendResp {
	return sendResp{MessageID: string(resp.ID), TS: resp.Timestamp.Unix()}
}

// recordOutbound: self identity must come from device.LID (state.jid
// is the phone-JID, which the local PN→LID map silently rewrites).
func (s *session) recordOutbound(resp whatsmeow.SendResponse, chat types.JID, msg *waE2E.Message, text, mediaType string) {
	self := types.JID{}
	if !s.device.LID.IsEmpty() {
		self = s.device.LID.ToNonAD()
	}
	_ = s.store.put(s.ctx, &storedMsg{
		ID:        types.MessageID(resp.ID),
		Chat:      chat.ToNonAD(),
		Sender:    self,
		FromMe:    true,
		Timestamp: resp.Timestamp,
		Text:      text,
		MediaType: mediaType,
		Proto:     msg,
	})
}

// args: {"chat": "<jid>", "message_id": "<id>", "sender": "<jid>", "from_me": <bool>, "emoji": "..."}
func (s *session) opSendReaction(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Chat      string `json:"chat"`
		MessageID string `json:"message_id"`
		Sender    string `json:"sender"`
		FromMe    bool   `json:"from_me"`
		Emoji     string `json:"emoji"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Chat == "" || args.MessageID == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "chat and message_id required"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}

	chat, err := types.ParseJID(args.Chat)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: "chat: " + err.Error()}
	}
	senderJID := chat
	if args.Sender != "" {
		if sj, err := types.ParseJID(args.Sender); err == nil {
			senderJID = sj
		} else {
			return nil, &rpcErr{Code: "BAD_JID", Message: "sender: " + err.Error()}
		}
	}

	if args.FromMe && !s.device.LID.IsEmpty() {
		senderJID = s.device.LID.ToNonAD()
	}
	msg := s.client.BuildReaction(chat, senderJID, types.MessageID(args.MessageID), args.Emoji)

	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	resp, err := s.client.SendMessage(ctx, chat, msg)
	if err != nil {
		return nil, &rpcErr{Code: "SEND", Message: err.Error()}
	}
	s.recordOutbound(resp, chat, msg, args.Emoji, "")
	return sendResultMap(resp), nil
}

// args: {"chat": "<jid>", "sender": "<jid>", "message_ids": ["..."]}
// WA tracks read state per (chat, sender) — sender required in groups.
func (s *session) opMarkRead(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Chat       string   `json:"chat"`
		Sender     string   `json:"sender"`
		MessageIDs []string `json:"message_ids"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Chat == "" || len(args.MessageIDs) == 0 {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "chat and message_ids required"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}

	chat, err := types.ParseJID(args.Chat)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: "chat: " + err.Error()}
	}
	senderJID := chat
	if args.Sender != "" {
		if sj, err := types.ParseJID(args.Sender); err == nil {
			senderJID = sj
		} else {
			return nil, &rpcErr{Code: "BAD_JID", Message: "sender: " + err.Error()}
		}
	}

	ids := make([]types.MessageID, 0, len(args.MessageIDs))
	for _, raw := range args.MessageIDs {
		ids = append(ids, types.MessageID(raw))
	}

	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	if err := s.client.MarkRead(ctx, ids, time.Now(), chat, senderJID); err != nil {
		return nil, &rpcErr{Code: "MARK_READ", Message: err.Error()}
	}
	return map[string]any{"marked": len(ids)}, nil
}

// args: {"chat": "<jid>"}
func (s *session) opGetChat(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Chat string `json:"chat"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Chat == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "chat required"}
	}
	chat, err := types.ParseJID(args.Chat)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()

	switch chat.Server {
	case types.GroupServer:
		if !s.client.IsLoggedIn() {
			return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be logged in to fetch group info"}
		}
		info, err := s.client.GetGroupInfo(ctx, chat)
		if err != nil {
			return nil, &rpcErr{Code: "GET_GROUP", Message: err.Error()}
		}
		return chatRowResp{JID: chat.ToNonAD().String(), Name: info.Name, IsGroup: true}, nil
	case types.HiddenUserServer, types.DefaultUserServer:
		ci := types.ContactInfo{}
		if got, err := s.device.Contacts.GetContact(ctx, chat); err == nil && got.Found {
			ci = got
		}
		return chatRowResp{JID: chat.ToNonAD().String(), Name: bestContactName(ci)}, nil
	default:
		return chatRowResp{JID: chat.ToNonAD().String()}, nil
	}
}

func bestContactName(info types.ContactInfo) string {
	switch {
	case info.FullName != "":
		return info.FullName
	case info.BusinessName != "":
		return info.BusinessName
	case info.PushName != "":
		return info.PushName
	default:
		return info.FirstName
	}
}

func (s *session) opEnsureConnected(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		TimeoutMS int `json:"timeout_ms"`
	}
	if len(rawArgs) > 0 {
		_ = json.Unmarshal(rawArgs, &args)
	}
	if args.TimeoutMS <= 0 {
		args.TimeoutMS = 10_000
	}
	if s.device.ID == nil {
		return nil, &rpcErr{Code: "NOT_PAIRED", Message: "device not paired; run pair_qr or pair_phone first"}
	}
	if s.client.IsConnected() && s.client.IsLoggedIn() {
		return s.opState(), nil
	}
	if !s.client.IsConnected() {
		if err := s.client.Connect(); err != nil {
			return nil, &rpcErr{Code: "CONNECT", Message: err.Error()}
		}
	}
	if !s.waitLoggedIn(time.Duration(args.TimeoutMS) * time.Millisecond) {
		return nil, &rpcErr{Code: "TIMEOUT", Message: "connected but not logged in within timeout"}
	}
	return s.opState(), nil
}

func (s *session) opWaitForReady(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		TimeoutMS int `json:"timeout_ms"`
	}
	if len(rawArgs) > 0 {
		_ = json.Unmarshal(rawArgs, &args)
	}
	if args.TimeoutMS <= 0 {
		args.TimeoutMS = 30_000
	}
	if !s.waitReady(time.Duration(args.TimeoutMS) * time.Millisecond) {
		return nil, &rpcErr{Code: "TIMEOUT", Message: "not ready within timeout"}
	}
	return s.opState(), nil
}

// waitLoggedIn polls because whatsmeow exposes no condvar for auth. Bare
// liveness only — opEnsureConnected wants the first logged-in tick (a
// steady-state mid-session reconnect has no 515 cycle to ride out).
func (s *session) waitLoggedIn(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if s.client.IsConnected() && s.client.IsLoggedIn() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitReady is waitLoggedIn plus the post-pair settle: it won't return
// during the brief pairing-socket logged-in window that precedes the
// server's 515 stream-replace. See postPairSettled.
func (s *session) waitReady(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if s.client.IsConnected() && s.client.IsLoggedIn() && s.postPairSettled() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// postPairSettled reports whether the post-pair reconnect has landed.
// With no pair this session (steady-state) there's nothing to ride out →
// true. After a pair it requires a reconnect signal strictly after the
// PairSuccess: an OfflineSyncCompleted (the phone leaves "Logging in" once
// initial sync finishes), or a Connected as the fallback when offline sync
// is slow — both only fire once the 515 reconnect handshake completes.
func (s *session) postPairSettled() bool {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.pairedAt.IsZero() {
		return true
	}
	if s.offlineSynced.After(s.pairedAt) {
		return true
	}
	return s.connectedAt.After(s.pairedAt)
}

func (s *session) markPaired()        { s.lifeMu.Lock(); s.pairedAt = time.Now(); s.lifeMu.Unlock() }
func (s *session) markConnected()     { s.lifeMu.Lock(); s.connectedAt = time.Now(); s.lifeMu.Unlock() }
func (s *session) markOfflineSynced() { s.lifeMu.Lock(); s.offlineSynced = time.Now(); s.lifeMu.Unlock() }

// args: {"ref": "<phone|jid|lid>"}
func (s *session) opReadContact(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Ref string `json:"ref"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Ref == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "ref required"}
	}

	raw := args.Ref
	if !strings.ContainsRune(raw, '@') {
		digits := digitsOnly(raw)
		if digits == "" {
			return nil, &rpcErr{Code: "BAD_ARGS", Message: "ref must be JID or phone digits"}
		}
		raw = digits + "@" + types.DefaultUserServer
	}

	jid, err := types.ParseJID(raw)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}

	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()

	var pn, lid types.JID
	switch jid.Server {
	case types.HiddenUserServer:
		lid = jid
		if got, err := s.device.LIDs.GetPNForLID(ctx, jid); err == nil && !got.IsEmpty() {
			pn = got
		}
	case types.DefaultUserServer:
		pn = jid
		if got, err := s.device.LIDs.GetLIDForPN(ctx, jid); err == nil && !got.IsEmpty() {
			lid = got
		}
	default:
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "ref must be a user (phone or LID), not group/newsletter"}
	}

	info := types.ContactInfo{}
	if !pn.IsEmpty() {
		if got, err := s.device.Contacts.GetContact(ctx, pn); err == nil && got.Found {
			info = got
		}
	}
	if info.PushName == "" && info.FullName == "" && !lid.IsEmpty() {
		if got, err := s.device.Contacts.GetContact(ctx, lid); err == nil && got.Found {
			info = got
		}
	}

	phone := ""
	if !pn.IsEmpty() {
		phone = "+" + pn.User
	}
	lidStr := ""
	if !lid.IsEmpty() {
		lidStr = lid.ToNonAD().String()
	}
	return contactRow{
		LID:          lidStr,
		Phone:        phone,
		JID:          jid.ToNonAD().String(),
		PushName:     info.PushName,
		FullName:     info.FullName,
		FirstName:    info.FirstName,
		BusinessName: info.BusinessName,
	}, nil
}

func digitsOnly(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, s)
}

func (s *session) opListContacts() (any, *rpcErr) {
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	contacts, err := s.device.Contacts.GetAllContacts(ctx)
	if err != nil {
		return nil, &rpcErr{Code: "LIST_CONTACTS", Message: err.Error()}
	}
	out := make([]contactRow, 0, len(contacts))
	for jid, info := range contacts {
		lid, phone := "", ""
		switch jid.Server {
		case types.HiddenUserServer:
			lid = jid.ToNonAD().String()
			if pn, err := s.device.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
				phone = "+" + pn.User
			}
		case types.DefaultUserServer:
			phone = "+" + jid.User
			if l, err := s.device.LIDs.GetLIDForPN(ctx, jid); err == nil && !l.IsEmpty() {
				lid = l.ToNonAD().String()
			}
		}
		out = append(out, contactRow{
			LID: lid, Phone: phone, JID: jid.ToNonAD().String(),
			PushName: info.PushName, FullName: info.FullName,
			FirstName: info.FirstName, BusinessName: info.BusinessName,
		})
	}
	return contactsResp{Contacts: out}, nil
}

func (s *session) opLogout() (any, *rpcErr) {
	if !s.client.IsLoggedIn() {
		return map[string]any{}, nil
	}
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	if err := s.client.Logout(ctx); err != nil {
		return nil, &rpcErr{Code: "LOGOUT", Message: err.Error()}
	}
	return map[string]any{}, nil
}

func (s *session) shutdown() {
	if s.pairCancel != nil {
		s.pairCancel()
	}
	s.client.Disconnect()
	s.store.close()
	_ = s.container.Close()
	s.cancel()
}

func ensureParentDir(p string) error {
	dir := filepath.Dir(p)
	if dir == "" || dir == "." {
		return nil
	}
	return os.MkdirAll(dir, 0o755)
}

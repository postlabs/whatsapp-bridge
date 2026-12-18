package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

// kind ∈ image|video|audio|voice|document|sticker. One op for all six
// because SendMessage is identical — only the proto field varies.
func (s *session) opSendMedia(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		To       string `json:"to"`
		Kind     string `json:"kind"`
		Path     string `json:"path"`
		Caption  string `json:"caption"`
		Mime     string `json:"mime"`
		Filename string `json:"filename"`
		ReplyTo  string `json:"reply_to"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.To == "" || args.Kind == "" || args.Path == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "to, kind, path required"}
	}
	if args.ReplyTo != "" {
		return nil, &rpcErr{Code: "NOT_IMPLEMENTED", Message: "reply_to not wired yet"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}

	to, err := types.ParseJID(args.To)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}

	data, err := os.ReadFile(args.Path)
	if err != nil {
		return nil, &rpcErr{Code: "READ_FILE", Message: err.Error()}
	}
	mime := args.Mime
	if mime == "" {
		mime = http.DetectContentType(data)
	}

	kind, err := parseKind(args.Kind)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}

	ctx, cancel := context.WithTimeout(s.ctx, 90*time.Second)
	defer cancel()
	upload, err := s.client.Upload(ctx, data, mediaKindSpec[kind].appInfo)
	if err != nil {
		return nil, &rpcErr{Code: "UPLOAD", Message: err.Error()}
	}

	msg := buildMediaProto(kind, args.Caption, mime, args.Filename, uint64(len(data)), upload)

	sendCtx, sendCancel := context.WithTimeout(s.ctx, 60*time.Second)
	defer sendCancel()
	resp, err := s.client.SendMessage(sendCtx, to, msg)
	if err != nil {
		return nil, &rpcErr{Code: "SEND", Message: err.Error()}
	}
	s.recordOutbound(resp, to, msg, args.Caption, string(kind))
	return sendResultMap(resp), nil
}

type mediaKind string

const (
	mkImage    mediaKind = "image"
	mkVideo    mediaKind = "video"
	mkAudio    mediaKind = "audio"
	mkVoice    mediaKind = "voice"
	mkDocument mediaKind = "document"
	mkSticker  mediaKind = "sticker"
)

var mediaKindSpec = map[mediaKind]struct {
	appInfo whatsmeow.MediaType
	ext     string
}{
	mkImage:    {whatsmeow.MediaImage, ".jpg"},
	mkVideo:    {whatsmeow.MediaVideo, ".mp4"},
	mkAudio:    {whatsmeow.MediaAudio, ".ogg"},
	mkVoice:    {whatsmeow.MediaAudio, ".ogg"},
	mkDocument: {whatsmeow.MediaDocument, ".bin"},
	mkSticker:  {whatsmeow.MediaImage, ".jpg"},
}

func parseKind(s string) (mediaKind, error) {
	k := mediaKind(s)
	if _, ok := mediaKindSpec[k]; !ok {
		return "", fmt.Errorf("unknown kind %q (expected image|video|audio|voice|document|sticker)", s)
	}
	return k, nil
}

func buildMediaProto(kind mediaKind, caption, mime, filename string, size uint64, up whatsmeow.UploadResponse) *waE2E.Message {
	url := proto.String(up.URL)
	dp := proto.String(up.DirectPath)
	mt := proto.String(mime)
	sz := proto.Uint64(size)
	switch kind {
	case mkImage:
		m := &waE2E.ImageMessage{
			URL: url, DirectPath: dp, MediaKey: up.MediaKey, Mimetype: mt,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: sz,
		}
		if caption != "" {
			m.Caption = proto.String(caption)
		}
		return &waE2E.Message{ImageMessage: m}
	case mkVideo:
		m := &waE2E.VideoMessage{
			URL: url, DirectPath: dp, MediaKey: up.MediaKey, Mimetype: mt,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: sz,
		}
		if caption != "" {
			m.Caption = proto.String(caption)
		}
		return &waE2E.Message{VideoMessage: m}
	case mkAudio, mkVoice:
		return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{
			URL: url, DirectPath: dp, MediaKey: up.MediaKey, Mimetype: mt,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: sz,
			PTT: proto.Bool(kind == mkVoice),
		}}
	case mkDocument:
		if filename == "" {
			filename = "file"
		}
		m := &waE2E.DocumentMessage{
			URL: url, DirectPath: dp, MediaKey: up.MediaKey, Mimetype: mt,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: sz,
			FileName: proto.String(filename),
		}
		if caption != "" {
			m.Caption = proto.String(caption)
		}
		return &waE2E.Message{DocumentMessage: m}
	case mkSticker:
		return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{
			URL: url, DirectPath: dp, MediaKey: up.MediaKey, Mimetype: mt,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: sz,
		}}
	}
	return nil // unreachable — parseKind gates entries
}

func (s *session) opDownloadMedia(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Chat      string `json:"chat"`
		MessageID string `json:"message_id"`
		Format    string `json:"format"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.Chat == "" || args.MessageID == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "chat and message_id required"}
	}
	chat, err := types.ParseJID(args.Chat)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}

	ctx, cancel := context.WithTimeout(s.ctx, 120*time.Second)
	defer cancel()
	rec, ok, err := s.store.get(ctx, chat, types.MessageID(args.MessageID))
	if err != nil {
		return nil, &rpcErr{Code: "STORE", Message: err.Error()}
	}
	if !ok {
		return nil, &rpcErr{Code: "NOT_FOUND", Message: "message not in store"}
	}
	if rec.MediaType == "" || rec.Proto == nil {
		return nil, &rpcErr{Code: "NO_MEDIA", Message: "message has no downloadable media"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	data, err := s.client.DownloadAny(ctx, rec.Proto)
	if err != nil {
		return nil, &rpcErr{Code: "DOWNLOAD", Message: err.Error()}
	}

	format := args.Format
	if format == "" {
		format = "file"
	}
	ext := ""
	if spec, ok := mediaKindSpec[mediaKind(rec.MediaType)]; ok {
		ext = spec.ext
	}
	switch format {
	case "file":
		f, err := os.CreateTemp("", "pixie_wa_dl_*"+ext)
		if err != nil {
			return nil, &rpcErr{Code: "TEMPFILE", Message: err.Error()}
		}
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			return nil, &rpcErr{Code: "TEMPFILE", Message: err.Error()}
		}
		_ = f.Close()
		return downloadResp{Path: f.Name(), Size: len(data), MediaType: rec.MediaType}, nil
	case "base64":
		return downloadResp{
			Base64: base64.StdEncoding.EncodeToString(data),
			Size:   len(data), MediaType: rec.MediaType,
		}, nil
	default:
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "format must be 'file' or 'base64'"}
	}
}

func (s *session) opForwardMessage(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		FromChat  string `json:"from_chat"`
		MessageID string `json:"message_id"`
		To        string `json:"to"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.FromChat == "" || args.MessageID == "" || args.To == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "from_chat, message_id, to required"}
	}
	fromJID, err := types.ParseJID(args.FromChat)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: "from_chat: " + err.Error()}
	}
	toJID, err := types.ParseJID(args.To)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: "to: " + err.Error()}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}

	ctx, cancel := context.WithTimeout(s.ctx, 60*time.Second)
	defer cancel()
	rec, ok, err := s.store.get(ctx, fromJID, types.MessageID(args.MessageID))
	if err != nil {
		return nil, &rpcErr{Code: "STORE", Message: err.Error()}
	}
	if !ok {
		return nil, &rpcErr{Code: "NOT_FOUND", Message: "message not in store"}
	}

	cloned := proto.Clone(rec.Proto).(*waE2E.Message)
	stampForwarded(cloned)

	resp, err := s.client.SendMessage(ctx, toJID, cloned)
	if err != nil {
		return nil, &rpcErr{Code: "SEND", Message: err.Error()}
	}
	s.recordOutbound(resp, toJID, cloned, rec.Text, rec.MediaType)
	return sendResultMap(resp), nil
}

func stampForwarded(m *waE2E.Message) {
	if m.ExtendedTextMessage == nil && m.GetConversation() != "" {
		m.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: proto.String(m.GetConversation())}
		m.Conversation = nil
	}
	switch {
	case m.ExtendedTextMessage != nil:
		ensureCtx(&m.ExtendedTextMessage.ContextInfo).IsForwarded = proto.Bool(true)
	case m.ImageMessage != nil:
		ensureCtx(&m.ImageMessage.ContextInfo).IsForwarded = proto.Bool(true)
	case m.VideoMessage != nil:
		ensureCtx(&m.VideoMessage.ContextInfo).IsForwarded = proto.Bool(true)
	case m.AudioMessage != nil:
		ensureCtx(&m.AudioMessage.ContextInfo).IsForwarded = proto.Bool(true)
	case m.DocumentMessage != nil:
		ensureCtx(&m.DocumentMessage.ContextInfo).IsForwarded = proto.Bool(true)
	case m.StickerMessage != nil:
		ensureCtx(&m.StickerMessage.ContextInfo).IsForwarded = proto.Bool(true)
	}
}

func ensureCtx(ci **waE2E.ContextInfo) *waE2E.ContextInfo {
	if *ci == nil {
		*ci = &waE2E.ContextInfo{}
	}
	return *ci
}

func (s *session) opSendLocation(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		To   string  `json:"to"`
		Lat  float64 `json:"lat"`
		Lon  float64 `json:"lon"`
		Name string  `json:"name"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.To == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "to required"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	to, err := types.ParseJID(args.To)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}
	loc := &waE2E.LocationMessage{
		DegreesLatitude:  proto.Float64(args.Lat),
		DegreesLongitude: proto.Float64(args.Lon),
	}
	if args.Name != "" {
		loc.Name = proto.String(args.Name)
	}
	msg := &waE2E.Message{LocationMessage: loc}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	resp, err := s.client.SendMessage(ctx, to, msg)
	if err != nil {
		return nil, &rpcErr{Code: "SEND", Message: err.Error()}
	}
	label := args.Name
	if label == "" {
		label = "📍"
	}
	s.recordOutbound(resp, to, msg, label, "")
	return sendResultMap(resp), nil
}

func (s *session) opSendContactCard(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		To          string `json:"to"`
		DisplayName string `json:"display_name"`
		Vcard       string `json:"vcard"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: err.Error()}
	}
	if args.To == "" || args.Vcard == "" {
		return nil, &rpcErr{Code: "BAD_ARGS", Message: "to and vcard required"}
	}
	if !s.client.IsLoggedIn() {
		return nil, &rpcErr{Code: "NOT_LOGGED_IN", Message: "must be paired + connected first"}
	}
	to, err := types.ParseJID(args.To)
	if err != nil {
		return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
	}
	msg := &waE2E.Message{ContactMessage: &waE2E.ContactMessage{
		DisplayName: proto.String(args.DisplayName),
		Vcard:       proto.String(args.Vcard),
	}}
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	resp, err := s.client.SendMessage(ctx, to, msg)
	if err != nil {
		return nil, &rpcErr{Code: "SEND", Message: err.Error()}
	}
	s.recordOutbound(resp, to, msg, args.DisplayName, "")
	return sendResultMap(resp), nil
}

func (s *session) opListMessages(rawArgs json.RawMessage) (any, *rpcErr) {
	var args struct {
		Chat  string `json:"chat"`
		Query string `json:"query"`
		Limit int    `json:"limit"`
	}
	if len(rawArgs) > 0 {
		_ = json.Unmarshal(rawArgs, &args)
	}
	var chat types.JID
	if args.Chat != "" {
		c, err := types.ParseJID(args.Chat)
		if err != nil {
			return nil, &rpcErr{Code: "BAD_JID", Message: err.Error()}
		}
		chat = c
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	msgs, err := s.store.listMessages(ctx, chat, args.Query, args.Limit)
	if err != nil {
		return nil, &rpcErr{Code: "STORE", Message: err.Error()}
	}
	out := make([]messageRow, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, messageRow{
			ID: string(m.ID), ChatJID: m.Chat.ToNonAD().String(),
			SenderJID: m.Sender.ToNonAD().String(), FromMe: m.FromMe,
			TS: m.Timestamp.Unix(), Text: m.Text, MediaType: m.MediaType,
		})
	}
	return messagesResp{Messages: out}, nil
}

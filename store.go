package main

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
	"google.golang.org/protobuf/proto"

	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS pixie_messages (
    chat_jid   TEXT NOT NULL,
    message_id TEXT NOT NULL,
    sender_jid TEXT NOT NULL DEFAULT '',
    from_me    INTEGER NOT NULL DEFAULT 0,
    timestamp  INTEGER NOT NULL DEFAULT 0,
    text       TEXT NOT NULL DEFAULT '',
    media_type TEXT NOT NULL DEFAULT '',
    proto      BLOB,
    PRIMARY KEY (chat_jid, message_id)
);
CREATE INDEX IF NOT EXISTS pixie_messages_chat_ts ON pixie_messages (chat_jid, timestamp DESC);
CREATE INDEX IF NOT EXISTS pixie_messages_ts      ON pixie_messages (timestamp DESC);

CREATE TABLE IF NOT EXISTS pixie_chats (
    jid      TEXT PRIMARY KEY,
    is_group INTEGER NOT NULL DEFAULT 0,
    last_ts  INTEGER NOT NULL DEFAULT 0
);
`

type storedMsg struct {
	ID        types.MessageID
	Chat      types.JID
	Sender    types.JID
	FromMe    bool
	Timestamp time.Time
	Text      string
	MediaType string
	Proto     *waE2E.Message
}

type chatEntry struct {
	JID     types.JID
	IsGroup bool
	LastTS  int64
}

// sessionStore persists messages and chats to a sqlite db sibling
// of the whatsmeow session. forward_message / download_media /
// list_messages all read from here, so survival across sidecar
// restarts is the difference between "works on history" and
// "works only on what arrived this run."
type sessionStore struct {
	db *sql.DB
}

// openStore opens a second SQLite handle alongside whatsmeow's
// (same db file, same WAL). NO _txlock=immediate here — that would
// upgrade every BEGIN to a writer-slot grab and race whatsmeow's
// own writes, causing "database is locked" during HistorySync (which
// happens mid-event-handler). Deferred locking + a generous
// busy_timeout lets both writers serialize peacefully via SQLite's
// internal retry. We also keep a single connection so our writes
// don't interleave with whatsmeow's mid-transaction.
func openStore(sessionDB string) (*sessionStore, error) {
	dsn := "file:" + filepath.ToSlash(sessionDB) +
		"?_pragma=foreign_keys(1)&_pragma=journal_mode(wal)&_pragma=busy_timeout(10000)"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("schema: %w", err)
	}
	return &sessionStore{db: db}, nil
}

func (s *sessionStore) close() {
	if s != nil && s.db != nil {
		_ = s.db.Close()
	}
}

// migratePNToLID walks every PN-keyed row in pixie_messages /
// pixie_chats and rewrites it to its LID when the local PN→LID map
// has the translation. One-shot — idempotent; rows already on LID
// are skipped by the WHERE clause. Rows whose owner WA hasn't
// LID-issued yet stay as PN-keyed and will get rewritten the next
// time this runs (e.g. after WA pushes more LID mappings).
func (s *sessionStore) migratePNToLID(ctx context.Context, dev *store.Device) error {
	if dev == nil {
		return nil
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT chat_jid FROM pixie_messages WHERE chat_jid LIKE '%@s.whatsapp.net'
		 UNION SELECT DISTINCT sender_jid FROM pixie_messages WHERE sender_jid LIKE '%@s.whatsapp.net'
		 UNION SELECT jid FROM pixie_chats WHERE jid LIKE '%@s.whatsapp.net'`)
	if err != nil {
		return err
	}
	pns := []types.JID{}
	for rows.Next() {
		var s string
		if rows.Scan(&s) != nil {
			continue
		}
		if jid, err := types.ParseJID(s); err == nil {
			pns = append(pns, jid)
		}
	}
	rows.Close()
	if len(pns) == 0 {
		return nil
	}

	mapping, err := dev.LIDs.GetManyLIDsForPNs(ctx, pns)
	if err != nil {
		return err
	}
	rewritten := 0
	for pn, lid := range mapping {
		if lid.IsEmpty() {
			continue
		}
		pnStr := pn.ToNonAD().String()
		lidStr := lid.ToNonAD().String()
		// INSERT OR REPLACE collapses any row pair that already
		// existed under both keys onto the LID side; ON CONFLICT
		// during UPDATE would leave duplicates.
		if _, err := s.db.ExecContext(ctx,
			`UPDATE OR REPLACE pixie_messages SET chat_jid = ? WHERE chat_jid = ?`, lidStr, pnStr); err == nil {
			rewritten++
		}
		_, _ = s.db.ExecContext(ctx,
			`UPDATE OR REPLACE pixie_messages SET sender_jid = ? WHERE sender_jid = ?`, lidStr, pnStr)
		_, _ = s.db.ExecContext(ctx,
			`UPDATE OR REPLACE pixie_chats SET jid = ? WHERE jid = ?`, lidStr, pnStr)
	}
	if rewritten > 0 {
		emitEvent("info", map[string]any{"where": "migrate_pn_to_lid", "rewrote": rewritten})
	}
	return nil
}

// execer is anything we can write through — *sql.DB or *sql.Tx. Lets
// put() share its SQL across the single-row and batched (HistorySync)
// paths without re-coding the upsert.
type execer interface {
	ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error)
}

func (s *sessionStore) put(ctx context.Context, m *storedMsg) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := putRow(ctx, tx, m); err != nil {
		return err
	}
	return tx.Commit()
}

func putRow(ctx context.Context, ex execer, m *storedMsg) error {
	if m == nil || m.Proto == nil || m.ID == "" {
		return nil
	}
	stripBulkyFields(m.Proto)
	blob, err := proto.Marshal(m.Proto)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	chat := m.Chat.ToNonAD().String()
	sender := ""
	if !m.Sender.IsEmpty() {
		sender = m.Sender.ToNonAD().String()
	}
	ts := m.Timestamp.Unix()
	isGroup := 0
	if m.Chat.Server == types.GroupServer {
		isGroup = 1
	}
	if _, err := ex.ExecContext(ctx,
		`INSERT OR REPLACE INTO pixie_messages
		   (chat_jid, message_id, sender_jid, from_me, timestamp, text, media_type, proto)
		 VALUES (?,?,?,?,?,?,?,?)`,
		chat, string(m.ID), sender, boolInt(m.FromMe), ts, m.Text, m.MediaType, blob,
	); err != nil {
		return err
	}
	_, err = ex.ExecContext(ctx,
		`INSERT INTO pixie_chats (jid, is_group, last_ts) VALUES (?,?,?)
		 ON CONFLICT(jid) DO UPDATE SET
		   is_group = excluded.is_group,
		   last_ts  = MAX(last_ts, excluded.last_ts)`,
		chat, isGroup, ts,
	)
	return err
}

func (s *sessionStore) get(ctx context.Context, chat types.JID, id types.MessageID) (*storedMsg, bool, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT sender_jid, from_me, timestamp, text, media_type, proto
		   FROM pixie_messages WHERE chat_jid = ? AND message_id = ?`,
		chat.ToNonAD().String(), string(id))
	var (
		sender string
		fromMe int
		ts     int64
		text   string
		mtype  string
		blob   []byte
	)
	if err := row.Scan(&sender, &fromMe, &ts, &text, &mtype, &blob); err != nil {
		if err == sql.ErrNoRows {
			return nil, false, nil
		}
		return nil, false, err
	}
	m := &waE2E.Message{}
	if err := proto.Unmarshal(blob, m); err != nil {
		return nil, false, fmt.Errorf("unmarshal: %w", err)
	}
	senderJID, _ := types.ParseJID(sender)
	return &storedMsg{
		ID: id, Chat: chat.ToNonAD(), Sender: senderJID,
		FromMe: fromMe == 1, Timestamp: time.Unix(ts, 0),
		Text: text, MediaType: mtype, Proto: m,
	}, true, nil
}

func (s *sessionStore) touchChat(ctx context.Context, jid types.JID) error {
	bare := jid.ToNonAD().String()
	isGroup := 0
	if jid.Server == types.GroupServer {
		isGroup = 1
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO pixie_chats (jid, is_group, last_ts) VALUES (?,?,0)
		 ON CONFLICT(jid) DO UPDATE SET is_group = excluded.is_group`,
		bare, isGroup)
	return err
}

func (s *sessionStore) listChats(ctx context.Context) ([]chatEntry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT jid, is_group, last_ts FROM pixie_chats ORDER BY last_ts DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]chatEntry, 0, 64)
	for rows.Next() {
		var jidStr string
		var isGroup int
		var lastTS int64
		if err := rows.Scan(&jidStr, &isGroup, &lastTS); err != nil {
			return nil, err
		}
		jid, perr := types.ParseJID(jidStr)
		if perr != nil {
			continue
		}
		out = append(out, chatEntry{JID: jid, IsGroup: isGroup == 1, LastTS: lastTS})
	}
	return out, rows.Err()
}

// listMessages returns rows ordered newest-first, filtered by chat
// (empty = all) and case-insensitive substring `query`. The text
// match uses sqlite LIKE which is case-insensitive for ASCII; query
// stays case-sensitive for non-ASCII bytes — fine for Korean/CJK
// since case is irrelevant in those scripts.
func (s *sessionStore) listMessages(ctx context.Context, chat types.JID, query string, limit int) ([]*storedMsg, error) {
	if limit <= 0 {
		limit = 200
	}
	conds := make([]string, 0, 2)
	args := make([]any, 0, 3)
	if !chat.IsEmpty() {
		conds = append(conds, "chat_jid = ?")
		args = append(args, chat.ToNonAD().String())
	}
	if query != "" {
		conds = append(conds, "text LIKE ? ESCAPE '\\'")
		args = append(args, "%"+escapeLike(query)+"%")
	}
	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx,
		`SELECT chat_jid, message_id, sender_jid, from_me, timestamp, text, media_type
		   FROM pixie_messages `+where+` ORDER BY timestamp DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]*storedMsg, 0, 64)
	for rows.Next() {
		var chatStr, idStr, senderStr, text, mtype string
		var fromMe int
		var ts int64
		if err := rows.Scan(&chatStr, &idStr, &senderStr, &fromMe, &ts, &text, &mtype); err != nil {
			return nil, err
		}
		chatJID, _ := types.ParseJID(chatStr)
		senderJID, _ := types.ParseJID(senderStr)
		out = append(out, &storedMsg{
			ID: types.MessageID(idStr), Chat: chatJID, Sender: senderJID,
			FromMe: fromMe == 1, Timestamp: time.Unix(ts, 0),
			Text: text, MediaType: mtype,
		})
	}
	return out, rows.Err()
}

// captureMessage converts an inbound *events.Message into a row.
// Outbound capture happens at SendMessage call sites via
// session.recordOutbound, which routes here.
func (s *sessionStore) captureMessage(ctx context.Context, evt *events.Message) {
	if evt == nil || evt.Message == nil || evt.Info.ID == "" {
		return
	}
	text, media := extractTextAndMedia(evt.Message)
	_ = s.put(ctx, &storedMsg{
		ID: types.MessageID(evt.Info.ID), Chat: evt.Info.Chat, Sender: evt.Info.Sender,
		FromMe: evt.Info.IsFromMe, Timestamp: evt.Info.Timestamp,
		Text: text, MediaType: media, Proto: evt.Message,
	})
}

// captureHistorySync ingests the bulk history blob WA pushes per
// pair (INITIAL_BOOTSTRAP, RECENT, top-ups). Re-ingest is idempotent
// via INSERT OR REPLACE. Per conversation: collect distinct PNs
// once → batch LID lookup → run all inserts in one transaction.
// That's the difference between O(N) IPC + O(N) txns and O(1) of
// each, which matters for a 1000-message bootstrap.
func (s *sessionStore) captureHistorySync(ctx context.Context, h *events.HistorySync, dev *store.Device) {
	if h == nil || h.Data == nil {
		return
	}
	for _, conv := range h.Data.GetConversations() {
		chat, err := types.ParseJID(conv.GetID())
		if err != nil {
			continue
		}
		s.ingestConversation(ctx, chat, conv.GetMessages(), dev)
	}
}

func (s *sessionStore) ingestConversation(ctx context.Context, chat types.JID, msgs []*waHistorySync.HistorySyncMsg, dev *store.Device) {
	if len(msgs) == 0 {
		return
	}
	lidMap := batchResolveLIDs(ctx, dev, chat, msgs)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return
	}
	defer tx.Rollback()
	for _, hm := range msgs {
		wm := hm.GetMessage()
		if wm == nil || wm.GetMessage() == nil {
			continue
		}
		key := wm.GetKey()
		if key == nil || key.GetID() == "" {
			continue
		}
		sender := chat
		if p := wm.GetParticipant(); p != "" {
			if pj, err := types.ParseJID(p); err == nil {
				sender = pj
			}
		} else if key.GetFromMe() {
			sender = types.JID{}
		}
		text, media := extractTextAndMedia(wm.GetMessage())
		_ = putRow(ctx, tx, &storedMsg{
			ID:        types.MessageID(key.GetID()),
			Chat:      applyLIDMap(chat, lidMap),
			Sender:    applyLIDMap(sender, lidMap),
			FromMe:    key.GetFromMe(),
			Timestamp: time.Unix(int64(wm.GetMessageTimestamp()), 0),
			Text:      text,
			MediaType: media,
			Proto:     wm.GetMessage(),
		})
	}
	_ = tx.Commit()
}

func batchResolveLIDs(ctx context.Context, dev *store.Device, chat types.JID, msgs []*waHistorySync.HistorySyncMsg) map[string]types.JID {
	if dev == nil {
		return nil
	}
	seen := make(map[string]types.JID, 8)
	add := func(j types.JID) {
		if !j.IsEmpty() && j.Server == types.DefaultUserServer {
			bare := j.ToNonAD()
			seen[bare.String()] = bare
		}
	}
	add(chat)
	for _, hm := range msgs {
		wm := hm.GetMessage()
		if wm == nil {
			continue
		}
		if p := wm.GetParticipant(); p != "" {
			if pj, err := types.ParseJID(p); err == nil {
				add(pj)
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	pns := make([]types.JID, 0, len(seen))
	for _, j := range seen {
		pns = append(pns, j)
	}
	got, err := dev.LIDs.GetManyLIDsForPNs(ctx, pns)
	if err != nil {
		return nil
	}
	out := make(map[string]types.JID, len(got))
	for pn, lid := range got {
		if !lid.IsEmpty() {
			out[pn.ToNonAD().String()] = lid.ToNonAD()
		}
	}
	return out
}

func applyLIDMap(jid types.JID, lidMap map[string]types.JID) types.JID {
	if jid.IsEmpty() || jid.Server != types.DefaultUserServer || lidMap == nil {
		return jid
	}
	if lid, ok := lidMap[jid.ToNonAD().String()]; ok {
		return lid
	}
	return jid
}

func extractTextAndMedia(m *waE2E.Message) (text, media string) {
	switch {
	case m.GetConversation() != "":
		text = m.GetConversation()
	case m.GetExtendedTextMessage() != nil:
		text = m.GetExtendedTextMessage().GetText()
	case m.GetImageMessage() != nil:
		text, media = m.GetImageMessage().GetCaption(), "image"
	case m.GetVideoMessage() != nil:
		text, media = m.GetVideoMessage().GetCaption(), "video"
	case m.GetAudioMessage() != nil:
		media = "audio"
		if m.GetAudioMessage().GetPTT() {
			media = "voice"
		}
	case m.GetDocumentMessage() != nil:
		text, media = m.GetDocumentMessage().GetCaption(), "document"
	case m.GetStickerMessage() != nil:
		media = "sticker"
	case m.GetReactionMessage() != nil:
		text = m.GetReactionMessage().GetText()
	}
	return
}

// stripBulkyFields drops inline thumbnails / waveforms before marshal
// to db — they can be tens of KB per row and we never read them back.
// URL+keys are enough for re-download/forward.
func stripBulkyFields(m *waE2E.Message) {
	if im := m.GetImageMessage(); im != nil {
		im.JPEGThumbnail = nil
	}
	if vm := m.GetVideoMessage(); vm != nil {
		vm.JPEGThumbnail = nil
	}
	if dm := m.GetDocumentMessage(); dm != nil {
		dm.JPEGThumbnail = nil
	}
	if sm := m.GetStickerMessage(); sm != nil {
		sm.PngThumbnail = nil
	}
	if am := m.GetAudioMessage(); am != nil {
		am.Waveform = nil
	}
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(strings.ToLower(s))
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (s *session) installEventHandlers() uint32 {
	return s.client.AddEventHandler(func(evt any) {
		switch e := evt.(type) {
		case *events.PairSuccess:
			s.markPaired()
		case *events.Connected:
			s.markConnected()
		case *events.OfflineSyncCompleted:
			s.markOfflineSynced()
		case *events.Message:
			s.store.captureMessage(s.ctx, e)
		case *events.HistorySync:
			s.store.captureHistorySync(s.ctx, e, s.device)
		case *events.Pin:
			_ = s.store.touchChat(s.ctx, e.JID)
		case *events.Mute:
			_ = s.store.touchChat(s.ctx, e.JID)
		case *events.Archive:
			_ = s.store.touchChat(s.ctx, e.JID)
		case *events.MarkChatAsRead:
			_ = s.store.touchChat(s.ctx, e.JID)
		case *events.Contact:
			_ = s.store.touchChat(s.ctx, e.JID)
		}
	})
}

// wa-bridge: a READ-ONLY WhatsApp bridge.
//
// It links to WhatsApp as a companion device, stores every incoming message in a
// local SQLite file, and offers read commands over that file. It never sends,
// reacts, deletes, marks messages as read or announces presence.
// verify-readonly.ps1 enforces this with an allow-list before every build.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	sqlite "modernc.org/sqlite"
)

const (
	httpAddr  = "127.0.0.1:8377"
	dateFmt   = "02/01/2006"
	tsFmt     = "02/01/2006 15:04"
	maxOutput = 2000
)

var (
	dataDir   string
	cli       *whatsmeow.Client
	container *sqlstore.Container
	db        *sql.DB
	logger    waLog.Logger

	stMu      sync.Mutex
	stStatus  = "starting"
	stQR      string
	stPairing bool
	stSince   = time.Now()
)

// ---------------------------------------------------------------- main

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	dataDir = os.Getenv("WA_DATA")
	if dataDir == "" {
		exe, err := os.Executable()
		if err != nil {
			fatal(err)
		}
		dataDir = filepath.Join(filepath.Dir(exe), "data")
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "media"), 0o700); err != nil {
		fatal(err)
	}
	cmd, args := os.Args[1], os.Args[2:]
	switch cmd {
	case "serve":
		serve()
	case "status":
		cmdStatus()
	case "chats":
		cmdChats(args)
	case "read":
		cmdRead(args)
	case "search":
		cmdSearch(args)
	case "download":
		cmdDownload(args)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Println(`wa-bridge - WhatsApp read-only bridge
  serve                                  run the bridge (background)
  status                                 connection state and counts
  chats [query] [--limit N]              list chats, newest first
  read <chat> [--limit N] [--since dd/mm/yyyy] [--until dd/mm/yyyy]
  search <text> [--chat name] [--limit N]
  download <chat> <message id>           fetch a media file (needs serve)`)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// ---------------------------------------------------------------- database

func dsn(name string, readOnly bool) string {
	p := filepath.ToSlash(filepath.Join(dataDir, name))
	q := "_pragma=busy_timeout(15000)&_pragma=journal_mode(WAL)"
	if name == "session.db" {
		q = "_pragma=foreign_keys(1)&" + q
	}
	if readOnly {
		q = "mode=ro&_pragma=busy_timeout(15000)"
	}
	return "file:" + p + "?" + q
}

func openMessagesDB(readOnly bool) *sql.DB {
	path := filepath.Join(dataDir, "messages.db")
	if readOnly {
		if _, err := os.Stat(path); err != nil {
			fatal(fmt.Errorf("no messages yet (%s missing) - is the bridge set up?", path))
		}
	}
	d, err := sql.Open("sqlite3", dsn("messages.db", readOnly))
	if err != nil {
		fatal(err)
	}
	if readOnly {
		return d
	}
	d.SetMaxOpenConns(1)
	schema := []string{
		`CREATE TABLE IF NOT EXISTS messages(
			chat_jid TEXT NOT NULL, id TEXT NOT NULL, sender_jid TEXT, sender_name TEXT,
			ts INTEGER NOT NULL, from_me INTEGER NOT NULL DEFAULT 0, kind TEXT, text TEXT,
			media_file TEXT, raw BLOB, transcript TEXT, transcript_status TEXT,
			PRIMARY KEY(chat_jid, id))`,
		`CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, ts)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_kind_ts ON messages(kind, ts)`,
		`CREATE TABLE IF NOT EXISTS chats(jid TEXT PRIMARY KEY, name TEXT, is_group INTEGER NOT NULL DEFAULT 0, last_ts INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS contacts(jid TEXT PRIMARY KEY, name TEXT)`,
	}
	for _, s := range schema {
		if _, err := d.Exec(s); err != nil {
			fatal(err)
		}
	}
	return d
}

func init() {
	sql.Register("sqlite3", &sqlite.Driver{})
}

// ---------------------------------------------------------------- serve

func setStatus(s string) {
	stMu.Lock()
	stStatus, stSince = s, time.Now()
	if s == "connected" {
		stQR = ""
	}
	stMu.Unlock()
	fmt.Printf("%s status: %s\n", time.Now().Format(time.RFC3339), s)
}

func serve() {
	// One bridge per account: the port doubles as a lock.
	ln, err := net.Listen("tcp", httpAddr)
	if err != nil {
		fatal(fmt.Errorf("port %s is busy - another bridge is probably running: %w", httpAddr, err))
	}
	logger = waLog.Stdout("wa", "INFO", false)
	ctx := context.Background()

	store.SetOSInfo("Claude (read only)", [3]uint32{1, 0, 0})
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
	store.DeviceProps.RequireFullSync = proto.Bool(true)

	container, err = sqlstore.New(ctx, "sqlite3", dsn("session.db", false), logger.Sub("db"))
	if err != nil {
		fatal(err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		fatal(err)
	}
	db = openMessagesDB(false)
	newClient(device)

	if cli.Store.ID == nil {
		setStatus("waiting_for_qr")
		startPairing()
	} else {
		setStatus("connecting")
		if err := cli.Connect(); err != nil {
			fmt.Println("connect error:", err)
		}
	}

	go func() {
		for range time.Tick(20 * time.Minute) {
			refreshNames()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/status", httpStatus)
	mux.HandleFunc("/qr", httpQR)
	mux.HandleFunc("/qr.png", httpQRPNG)
	mux.HandleFunc("/download", httpDownload)
	srv := &http.Server{Handler: hostGuard(mux), ReadHeaderTimeout: 10 * time.Second}
	fatal(srv.Serve(ln))
}

func newClient(device *store.Device) {
	cli = whatsmeow.NewClient(device, logger.Sub("client"))
	cli.AddEventHandler(onEvent)
}

// startPairing (re)starts the QR flow: Disconnect, then GetQRChannel, then Connect.
func startPairing() {
	stMu.Lock()
	if stPairing {
		stMu.Unlock()
		return
	}
	stPairing, stQR = true, ""
	stMu.Unlock()
	done := func() { stMu.Lock(); stPairing = false; stMu.Unlock() }

	cli.Disconnect()
	if cli.Store.ID != nil || stStatusIs("logged_out") {
		// After being unlinked the old device is gone; pair with a fresh one.
		newClient(container.NewDevice())
	}
	ch, err := cli.GetQRChannel(context.Background())
	if err != nil {
		fmt.Println("qr channel error:", err)
		done()
		return
	}
	if err := cli.Connect(); err != nil {
		fmt.Println("connect error:", err)
		done()
		return
	}
	go func() {
		defer done()
		for item := range ch {
			if item.Event == "code" {
				stMu.Lock()
				stQR = item.Code
				stStatus = "waiting_for_qr"
				stMu.Unlock()
				continue
			}
			fmt.Println("pairing event:", item.Event)
			stMu.Lock()
			stQR = ""
			stMu.Unlock()
			if item.Event == "success" {
				setStatus("paired")
			} else {
				setStatus("qr_" + item.Event)
			}
		}
	}()
}

func stStatusIs(s string) bool {
	stMu.Lock()
	defer stMu.Unlock()
	return stStatus == s
}

func onEvent(evt any) {
	switch v := evt.(type) {
	case *events.Message:
		storeMessage(v, true)
	case *events.HistorySync:
		handleHistory(v)
	case *events.Connected:
		setStatus("connected")
		go refreshNames()
	case *events.Disconnected:
		setStatus("disconnected")
	case *events.LoggedOut:
		setStatus("logged_out")
	}
}

// ---------------------------------------------------------------- storing

var ctxBg = context.Background()

// pn converts a hidden @lid address to a phone-number address when possible.
func pn(j types.JID, alt types.JID) types.JID {
	j = j.ToNonAD()
	if j.Server != types.HiddenUserServer {
		return j
	}
	if !alt.IsEmpty() && alt.Server == types.DefaultUserServer {
		return alt.ToNonAD()
	}
	if cli != nil {
		if p, err := cli.Store.LIDs.GetPNForLID(ctxBg, j); err == nil && !p.IsEmpty() {
			return p.ToNonAD()
		}
	}
	return j
}

func contactName(j types.JID) string {
	if cli == nil {
		return ""
	}
	c, err := cli.Store.Contacts.GetContact(ctxBg, j)
	if err != nil || !c.Found {
		return ""
	}
	for _, n := range []string{c.FullName, c.FirstName, c.BusinessName, c.PushName} {
		if strings.TrimSpace(n) != "" {
			return n
		}
	}
	return ""
}

func knownName(jid string) string {
	var n sql.NullString
	_ = db.QueryRow(`SELECT name FROM contacts WHERE jid=?`, jid).Scan(&n)
	return n.String
}

type mediaRef struct {
	dl  whatsmeow.DownloadableMessage
	ext string
}

func extFromName(name, def string) string {
	if e := filepath.Ext(name); e != "" && len(e) <= 8 {
		return e
	}
	return def
}

func extFromMime(mime, def string) string {
	switch {
	case strings.Contains(mime, "ogg"):
		return ".ogg"
	case strings.Contains(mime, "mp4") && strings.HasPrefix(mime, "audio"):
		return ".m4a"
	case strings.Contains(mime, "mpeg"):
		return ".mp3"
	case strings.Contains(mime, "png"):
		return ".png"
	case strings.Contains(mime, "webp"):
		return ".webp"
	}
	return def
}

// classify returns the message kind, a text rendering and the downloadable part.
func classify(m *waE2E.Message) (kind, text string, media *mediaRef) {
	if m == nil {
		return "", "", nil
	}
	switch {
	case m.GetConversation() != "":
		return "text", m.GetConversation(), nil
	case m.GetExtendedTextMessage() != nil:
		return "text", m.GetExtendedTextMessage().GetText(), nil
	case m.GetImageMessage() != nil:
		x := m.GetImageMessage()
		return "image", x.GetCaption(), &mediaRef{x, extFromMime(x.GetMimetype(), ".jpg")}
	case m.GetVideoMessage() != nil:
		x := m.GetVideoMessage()
		return "video", x.GetCaption(), &mediaRef{x, ".mp4"}
	case m.GetAudioMessage() != nil:
		x := m.GetAudioMessage()
		k := "audio"
		if x.GetPTT() {
			k = "voice"
		}
		return k, fmt.Sprintf("%ds", x.GetSeconds()), &mediaRef{x, extFromMime(x.GetMimetype(), ".ogg")}
	case m.GetDocumentMessage() != nil:
		x := m.GetDocumentMessage()
		t := x.GetFileName()
		if c := x.GetCaption(); c != "" {
			t += " - " + c
		}
		return "document", t, &mediaRef{x, extFromName(x.GetFileName(), ".bin")}
	case m.GetDocumentWithCaptionMessage() != nil:
		return classify(m.GetDocumentWithCaptionMessage().GetMessage())
	case m.GetStickerMessage() != nil:
		return "sticker", "", nil
	case m.GetContactMessage() != nil:
		x := m.GetContactMessage()
		return "contact", x.GetDisplayName() + " " + vcardPhones(x.GetVcard()), nil
	case m.GetContactsArrayMessage() != nil:
		var parts []string
		for _, c := range m.GetContactsArrayMessage().GetContacts() {
			parts = append(parts, c.GetDisplayName()+" "+vcardPhones(c.GetVcard()))
		}
		return "contact", strings.Join(parts, "; "), nil
	case m.GetLocationMessage() != nil:
		x := m.GetLocationMessage()
		return "location", strings.TrimSpace(fmt.Sprintf("%.6f,%.6f %s %s", x.GetDegreesLatitude(), x.GetDegreesLongitude(), x.GetName(), x.GetAddress())), nil
	case m.GetLiveLocationMessage() != nil:
		x := m.GetLiveLocationMessage()
		return "location", fmt.Sprintf("live %.6f,%.6f", x.GetDegreesLatitude(), x.GetDegreesLongitude()), nil
	case m.GetReactionMessage() != nil:
		x := m.GetReactionMessage()
		return "reaction", x.GetText() + " -> #" + x.GetKey().GetID(), nil
	case m.GetPollCreationMessage() != nil || m.GetPollCreationMessageV2() != nil || m.GetPollCreationMessageV3() != nil:
		p := m.GetPollCreationMessage()
		if p == nil {
			p = m.GetPollCreationMessageV2()
		}
		if p == nil {
			p = m.GetPollCreationMessageV3()
		}
		var opts []string
		for _, o := range p.GetOptions() {
			opts = append(opts, o.GetOptionName())
		}
		return "poll", p.GetName() + " [" + strings.Join(opts, " / ") + "]", nil
	case m.GetPollUpdateMessage() != nil:
		return "poll_vote", "", nil
	}
	return "", "", nil
}

var vcardTel = regexp.MustCompile(`(?i)TEL[^:]*:([+0-9 \-]+)`)

func vcardPhones(v string) string {
	var out []string
	for _, m := range vcardTel.FindAllStringSubmatch(v, -1) {
		out = append(out, strings.TrimSpace(m[1]))
	}
	return strings.Join(out, ", ")
}

func skipChat(j types.JID) bool {
	return j.Server == types.BroadcastServer || j.Server == types.NewsletterServer || j.User == "status"
}

func storeMessage(evt *events.Message, live bool) {
	if evt == nil || db == nil {
		return
	}
	info := evt.Info
	if skipChat(info.Chat) {
		return
	}
	var chat types.JID
	if info.IsGroup {
		chat = info.Chat.ToNonAD()
	} else if info.IsFromMe {
		chat = pn(info.Chat, info.RecipientAlt)
	} else {
		chat = pn(info.Chat, info.SenderAlt)
	}
	sender := pn(info.Sender, info.SenderAlt)
	ts := info.Timestamp.Unix()
	msg := evt.Message

	// Edits and deletions arrive as protocol messages.
	if pm := msg.GetProtocolMessage(); pm != nil {
		target := pm.GetKey().GetID()
		switch pm.GetType() {
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			_, text, _ := classify(pm.GetEditedMessage())
			_, _ = db.Exec(`UPDATE messages SET text=? || ' (edited)' WHERE chat_jid=? AND id=?`, text, chat.String(), target)
		case waE2E.ProtocolMessage_REVOKE:
			insertRow(chat, info.ID, sender, senderName(info, sender), ts, info.IsFromMe, "revoke", "deleted #"+target, nil)
			touchChat(chat, info.IsGroup, ts, info)
		}
		return
	}

	kind, text, media := classify(msg)
	if kind == "" {
		return
	}
	var raw []byte
	if media != nil {
		raw, _ = proto.Marshal(msg)
	}
	if evt.IsEdit {
		_, _ = db.Exec(`UPDATE messages SET text=? || ' (edited)' WHERE chat_jid=? AND id=?`, text, chat.String(), info.ID)
		return
	}
	if info.PushName != "" && !info.IsFromMe && knownName(sender.String()) == "" {
		_, _ = db.Exec(`INSERT INTO contacts(jid,name) VALUES(?,?) ON CONFLICT(jid) DO NOTHING`, sender.String(), info.PushName)
	}
	insertRow(chat, info.ID, sender, senderName(info, sender), ts, info.IsFromMe, kind, text, raw)
	touchChat(chat, info.IsGroup, ts, info)

	// Voice notes: fetch right away, before the server link expires.
	if live && kind == "voice" {
		go func(c, id string) {
			if _, err := downloadMedia(c, id); err != nil {
				fmt.Println("voice download failed:", err)
			}
		}(chat.String(), info.ID)
	}
}

func senderName(info types.MessageInfo, sender types.JID) string {
	if info.IsFromMe {
		return "me"
	}
	if n := contactName(sender); n != "" {
		return n
	}
	if n := knownName(sender.String()); n != "" {
		return n
	}
	if info.PushName != "" {
		return info.PushName
	}
	return "+" + sender.User
}

func insertRow(chat types.JID, id string, sender types.JID, sname string, ts int64, fromMe bool, kind, text string, raw []byte) {
	_, err := db.Exec(`INSERT INTO messages(chat_jid,id,sender_jid,sender_name,ts,from_me,kind,text,raw)
		VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(chat_jid,id) DO NOTHING`,
		chat.String(), id, sender.String(), sname, ts, boolInt(fromMe), kind, text, raw)
	if err != nil {
		fmt.Println("db insert error:", err)
	}
}

func touchChat(chat types.JID, isGroup bool, ts int64, info types.MessageInfo) {
	name := ""
	if !isGroup {
		if n := contactName(chat); n != "" {
			name = n
		} else if n := knownName(chat.String()); n != "" {
			name = n
		} else if !info.IsFromMe && info.PushName != "" {
			name = info.PushName
		}
	}
	upsertChat(chat.String(), name, isGroup, ts)
}

func upsertChat(jid, name string, isGroup bool, ts int64) {
	_, err := db.Exec(`INSERT INTO chats(jid,name,is_group,last_ts) VALUES(?,?,?,?)
		ON CONFLICT(jid) DO UPDATE SET
			last_ts=max(chats.last_ts, excluded.last_ts),
			is_group=max(chats.is_group, excluded.is_group),
			name=CASE WHEN excluded.name<>'' THEN excluded.name ELSE chats.name END`,
		jid, name, boolInt(isGroup), ts)
	if err != nil {
		fmt.Println("db chat error:", err)
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func handleHistory(v *events.HistorySync) {
	convs, msgs := 0, 0
	for _, p := range v.Data.GetPushnames() {
		if p.GetPushname() == "" {
			continue
		}
		j, err := types.ParseJID(p.GetID())
		if err != nil {
			continue
		}
		j = pn(j, types.EmptyJID)
		_, _ = db.Exec(`INSERT INTO contacts(jid,name) VALUES(?,?) ON CONFLICT(jid) DO NOTHING`, j.String(), p.GetPushname())
	}
	for _, conv := range v.Data.GetConversations() {
		chatJID, err := types.ParseJID(conv.GetID())
		if err != nil || skipChat(chatJID) {
			continue
		}
		convs++
		if chatJID.Server == types.GroupServer && conv.GetName() != "" {
			upsertChat(chatJID.String(), conv.GetName(), true, 0)
		}
		for _, hm := range conv.GetMessages() {
			evt, err := cli.ParseWebMessage(chatJID, hm.GetMessage())
			if err != nil {
				continue
			}
			storeMessage(evt, false)
			msgs++
		}
	}
	fmt.Printf("%s history sync: %d conversations, %d messages\n", time.Now().Format(time.RFC3339), convs, msgs)
}

func refreshNames() {
	if cli == nil || !cli.IsLoggedIn() {
		return
	}
	if groups, err := cli.GetJoinedGroups(ctxBg); err == nil {
		for _, g := range groups {
			if g.Name != "" {
				upsertChat(g.JID.String(), g.Name, true, 0)
			}
		}
	} else {
		fmt.Println("group names error:", err)
	}
	if all, err := cli.Store.Contacts.GetAllContacts(ctxBg); err == nil {
		for j, c := range all {
			name := ""
			for _, n := range []string{c.FullName, c.FirstName, c.BusinessName, c.PushName} {
				if strings.TrimSpace(n) != "" {
					name = n
					break
				}
			}
			if name == "" {
				continue
			}
			jid := pn(j, types.EmptyJID).String()
			_, _ = db.Exec(`INSERT INTO contacts(jid,name) VALUES(?,?) ON CONFLICT(jid) DO UPDATE SET name=excluded.name`, jid, name)
			_, _ = db.Exec(`UPDATE chats SET name=? WHERE jid=? AND is_group=0`, name, jid)
		}
	}
}

// ---------------------------------------------------------------- media

var safeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

func downloadMedia(chat, id string) (string, error) {
	var raw []byte
	var existing sql.NullString
	err := db.QueryRow(`SELECT raw, media_file FROM messages WHERE chat_jid=? AND id=?`, chat, id).Scan(&raw, &existing)
	if err != nil {
		return "", fmt.Errorf("message not found: %w", err)
	}
	if existing.String != "" {
		if _, err := os.Stat(existing.String); err == nil {
			return existing.String, nil
		}
	}
	if len(raw) == 0 {
		return "", errors.New("message has no media")
	}
	var m waE2E.Message
	if err := proto.Unmarshal(raw, &m); err != nil {
		return "", err
	}
	_, _, media := classify(&m)
	if media == nil {
		return "", errors.New("message has no media")
	}
	if cli == nil || !cli.IsLoggedIn() {
		return "", errors.New("bridge is not connected")
	}
	ctx, cancel := context.WithTimeout(ctxBg, 3*time.Minute)
	defer cancel()
	data, err := cli.Download(ctx, media.dl)
	if err != nil {
		return "", err
	}
	name := safeName.ReplaceAllString(strings.SplitN(chat, "@", 2)[0]+"_"+id, "_") + media.ext
	path := filepath.Join(dataDir, "media", name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return "", err
	}
	_, _ = db.Exec(`UPDATE messages SET media_file=? WHERE chat_jid=? AND id=?`, path, chat, id)
	return path, nil
}

// ---------------------------------------------------------------- http (127.0.0.1 only)

func hostGuard(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != httpAddr && r.Host != "localhost:8377" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func statusInfo() map[string]any {
	stMu.Lock()
	s, since, hasQR := stStatus, stSince, stQR != ""
	stMu.Unlock()
	out := map[string]any{"status": s, "since": since.Format(tsFmt), "qr_ready": hasQR}
	if cli != nil {
		out["logged_in"] = cli.IsLoggedIn()
	}
	var n, voice, pending int64
	var last sql.NullInt64
	_ = db.QueryRow(`SELECT count(*), max(ts) FROM messages`).Scan(&n, &last)
	week := time.Now().AddDate(0, 0, -7).Unix()
	_ = db.QueryRow(`SELECT count(*), coalesce(sum(CASE WHEN transcript IS NULL AND coalesce(transcript_status,'') NOT LIKE 'gave_up%' THEN 1 ELSE 0 END),0)
		FROM messages WHERE kind IN ('voice','audio') AND ts>=?`, week).Scan(&voice, &pending)
	out["messages"] = n
	out["voice_notes_7d"] = voice
	out["voice_pending_7d"] = pending
	if last.Valid {
		out["last_message"] = time.Unix(last.Int64, 0).Format(tsFmt)
	}
	return out
}

func httpStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(statusInfo())
}

func httpQR(w http.ResponseWriter, r *http.Request) {
	stMu.Lock()
	s, code, pairing := stStatus, stQR, stPairing
	stMu.Unlock()
	if cli != nil && cli.IsLoggedIn() {
		writePage(w, false, `<h2>מחובר ✔</h2><p>WhatsApp מקושר. אפשר לסגור את הדף.</p>`)
		return
	}
	if code != "" {
		writePage(w, true, `<h2>סרוק את הקוד</h2>
<p>בטלפון: WhatsApp ← הגדרות ← מכשירים מקושרים ← קישור מכשיר</p>
<img src="/qr.png?t=`+strconv.FormatInt(time.Now().UnixNano(), 10)+`" width="320" height="320" alt="QR">
<p style="color:#666">הקוד מתחלף לבד. השאר את הטלפון פתוח כמה דקות אחרי הסריקה.</p>`)
		return
	}
	if !pairing && (cli == nil || cli.Store.ID == nil || s == "logged_out") {
		go startPairing()
	}
	writePage(w, true, `<h2>מכין קוד…</h2><p>מצב: `+s+`</p>`)
}

func writePage(w http.ResponseWriter, refresh bool, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	meta := ""
	if refresh {
		meta = `<meta http-equiv="refresh" content="4">`
	}
	fmt.Fprintf(w, `<!DOCTYPE html><html dir="rtl" lang="he"><head><meta charset="utf-8">%s<title>WhatsApp - Claude (read only)</title>
<style>body{font-family:system-ui,sans-serif;text-align:center;padding:40px}</style></head><body>%s</body></html>`, meta, body)
}

func httpQRPNG(w http.ResponseWriter, r *http.Request) {
	stMu.Lock()
	code := stQR
	stMu.Unlock()
	if code == "" {
		http.Error(w, "no qr", http.StatusNotFound)
		return
	}
	png, err := qrcode.Encode(code, qrcode.Medium, 512)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "image/png")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(png)
}

func httpDownload(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	chat, id := r.URL.Query().Get("chat"), r.URL.Query().Get("id")
	if chat == "" || id == "" {
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "chat and id are required"})
		return
	}
	path, err := downloadMedia(chat, id)
	if err != nil {
		w.WriteHeader(500)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]string{"path": path})
}

// ---------------------------------------------------------------- read commands

type opts struct {
	pos   []string
	limit int
	since int64
	until int64
	chat  string
}

func parseArgs(args []string, defLimit int) opts {
	o := opts{limit: defLimit, until: 1 << 62}
	for i := 0; i < len(args); i++ {
		a := args[i]
		next := func() string {
			if i+1 >= len(args) {
				fatal(fmt.Errorf("%s needs a value", a))
			}
			i++
			return args[i]
		}
		switch a {
		case "--limit":
			n, err := strconv.Atoi(next())
			if err != nil || n < 1 {
				fatal(errors.New("--limit must be a positive number"))
			}
			o.limit = min(n, maxOutput)
		case "--since":
			o.since = parseDate(next()).Unix()
		case "--until":
			o.until = parseDate(next()).AddDate(0, 0, 1).Unix() // whole day included
		case "--chat":
			o.chat = next()
		default:
			o.pos = append(o.pos, a)
		}
	}
	return o
}

func parseDate(s string) time.Time {
	for _, f := range []string{"02/01/2006", "2/1/2006", "2006-01-02"} {
		if t, err := time.ParseInLocation(f, s, time.Local); err == nil {
			return t
		}
	}
	fatal(fmt.Errorf("bad date %q - use dd/mm/yyyy", s))
	return time.Time{}
}

func chatLabel(jid string, name sql.NullString, isGroup int) string {
	n := name.String
	if n == "" {
		if strings.HasSuffix(jid, "@s.whatsapp.net") {
			n = "+" + strings.TrimSuffix(jid, "@s.whatsapp.net")
		} else {
			n = jid
		}
	}
	if isGroup == 1 {
		n += " (group)"
	}
	return n
}

// findChat resolves a name, phone or JID to exactly one chat.
func findChat(q string) string {
	if strings.Contains(q, "@") {
		return q
	}
	digits := strings.TrimLeft(strings.NewReplacer(" ", "", "-", "").Replace(q), "+")
	if _, err := strconv.ParseUint(digits, 10, 64); err == nil && len(digits) >= 7 {
		if strings.HasPrefix(digits, "0") {
			digits = "972" + digits[1:]
		}
		var j string
		if db.QueryRow(`SELECT jid FROM chats WHERE jid LIKE ?`, "%"+digits+"%").Scan(&j) == nil {
			return j
		}
	}
	rows, err := db.Query(`SELECT c.jid, coalesce(nullif(c.name,''), ct.name, ''), c.is_group, c.last_ts
		FROM chats c LEFT JOIN contacts ct ON ct.jid=c.jid
		WHERE c.name LIKE ? OR ct.name LIKE ? OR c.jid LIKE ?
		ORDER BY c.last_ts DESC LIMIT 30`, "%"+q+"%", "%"+q+"%", "%"+q+"%")
	if err != nil {
		fatal(err)
	}
	defer rows.Close()
	type hit struct {
		jid, name string
		group     int
		ts        int64
	}
	var hits []hit
	for rows.Next() {
		var h hit
		_ = rows.Scan(&h.jid, &h.name, &h.group, &h.ts)
		hits = append(hits, h)
	}
	if len(hits) == 1 {
		return hits[0].jid
	}
	for _, h := range hits {
		if strings.EqualFold(strings.TrimSpace(h.name), strings.TrimSpace(q)) {
			return h.jid
		}
	}
	if len(hits) == 0 {
		fmt.Printf("No chat matches %q. Try `chats` with a shorter query.\n", q)
		os.Exit(1)
	}
	fmt.Printf("Several chats match %q - pick one (use the id):\n", q)
	for _, h := range hits {
		fmt.Printf("  %s | %s | %s\n", fmtTS(h.ts), chatLabel(h.jid, sql.NullString{String: h.name, Valid: true}, h.group), h.jid)
	}
	os.Exit(1)
	return ""
}

func fmtTS(ts int64) string {
	if ts <= 0 {
		return "--/--/---- --:--"
	}
	return time.Unix(ts, 0).Format(tsFmt)
}

func cmdStatus() {
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://" + httpAddr + "/status")
	if err == nil {
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		var m map[string]any
		if json.Unmarshal(b, &m) == nil {
			keys := make([]string, 0, len(m))
			for k := range m {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Printf("%s: %v\n", k, m[k])
			}
			return
		}
	}
	fmt.Println("status: bridge_not_running")
	fmt.Println("hint: start it with start-hidden.vbs (Windows) or `wa-bridge serve`")
	if _, err := os.Stat(filepath.Join(dataDir, "messages.db")); err == nil {
		db = openMessagesDB(true)
		var n int64
		var last sql.NullInt64
		_ = db.QueryRow(`SELECT count(*), max(ts) FROM messages`).Scan(&n, &last)
		fmt.Printf("messages: %d\nlast_message: %s\n", n, fmtTS(last.Int64))
	}
}

func cmdChats(args []string) {
	o := parseArgs(args, 30)
	db = openMessagesDB(true)
	q := "%" + strings.Join(o.pos, " ") + "%"
	rows, err := db.Query(`SELECT c.jid, coalesce(nullif(c.name,''), ct.name), c.is_group, c.last_ts,
			(SELECT count(*) FROM messages m WHERE m.chat_jid=c.jid)
		FROM chats c LEFT JOIN contacts ct ON ct.jid=c.jid
		WHERE c.name LIKE ? OR ct.name LIKE ? OR c.jid LIKE ?
		ORDER BY c.last_ts DESC LIMIT ?`, q, q, q, o.limit)
	if err != nil {
		fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var jid string
		var name sql.NullString
		var g int
		var ts, n int64
		_ = rows.Scan(&jid, &name, &g, &ts, &n)
		fmt.Printf("%s | %s | %d msgs | %s\n", fmtTS(ts), chatLabel(jid, name, g), n, jid)
	}
}

func printRows(rows *sql.Rows, withChat bool) {
	defer rows.Close()
	var out []string
	for rows.Next() {
		var chat, id, kind string
		var sname, text, file, tr, trs, cname sql.NullString
		var ts int64
		var fromMe, g int
		_ = rows.Scan(&chat, &id, &sname, &ts, &fromMe, &kind, &text, &file, &tr, &trs, &cname, &g)
		var b strings.Builder
		b.WriteString(fmtTS(ts))
		if withChat {
			b.WriteString(" | " + chatLabel(chat, cname, g))
		}
		who := sname.String
		if fromMe == 1 {
			who = "me"
		}
		b.WriteString(" | " + who + " | " + kind)
		if text.String != "" {
			b.WriteString(" | " + strings.ReplaceAll(text.String, "\n", " ⏎ "))
		}
		if kind == "voice" || kind == "audio" {
			switch {
			case tr.String != "":
				b.WriteString(" | transcript: " + strings.ReplaceAll(tr.String, "\n", " "))
			case strings.HasPrefix(trs.String, "gave_up"):
				b.WriteString(" | transcript: (failed)")
			default:
				b.WriteString(" | transcript: (pending)")
			}
		}
		if file.String != "" {
			b.WriteString(" | file: " + file.String)
		}
		b.WriteString(" #" + id)
		out = append(out, b.String())
	}
	if len(out) == 0 {
		fmt.Println("(no messages)")
	}
	for i := len(out) - 1; i >= 0; i-- { // oldest first
		fmt.Println(out[i])
	}
}

// The sender's name is looked up again on every read (contacts are refreshed
// every 20 minutes), falling back to the name stored when the message arrived.
const rowCols = `m.chat_jid, m.id,
	CASE WHEN coalesce(sc.name,'')<>'' THEN sc.name ELSE m.sender_name END, m.ts, m.from_me, m.kind, m.text, m.media_file, m.transcript, m.transcript_status,
	coalesce(nullif(c.name,''), ct.name), coalesce(c.is_group,0)
	FROM messages m LEFT JOIN chats c ON c.jid=m.chat_jid LEFT JOIN contacts ct ON ct.jid=m.chat_jid
	LEFT JOIN contacts sc ON sc.jid=m.sender_jid`

func cmdRead(args []string) {
	o := parseArgs(args, 50)
	if len(o.pos) == 0 {
		fatal(errors.New("usage: read <chat> [--limit N] [--since dd/mm/yyyy] [--until dd/mm/yyyy]"))
	}
	db = openMessagesDB(true)
	chat := findChat(strings.Join(o.pos, " "))
	var name sql.NullString
	var g int
	_ = db.QueryRow(`SELECT coalesce(nullif(c.name,''), ct.name), c.is_group FROM chats c LEFT JOIN contacts ct ON ct.jid=c.jid WHERE c.jid=?`, chat).Scan(&name, &g)
	fmt.Printf("== %s (%s)\n", chatLabel(chat, name, g), chat)
	rows, err := db.Query(`SELECT `+rowCols+` WHERE m.chat_jid=? AND m.ts>=? AND m.ts<? ORDER BY m.ts DESC LIMIT ?`,
		chat, o.since, o.until, o.limit)
	if err != nil {
		fatal(err)
	}
	printRows(rows, false)
}

func cmdSearch(args []string) {
	o := parseArgs(args, 50)
	if len(o.pos) == 0 {
		fatal(errors.New("usage: search <text> [--chat name] [--limit N]"))
	}
	db = openMessagesDB(true)
	q := "%" + strings.Join(o.pos, " ") + "%"
	query := `SELECT ` + rowCols + ` WHERE (m.text LIKE ? OR m.transcript LIKE ?)`
	params := []any{q, q}
	if o.chat != "" {
		query += ` AND m.chat_jid=?`
		params = append(params, findChat(o.chat))
	}
	query += ` ORDER BY m.ts DESC LIMIT ?`
	params = append(params, o.limit)
	rows, err := db.Query(query, params...)
	if err != nil {
		fatal(err)
	}
	printRows(rows, true)
}

func cmdDownload(args []string) {
	if len(args) != 2 {
		fatal(errors.New("usage: download <chat> <message id>"))
	}
	db = openMessagesDB(true)
	chat := findChat(args[0])
	db.Close()
	c := http.Client{Timeout: 4 * time.Minute}
	resp, err := c.Get("http://" + httpAddr + "/download?chat=" + url.QueryEscape(chat) + "&id=" + url.QueryEscape(strings.TrimPrefix(args[1], "#")))
	if err != nil {
		fatal(errors.New("the bridge is not running - start it first (start-hidden.vbs or `wa-bridge serve`)"))
	}
	defer resp.Body.Close()
	var m map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&m)
	if m["error"] != "" {
		fatal(errors.New(m["error"]))
	}
	fmt.Println(m["path"])
}

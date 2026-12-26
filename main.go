// astrachat-gm: the Google Messages (SMS and RCS) helper of AstraChat.
//
// Copyright (C) 2026 Astraloo. Licensed under the GNU Affero General Public License v3.0 (see LICENSE): it is built
// with libgm from mautrix-gmessages (AGPL-3.0).
//
// AstraChat starts it as a separate process and talks to it over stdin/stdout, one JSON object per line. It connects
// to Google Messages on the owner's phone the way messages.google.com does: the phone stays the device that sends and
// receives, this helper is a paired web client. Pairing uses the owner's Google account (the cookies of the
// accounts.google.com sign-in made in AstraChat's window) and an emoji the owner taps in Google Messages. The session
// (keys, tokens and those cookies) goes back to AstraChat, which keeps it in the system's secret store and sends it
// again at every start; this helper never writes it to disk. Nothing is logged, nothing goes to stderr.
//
// Requests:  {"id":"1","cmd":"pair","cookies":{"SID":"...",...},"botguard":"<JSON from botguard.js or empty>","dns":[...]}
//
//	  -> {"emoji":"🦊"}   then {"event":"paired","session":{...}} and the helper connects, or
//	     {"event":"pairFailed","reason":"INCORRECT_EMOJI"|"CANCELLED"|"TIMEOUT"|"SUPERSEDED"|"FAILED"}
//	  a "pair" answered ATTESTATION_REQUIRED is sent again with "botguard" filled in and "retry":true
//	{"id":"9","cmd":"botguardScript"}   -> {"script":"..."}  (run in the sign-in window at messages.google.com; it
//	  resolves to {"botguard_token":"<JSON>"}, that JSON is the "botguard" of the retry)
//	{"id":"2","cmd":"start","session":{...},"dns":[...]}
//	{"id":"3","cmd":"send","conversation":"...","text":"...","tmpId":"<UUID>","replyTo":"<message id or empty>"}
//	  -> {"tmpId":"..."}  (the message itself comes back as a "message" event carrying the same "tmpId", possibly
//	  before this answer: AstraChat names it to know it either way)
//	{"id":"10","cmd":"sendMedia","conversation":"...","name":"IMG.jpg","mime":"image/jpeg","data":"<base64>","text":"",
//	  "tmpId":"<UUID>","replyTo":""}   -> {"tmpId":"..."}  (the file goes to Google's storage encrypted, the phone
//	  sends it on as RCS or MMS; "text" is its caption, in the same message)
//	{"id":"11","cmd":"download","ref":"<a message's media ref>"}   -> {"data":"<base64>","mime":"..."}  (the full
//	  picture or film; when the phone has not sent it to Google yet it is asked for, the small preview otherwise)
//	  A large file comes in parts of 4 MiB: "offset" asks for the next one, the answers carry the whole "size". With
//	  "stream":true and the message's "size" a part is answered while the rest is still being fetched.
//	{"id":"12","cmd":"typing","conversation":"...","typing":true}   (the owner writes in this conversation, RCS only)
//	{"id":"4","cmd":"markRead","conversation":"...","message":"<newest message id>"}
//	{"id":"5","cmd":"history","conversation":"...","count":50}   -> {"messages":[...]}  (newest first)
//	{"id":"6","cmd":"chats","count":100}   -> {"chats":[...]}
//	{"id":"7","cmd":"dns","dns":["..."],"reconnect":true}   (Android: the phone's network changed, see dns.go)
//	{"id":"8","cmd":"logout"}   (unpairs this web client from the phone)
//
// Answers:   {"id":"1","ok":true,...} or {"id":"1","ok":false,"error":"CODE"}
// Events:    {"event":"connected"} {"event":"disconnected"} {"event":"problem","reason":"CODE"}
//
//	{"event":"phone","online":false}            (the phone stopped answering; messages wait until it is back)
//	{"event":"session","session":{...}}         (tokens or cookies were refreshed; AstraChat stores them again)
//	{"event":"loggedOut"}                       (unpaired on the phone or the Google sign-in ended)
//	{"event":"defaultSms","default":false}      (Google Messages is not the phone's SMS app, nothing gets through)
//	{"event":"chat",...}                        (a conversation, see chatJSON)
//	{"event":"message",...}                     (a message, see messageJSON; the same id again means a new status)
//	{"event":"typing","conversation":"...","number":"+48...","typing":true}   (someone writes, RCS; false: stopped)
//
// Closing stdin disconnects and ends the helper.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// maxLine: one request; a part of a file to send comes as base64 (a third larger), everything else is far below this.
const maxLine = downloadPart/3*4 + 2<<20

// mediaTimeout: a file of up to maxMedia sent on a slow network (a received one gets twice as long); AstraChat waits ten
// minutes for the answer.
const mediaTimeout = 4 * time.Minute

type request struct {
	ID           string            `json:"id"`
	Cmd          string            `json:"cmd"`
	Cookies      map[string]string `json:"cookies,omitempty"`
	BotGuard     string            `json:"botguard,omitempty"`
	Retry        bool              `json:"retry,omitempty"`
	Session      json.RawMessage   `json:"session,omitempty"`
	Conversation string            `json:"conversation,omitempty"`
	Text         string            `json:"text,omitempty"`
	ReplyTo      string            `json:"replyTo,omitempty"`
	Message      string            `json:"message,omitempty"`
	Count        int               `json:"count,omitempty"`
	DNS          []string          `json:"dns,omitempty"`
	Reconnect    bool              `json:"reconnect,omitempty"`
	TmpID        string            `json:"tmpId,omitempty"`
	Name         string            `json:"name,omitempty"`
	Mime         string            `json:"mime,omitempty"`
	Data         string            `json:"data,omitempty"`
	Ref          string            `json:"ref,omitempty"`
	Offset       int64             `json:"offset,omitempty"` // "download", "upload": the part of a large file from here
	Stream       bool              `json:"stream,omitempty"` // "download": answer the part as soon as it is here (see stream.go)
	Upload       string            `json:"upload,omitempty"` // "upload", "sendMedia": the file to send, sent in parts before
	Size         int64             `json:"size,omitempty"`   // "upload", "download" with "stream": the whole file's size
	Typing       bool              `json:"typing,omitempty"`
}

// conv: what sending into a conversation needs, kept from its last "chat".
type conv struct {
	outgoingID string
	rcs        bool
	autoMode   bool
}

type helper struct {
	outLock sync.Mutex
	out     *json.Encoder
	ctx     context.Context

	lock     sync.Mutex
	client   *libgm.Client
	pairAuth *libgm.AuthData // waits for the BotGuard retry of a "pair" answered ATTESTATION_REQUIRED
	pairing  context.CancelFunc
	convs    map[string]conv
	sims     map[string]*gmproto.SIMCard // by the SIM's own participant id
	self     map[string]bool             // the owner's participant ids
}

func main() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	h := &helper{
		out:   json.NewEncoder(os.Stdout),
		ctx:   ctx,
		convs: map[string]conv{},
		sims:  map[string]*gmproto.SIMCard{},
		self:  map[string]bool{"1": true},
	}
	h.out.SetEscapeHTML(false)

	var running sync.WaitGroup
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 64*1024), maxLine)
	for in.Scan() {
		var req request
		line := bytes.TrimPrefix(in.Bytes(), []byte("\xef\xbb\xbf")) // .NET may put a UTF-8 BOM before the first line
		if err := json.Unmarshal(line, &req); err != nil || req.ID == "" {
			continue
		}
		if req.Cmd == "pair" || req.Cmd == "start" {
			h.handle(req) // in order: everything else reads h.client, which these set
			continue
		}
		running.Add(1)
		go func() {
			defer running.Done()
			h.handle(req)
		}()
	}

	done := make(chan struct{})
	go func() { running.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	h.lock.Lock()
	if h.pairing != nil {
		h.pairing()
	}
	if h.client != nil {
		h.client.Disconnect()
	}
	h.lock.Unlock()
}

func (h *helper) write(v any) {
	h.outLock.Lock()
	defer h.outLock.Unlock()
	_ = h.out.Encode(v)
}

func (h *helper) reply(id string, fields map[string]any) {
	m := map[string]any{"id": id, "ok": true}
	for k, v := range fields {
		m[k] = v
	}
	h.write(m)
}

func (h *helper) fail(id, code string) {
	h.write(map[string]any{"id": id, "ok": false, "error": code})
}

func (h *helper) event(name string, fields map[string]any) {
	m := map[string]any{"event": name}
	for k, v := range fields {
		m[k] = v
	}
	h.write(m)
}

func (h *helper) current() *libgm.Client {
	h.lock.Lock()
	defer h.lock.Unlock()
	return h.client
}

func (h *helper) handle(req request) {
	switch req.Cmd {
	case "pair":
		useDNS(req.DNS)
		h.pair(req)
	case "start":
		useDNS(req.DNS)
		h.start(req)
	case "dns":
		useDNS(req.DNS)
		if req.Reconnect {
			if c := h.current(); c != nil {
				c.Disconnect()
				go h.connect(c)
			}
		}
		h.reply(req.ID, nil)
	case "send":
		h.send(req)
	case "sendMedia":
		h.sendMedia(req)
	case "download":
		h.download(req)
	case "upload":
		h.upload(req)
	case "typing":
		h.typing(req)
	case "markRead":
		c := h.current()
		if c == nil {
			h.fail(req.ID, "NOT_STARTED")
			return
		}
		if err := c.MarkRead(h.ctx, req.Conversation, req.Message); err != nil {
			h.fail(req.ID, "MARK_READ_FAILED")
			return
		}
		h.reply(req.ID, nil)
	case "botguardScript":
		// libgm's script for the sign-in window: it makes the BotGuard token in messages.google.com itself.
		h.reply(req.ID, map[string]any{"script": libgm.BotGuardExtractJS})
	case "history":
		h.history(req)
	case "chats":
		h.chats(req)
	case "logout":
		c := h.current()
		if c == nil {
			h.fail(req.ID, "NOT_STARTED")
			return
		}
		if err := c.Unpair(h.ctx); err != nil {
			h.fail(req.ID, "LOGOUT_FAILED")
			return
		}
		c.Disconnect()
		h.reply(req.ID, nil)
	default:
		h.fail(req.ID, "UNKNOWN_COMMAND")
	}
}

func newClient(ad *libgm.AuthData) *libgm.Client {
	c := libgm.NewClient(ad, nil, zerolog.Nop(), exhttp.ClientSettings{})
	details := proto.Clone(util.BrowserDetailsMessage).(*gmproto.BrowserDetails)
	details.OS = "AstraChat"
	c.BrowserDetails = details
	return c
}

// ---- pairing ----

func (h *helper) pair(req request) {
	h.lock.Lock()
	started := h.client != nil
	retryAuth := h.pairAuth
	h.pairAuth = nil
	if h.pairing != nil {
		h.pairing()
		h.pairing = nil
	}
	h.lock.Unlock()
	if started {
		h.fail(req.ID, "ALREADY_STARTED")
		return
	}
	token, err := libgm.ParseBotGuardToken(req.BotGuard)
	if _, ok := errors.AsType[libgm.BotGuardClientError](err); ok {
		h.fail(req.ID, "ATTESTATION_FAILED")
		return
	} else if err != nil {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	var ad *libgm.AuthData
	if req.Retry && retryAuth != nil && token != nil {
		ad = retryAuth
		token.Token.IsRetry = 1
	} else {
		if !hasCookies(req.Cookies) {
			h.fail(req.ID, "NO_COOKIES")
			return
		}
		ad = libgm.NewAuthData()
		ad.Cookies = req.Cookies
	}
	c := newClient(ad)
	c.SetEventHandler(func(any) {})
	if err := c.FetchConfig(h.ctx); err != nil {
		h.fail(req.ID, "CONFIG_FAILED")
		return
	}
	bgCtx, cancel := context.WithCancel(h.ctx)
	emoji, sess, err := c.StartGaiaPairing(h.ctx, bgCtx, token)
	if err != nil {
		cancel()
		c.Disconnect()
		code := "PAIR_FAILED"
		switch {
		case errors.Is(err, libgm.ErrNoDevicesFound):
			code = "NO_DEVICES"
		case errors.Is(err, libgm.ErrPhoneNotFound):
			code = "PHONE_NOT_FOUND"
		case errors.Is(err, libgm.ErrPhoneInactive):
			code = "PHONE_INACTIVE"
		case errors.Is(err, libgm.ErrPairingInitTimeout):
			code = "PHONE_NOT_RESPONDING"
		case errors.Is(err, events.ErrAttestationRequired):
			code = "ATTESTATION_REQUIRED"
			if token == nil {
				h.lock.Lock()
				h.pairAuth = ad
				h.lock.Unlock()
			}
		case errors.Is(err, events.ErrCallerNoPermission):
			code = "NO_PERMISSION"
		}
		h.fail(req.ID, code)
		return
	}
	h.lock.Lock()
	h.pairing = cancel
	h.lock.Unlock()
	h.reply(req.ID, map[string]any{"emoji": emoji})

	go func() {
		defer cancel()
		_, err := c.FinishGaiaPairing(bgCtx, sess)
		h.lock.Lock()
		h.pairing = nil
		h.lock.Unlock()
		if err != nil {
			c.Disconnect()
			reason := "FAILED"
			switch {
			case errors.Is(err, libgm.ErrIncorrectEmoji):
				reason = "INCORRECT_EMOJI"
			case errors.Is(err, libgm.ErrPairingCancelled), errors.Is(err, context.Canceled):
				reason = "CANCELLED"
			case errors.Is(err, libgm.ErrPairingTimeout):
				reason = "TIMEOUT"
			case errors.Is(err, libgm.ErrPairingSuperseded):
				reason = "SUPERSEDED"
			}
			h.event("pairFailed", map[string]any{"reason": reason})
			return
		}
		h.event("paired", map[string]any{"session": c.AuthData})
		h.use(c)
		h.connect(c)
	}()
}

func hasCookies(cookies map[string]string) bool {
	for _, name := range libgm.RequiredCookies {
		if cookies[name] == "" {
			return false
		}
	}
	return true
}

// ---- running ----

func (h *helper) start(req request) {
	if h.current() != nil {
		h.fail(req.ID, "ALREADY_STARTED")
		return
	}
	ad := libgm.NewAuthData()
	if len(req.Session) == 0 || json.Unmarshal(req.Session, ad) != nil {
		h.fail(req.ID, "BAD_SESSION")
		return
	}
	if ad.TachyonAuthToken == nil || !ad.HasCookies() {
		h.fail(req.ID, "NOT_PAIRED")
		return
	}
	c := newClient(ad)
	h.use(c)
	h.reply(req.ID, nil)
	go h.connect(c)
}

func (h *helper) use(c *libgm.Client) {
	c.SetEventHandler(h.onEvent)
	h.lock.Lock()
	h.client = c
	h.lock.Unlock()
}

func (h *helper) connect(c *libgm.Client) {
	if err := c.FetchConfig(h.ctx); err == nil && c.Config.GetDeviceInfo().GetEmail() == "" {
		h.event("loggedOut", nil)
		return
	}
	if err := c.Connect(h.ctx); err != nil {
		if isLoggedOut(err) {
			h.event("loggedOut", nil)
			return
		}
		h.event("problem", map[string]any{"reason": "CONNECT_FAILED"})
	}
}

func isLoggedOut(err error) bool {
	var reqErr events.RequestError
	if errors.As(err, &reqErr) && reqErr.Data != nil && (reqErr.Data.Type == 16 || reqErr.Data.Type == 7) {
		return true // UNAUTHENTICATED / PERMISSION_DENIED: the pairing or the Google sign-in is gone
	}
	var httpErr events.HTTPError
	return errors.As(err, &httpErr) && (httpErr.Resp.StatusCode == 401 || httpErr.Resp.StatusCode == 403)
}

func (h *helper) onEvent(raw any) {
	switch evt := raw.(type) {
	case *events.ClientReady:
		h.event("connected", nil)
		for _, c := range evt.Conversations {
			h.chat(c)
		}
	case *events.ListenRecovered:
		h.event("connected", nil)
	case *events.ListenTemporaryError:
		h.event("disconnected", nil)
	case *events.ListenFatalError:
		if isLoggedOut(evt.Error) {
			h.event("loggedOut", nil)
		} else {
			h.event("problem", map[string]any{"reason": "CONNECTION_LOST"})
		}
	case *events.PhoneNotResponding:
		h.event("phone", map[string]any{"online": false})
	case *events.PhoneRespondingAgain:
		h.event("phone", map[string]any{"online": true})
	case *events.AuthTokenRefreshed, *events.CookiesUpdated:
		if c := h.current(); c != nil {
			h.event("session", map[string]any{"session": c.AuthData})
		}
	case *events.GaiaLoggedOut, *gmproto.RevokePairData:
		h.event("loggedOut", nil)
	case *gmproto.Settings:
		h.settings(evt)
	case *gmproto.Conversation:
		h.chat(evt)
	case *gmproto.TypingData:
		if evt.GetConversationID() != "" {
			h.event("typing", map[string]any{
				"conversation": evt.GetConversationID(),
				"number":       evt.GetUser().GetNumber(),
				"typing":       evt.GetType() == gmproto.TypingTypes_STARTED_TYPING,
			})
		}
	case *libgm.WrappedMessage:
		if m := h.messageJSON(evt.Message); m != nil {
			m["old"] = evt.IsOld
			h.event("message", m)
		}
	}
}

func (h *helper) settings(s *gmproto.Settings) {
	h.lock.Lock()
	for _, sim := range s.GetSIMCards() {
		if id := sim.GetSIMParticipant().GetID(); id != "" {
			h.sims[id] = sim
			h.self[id] = true
		}
	}
	h.lock.Unlock()
	if c := h.current(); c != nil {
		go func() {
			ctx, cancel := context.WithTimeout(h.ctx, 30*time.Second)
			defer cancel()
			if resp, err := c.IsBugleDefault(ctx); err == nil {
				h.event("defaultSms", map[string]any{"default": resp.GetSuccess()})
			}
		}()
	}
}

// ---- conversations and messages ----

func (h *helper) chat(c *gmproto.Conversation) {
	h.event("chat", h.chatJSON(c))
}

// chatJSON: "conversation" id, "name", "group", "rcs", "readOnly", "unread", "time" (ms of the newest message),
// "participants":[{"id","name","number"}] (without the owner), "archived".
func (h *helper) chatJSON(c *gmproto.Conversation) map[string]any {
	h.lock.Lock()
	h.convs[c.GetConversationID()] = conv{
		outgoingID: c.GetDefaultOutgoingID(),
		rcs:        c.GetType() == gmproto.ConversationType_RCS,
		autoMode:   c.GetSendMode() == gmproto.ConversationSendMode_SEND_MODE_AUTO,
	}
	var people []map[string]any
	for _, p := range c.GetParticipants() {
		if p.GetIsMe() {
			if id := p.GetID().GetParticipantID(); id != "" {
				h.self[id] = true
			}
			continue
		}
		people = append(people, map[string]any{
			"id":     p.GetID().GetParticipantID(),
			"name":   p.GetFullName(),
			"number": p.GetFormattedNumber(),
		})
	}
	h.lock.Unlock()
	return map[string]any{
		"conversation": c.GetConversationID(),
		"name":         c.GetName(),
		"group":        c.GetIsGroupChat(),
		"rcs":          c.GetType() == gmproto.ConversationType_RCS,
		"readOnly":     c.GetReadOnly(),
		"unread":       c.GetUnread(),
		"time":         c.GetLastMessageTimestamp() / 1000,
		"participants": people,
		"archived":     c.GetStatus() == gmproto.ConversationStatus_ARCHIVED,
		"deleted":      c.GetStatus() == gmproto.ConversationStatus_DELETED,
	}
}

// messageJSON: "conversation", "messageId", "tmpId", "fromMe", "sender" (participant id), "senderName", "time" (ms),
// "text", "kind" ("text", "media" or "deleted"), "status", "replyTo". nil for the conversation's notices
// (joined, left, switched to RCS...).
func (h *helper) messageJSON(m *gmproto.Message) map[string]any {
	st := m.GetMessageStatus().GetStatus()
	if st >= 200 {
		return nil
	}
	var text strings.Builder
	media := false
	var files []map[string]any
	for _, info := range m.GetMessageInfo() {
		if mc := info.GetMessageContent(); mc != nil && mc.GetContent() != "" {
			if text.Len() > 0 {
				text.WriteString("\n")
			}
			text.WriteString(mc.GetContent())
		}
		if mc := info.GetMediaContent(); mc != nil {
			media = true
			if f := mediaJSON(m.GetMessageID(), info.GetActionMessageID(), mc); f != nil {
				files = append(files, f)
			}
		}
	}
	kind := "text"
	switch {
	case st == gmproto.MessageStatusType_OUTGOING_DELETED || st == gmproto.MessageStatusType_INCOMING_DELETED:
		kind = "deleted"
	case media:
		kind = "media"
	}
	h.lock.Lock()
	fromMe := (st > 0 && st < 100) || h.self[m.GetParticipantID()] || m.GetSenderParticipant().GetIsMe()
	h.lock.Unlock()
	out := map[string]any{
		"conversation": m.GetConversationID(),
		"messageId":    m.GetMessageID(),
		"fromMe":       fromMe,
		"sender":       m.GetParticipantID(),
		"time":         m.GetTimestamp() / 1000,
		"text":         text.String(),
		"kind":         kind,
		"status":       statusName(st),
	}
	if t := m.GetTmpID(); t != "" {
		out["tmpId"] = t
	}
	if n := m.GetSenderParticipant().GetFullName(); n != "" && !fromMe {
		out["senderName"] = n
	}
	if r := m.GetReplyMessage().GetMessageID(); r != "" {
		out["replyTo"] = r
	}
	if len(files) > 0 {
		out["media"] = files
	}
	return out
}

// mediaRef: what fetching one picture, film or file of a message takes. AstraChat keeps it (base64url of its JSON)
// as the attachment's id and gives it back to "download"; it holds the keys of that file only.
type mediaRef struct {
	Media    string `json:"m,omitempty"`
	Key      []byte `json:"k,omitempty"`
	Thumb    string `json:"t,omitempty"`
	ThumbKey []byte `json:"tk,omitempty"`
	Message  string `json:"id,omitempty"`
	Part     string `json:"a,omitempty"`
	Mime     string `json:"mt,omitempty"`
}

const maxRef = 4096

// mediaJSON: "ref", "name", "mime", "size", "width", "height" of a file of a message; nil when there is nothing
// to fetch it with (e.g. a kind Google Messages shows only on the phone).
func mediaJSON(messageID, partID string, mc *gmproto.MediaContent) map[string]any {
	mime := mimeOf(mc)
	ref := mediaRef{
		Media: mc.GetMediaID(), Key: mc.GetDecryptionKey(),
		Thumb: mc.GetThumbnailMediaID(), ThumbKey: mc.GetThumbnailDecryptionKey(),
		Message: messageID, Part: partID, Mime: mime,
	}
	if ref.Media == "" && ref.Thumb == "" && ref.Part == "" {
		return nil
	}
	raw, err := json.Marshal(ref)
	if err != nil {
		return nil
	}
	encoded := base64.RawURLEncoding.EncodeToString(raw)
	if len(encoded) > maxRef {
		return nil
	}
	name := mc.GetMediaName()
	if name == "" || !strings.ContainsRune(name, '.') {
		name = defaultName(mime, name)
	}
	out := map[string]any{
		"ref":    encoded,
		"name":   name,
		"mime":   mime,
		"size":   mc.GetSize(),
		"width":  mc.GetDimensions().GetWidth(),
		"height": mc.GetDimensions().GetHeight(),
	}
	if poster := posterRef(mime, ref); poster != "" {
		out["poster"] = poster
	}
	return out
}

// posterRef: the ref of a film's picture before it plays (the thumbnail Google Messages keeps beside it), fetched by
// "download" like any file; empty for anything else or a film without one.
func posterRef(mime string, film mediaRef) string {
	if !strings.HasPrefix(strings.ToLower(mime), "video/") || film.Thumb == "" || len(film.ThumbKey) == 0 {
		return ""
	}
	raw, err := json.Marshal(mediaRef{Thumb: film.Thumb, ThumbKey: film.ThumbKey, Mime: "image/jpeg"})
	if err != nil {
		return ""
	}
	if encoded := base64.RawURLEncoding.EncodeToString(raw); len(encoded) <= maxRef {
		return encoded
	}
	return ""
}

func mimeOf(mc *gmproto.MediaContent) string {
	if m := mc.GetMimeType(); m != "" {
		return m
	}
	if t, ok := libgm.FormatToMediaType[mc.GetFormat()]; ok && strings.ContainsRune(t.Format, '/') {
		return t.Format
	}
	return "application/octet-stream"
}

var extensions = map[string]string{
	"image/jpeg": ".jpg", "image/png": ".png", "image/gif": ".gif", "image/webp": ".webp", "image/heic": ".heic",
	"image/heif": ".heif", "image/bmp": ".bmp", "video/mp4": ".mp4", "video/3gpp": ".3gp", "video/webm": ".webm",
	"video/quicktime": ".mov", "audio/mp4": ".m4a", "audio/aac": ".aac", "audio/amr": ".amr", "audio/mpeg": ".mp3",
	"audio/ogg": ".ogg", "text/vcard": ".vcf", "text/x-vcard": ".vcf", "application/pdf": ".pdf",
}

// defaultName: a file name for a file Google gives without one, e.g. "zdjecie.jpg".
func defaultName(mime, name string) string {
	if name == "" {
		switch strings.SplitN(mime, "/", 2)[0] {
		case "image":
			name = "zdjecie"
		case "video":
			name = "film"
		case "audio":
			name = "nagranie"
		default:
			name = "plik"
		}
	}
	return name + extensions[mime]
}

func statusName(st gmproto.MessageStatusType) string {
	switch st {
	case gmproto.MessageStatusType_OUTGOING_DELIVERED:
		return "delivered"
	case gmproto.MessageStatusType_OUTGOING_DISPLAYED:
		return "read"
	case gmproto.MessageStatusType_OUTGOING_COMPLETE:
		return "sent"
	case gmproto.MessageStatusType_OUTGOING_YET_TO_SEND, gmproto.MessageStatusType_OUTGOING_SENDING,
		gmproto.MessageStatusType_OUTGOING_RESENDING, gmproto.MessageStatusType_OUTGOING_AWAITING_RETRY,
		gmproto.MessageStatusType_OUTGOING_SEND_AFTER_PROCESSING, gmproto.MessageStatusType_OUTGOING_VALIDATING,
		gmproto.MessageStatusType_OUTGOING_NOT_DELIVERED_YET, gmproto.MessageStatusType_OUTGOING_SCHEDULED:
		return "sending"
	}
	if st >= 8 && st < 100 && st != gmproto.MessageStatusType_OUTGOING_DRAFT {
		return "failed"
	}
	return "received"
}

func (h *helper) send(req request) {
	c := h.current()
	if c == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	if req.Conversation == "" || strings.TrimSpace(req.Text) == "" {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	h.deliver(c, req, []*gmproto.MessageInfo{{
		Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: req.Text}},
	}})
}

// sendMedia: one file, put in Google's storage encrypted (as messages.google.com does), with its caption.
func (h *helper) sendMedia(req request) {
	c := h.current()
	if c == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	data := mediaData(req.Data, req.Upload)
	if req.Conversation == "" || data == nil {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	mime := req.Mime
	if mime == "" || mime == "application/octet-stream" {
		mime = strings.SplitN(http.DetectContentType(data), ";", 2)[0]
	}
	name := req.Name
	if name == "" {
		name = defaultName(mime, "")
	}
	ctx, cancel := context.WithTimeout(h.ctx, 2*mediaTimeout)
	defer cancel()
	mc, err := c.UploadMedia(ctx, data, name, mime)
	if err != nil {
		h.fail(req.ID, "UPLOAD_FAILED")
		return
	}
	parts := []*gmproto.MessageInfo{{Data: &gmproto.MessageInfo_MediaContent{MediaContent: mc}}}
	if strings.TrimSpace(req.Text) != "" {
		parts = append(parts, &gmproto.MessageInfo{
			Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: req.Text}},
		})
	}
	h.deliver(c, req, parts)
}

// deliver: hands a message (text, a file or both) to the phone, which sends it as RCS, SMS or MMS.
func (h *helper) deliver(c *libgm.Client, req request, parts []*gmproto.MessageInfo) {
	info, ok := h.conversation(c, req.Conversation)
	if !ok {
		h.fail(req.ID, "NO_CONVERSATION")
		return
	}
	h.lock.Lock()
	sim := h.sims[info.outgoingID]
	h.lock.Unlock()
	tmp := req.TmpID
	if _, err := uuid.Parse(tmp); err != nil {
		tmp = util.GenerateTmpID() // AstraChat names it, so the message's echo cannot come before it knows the name
	}
	msg := &gmproto.SendMessageRequest{
		ConversationID: req.Conversation,
		MessagePayload: &gmproto.MessagePayload{
			TmpID:          tmp,
			ConversationID: req.Conversation,
			ParticipantID:  info.outgoingID,
			TmpID2:         tmp,
			MessageInfo:    parts,
		},
		SIMPayload: sim.GetSIMData().GetSIMPayload(),
		TmpID:      tmp,
		ForceRCS:   info.rcs && info.autoMode,
	}
	if req.ReplyTo != "" && info.rcs {
		msg.Reply = &gmproto.ReplyPayload{MessageID: req.ReplyTo}
	}
	resp, err := c.SendMessage(h.ctx, msg)
	if err != nil {
		h.fail(req.ID, "SEND_FAILED")
		return
	}
	if resp.GetStatus() != gmproto.SendMessageResponse_SUCCESS {
		h.fail(req.ID, "SEND_REFUSED")
		return
	}
	h.reply(req.ID, map[string]any{"tmpId": tmp})
}

// conversation: what sending into a conversation needs, asked of the phone when no "chat" told it yet.
func (h *helper) conversation(c *libgm.Client, id string) (conv, bool) {
	h.lock.Lock()
	info, known := h.convs[id]
	h.lock.Unlock()
	if known {
		return info, true
	}
	gc, err := c.GetConversation(h.ctx, id)
	if err != nil {
		return conv{}, false
	}
	h.chatJSON(gc)
	h.lock.Lock()
	info, known = h.convs[id]
	h.lock.Unlock()
	return info, known
}

// download: the full picture, film or file of a message. A photo the phone has not sent to Google yet is asked
// for (the phone sends it then); when it still is not there, the small preview Google already has.
func (h *helper) download(req request) {
	c := h.current()
	if c == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	var ref mediaRef
	raw, err := base64.RawURLEncoding.DecodeString(req.Ref)
	if len(req.Ref) > maxRef || err != nil || json.Unmarshal(raw, &ref) != nil {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	if data := received.kept(req.Ref); data != nil {
		h.replyPart(req, data, ref.Mime)
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 2*mediaTimeout)
	defer cancel()
	id, key, mime := ref.Media, ref.Key, ref.Mime
	if req.Stream {
		if id == "" || len(key) == 0 {
			h.fail(req.ID, "NOT_AVAILABLE") // still to be asked for from the phone: the ordinary way
			return
		}
		answer, code := streaming.answer(ctx, req.Ref, req.Size, req.Offset, func(ctx context.Context, g *growing) string {
			stream, _, err := c.DownloadMedia(ctx, id, key)
			if err != nil {
				return "DOWNLOAD_FAILED"
			}
			defer stream.Close()
			if _, err := io.Copy(g, stream); err != nil { // each chunk is checked as it is decrypted
				return "DOWNLOAD_FAILED"
			}
			return ""
		})
		if code != "" {
			h.fail(req.ID, code)
			return
		}
		answer["mime"] = mime
		h.reply(req.ID, answer)
		return
	}
	if id == "" && ref.Message != "" && ref.Part != "" {
		if msg, err := c.GetFullSizeImage(ctx, ref.Message, ref.Part); err == nil && msg.GetMessageID() == ref.Message {
			for _, part := range msg.GetMessageInfo() {
				if mc := part.GetMediaContent(); mc != nil && part.GetActionMessageID() == ref.Part && mc.GetMediaID() != "" {
					id, key, mime = mc.GetMediaID(), mc.GetDecryptionKey(), mimeOf(mc)
				}
			}
		}
	}
	if id == "" {
		id, key = ref.Thumb, ref.ThumbKey
	}
	if id == "" || len(key) == 0 {
		h.fail(req.ID, "NOT_AVAILABLE")
		return
	}
	stream, _, err := c.DownloadMedia(ctx, id, key)
	if err != nil {
		h.fail(req.ID, "DOWNLOAD_FAILED")
		return
	}
	defer stream.Close()
	data, err := io.ReadAll(io.LimitReader(stream, maxDownload+1))
	if err != nil || len(data) == 0 {
		h.fail(req.ID, "DOWNLOAD_FAILED")
		return
	}
	if len(data) > maxDownload {
		h.fail(req.ID, "TOO_LARGE")
		return
	}
	h.replyPart(req, data, mime)
}

// replyPart answers a "download" with the part of data from the offset asked for (see parts.go).
func (h *helper) replyPart(req request, data []byte, mime string) {
	answer, ok := received.answer(req.Ref, data, req.Offset)
	if !ok {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	answer["mime"] = mime
	h.reply(req.ID, answer)
}

// typing: the owner writes (or stopped) in a conversation. Only RCS shows it; SMS has no such thing.
func (h *helper) typing(req request) {
	c := h.current()
	if c == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	h.lock.Lock()
	info, known := h.convs[req.Conversation]
	sim := h.sims[info.outgoingID]
	h.lock.Unlock()
	if !known || !info.rcs {
		h.reply(req.ID, nil)
		return
	}
	if err := c.SetTyping(h.ctx, req.Conversation, req.Typing, sim.GetSIMData().GetSIMPayload()); err != nil {
		h.fail(req.ID, "TYPING_FAILED")
		return
	}
	h.reply(req.ID, nil)
}

func (h *helper) history(req request) {
	c := h.current()
	if c == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	count := int64(req.Count)
	if count <= 0 || count > 200 {
		count = 50
	}
	resp, err := c.FetchMessages(h.ctx, req.Conversation, count, nil)
	if err != nil {
		h.fail(req.ID, "HISTORY_FAILED")
		return
	}
	list := []map[string]any{}
	for _, m := range resp.GetMessages() {
		if j := h.messageJSON(m); j != nil {
			list = append(list, j)
		}
	}
	h.reply(req.ID, map[string]any{"messages": list})
}

func (h *helper) chats(req request) {
	c := h.current()
	if c == nil {
		h.fail(req.ID, "NOT_STARTED")
		return
	}
	count := int64(req.Count)
	if count <= 0 || count > 250 {
		count = 100
	}
	resp, err := c.ListConversations(h.ctx, &gmproto.ListConversationsRequest{
		Count:  count,
		Folder: gmproto.ListConversationsRequest_INBOX,
	})
	if err != nil {
		h.fail(req.ID, "CHATS_FAILED")
		return
	}
	list := []map[string]any{}
	for _, gc := range resp.GetConversations() {
		list = append(list, h.chatJSON(gc))
	}
	h.reply(req.ID, map[string]any{"chats": list})
}

// upload: one part of a file to send (see parts.go).
func (h *helper) upload(req request) {
	part, err := base64.StdEncoding.DecodeString(req.Data)
	if err != nil || !sending.add(req.Upload, req.Size, req.Offset, part) {
		h.fail(req.ID, "BAD_REQUEST")
		return
	}
	h.reply(req.ID, nil)
}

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
//
// Closing stdin disconnects and ends the helper.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

const maxLine = 4 << 20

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
	for _, info := range m.GetMessageInfo() {
		if mc := info.GetMessageContent(); mc != nil && mc.GetContent() != "" {
			if text.Len() > 0 {
				text.WriteString("\n")
			}
			text.WriteString(mc.GetContent())
		}
		if info.GetMediaContent() != nil {
			media = true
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
	return out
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
	h.lock.Lock()
	info, known := h.convs[req.Conversation]
	h.lock.Unlock()
	if !known {
		gc, err := c.GetConversation(h.ctx, req.Conversation)
		if err != nil {
			h.fail(req.ID, "NO_CONVERSATION")
			return
		}
		h.chatJSON(gc)
		h.lock.Lock()
		info = h.convs[req.Conversation]
		h.lock.Unlock()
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
			MessageInfo: []*gmproto.MessageInfo{{
				Data: &gmproto.MessageInfo_MessageContent{MessageContent: &gmproto.MessageContent{Content: req.Text}},
			}},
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

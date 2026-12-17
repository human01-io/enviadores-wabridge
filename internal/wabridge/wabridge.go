// Package wabridge wires the whatsmeow client to the store + media uploader.
// On every inbound message it upserts the chat row, optionally downloads and
// SFTPs media, and inserts a wa_messages row.
package wabridge

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/enviadores/wabridge/internal/config"
	"github.com/enviadores/wabridge/internal/media"
	"github.com/enviadores/wabridge/internal/pairing"
	"github.com/enviadores/wabridge/internal/store"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Bridge struct {
	cfg      *config.Config
	store    *store.Store
	pairing  *pairing.Writer
	uploader *media.Uploader
	client   *whatsmeow.Client
	logger   waLog.Logger
	fatalCh  chan error

	// Decryption entry points, fields so tests can stub them.
	decryptSecret   secretDecryptor
	decryptReaction func(context.Context, *events.Message) (*waProto.ReactionMessage, error)

	// WhatsApp calls of the new-chat path, fields so tests can stub them.
	isOnWhatsApp func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error)
	sendMessage  func(context.Context, types.JID, *waProto.Message, ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	newMessageID func() types.MessageID
	lidForPN     func(context.Context, types.JID) (types.JID, error)
	now          func() time.Time

	// uploadThumbnail stores a bubble preview (the uploader's
	// UploadThumbnail; a field so tests can stub it, nil skips previews).
	uploadThumbnail func(sha string, jpeg []byte) (string, error)

	// newChat is the pacing and resend guard of processNewChats. Only the
	// WatchOutbound goroutine touches it.
	newChat newChatState
}

func New(ctx context.Context, cfg *config.Config, st *store.Store, up *media.Uploader) (*Bridge, error) {
	level := strings.ToUpper(cfg.Whatsmeow.LogLevel)
	// No ANSI colour: every line lands in wabridge.log (stdout is redirected
	// into it, and the foreground `run` tee writes the same bytes to both),
	// so colour codes only turn the file into "[36m [wa-client INFO] …".
	dbLog := waLog.Stdout("wa-db", level, false)
	clientLog := waLog.Stdout("wa-client", level, false)

	container, err := sqlstore.New(ctx, "sqlite3",
		fmt.Sprintf("file:%s?_foreign_keys=on", cfg.Whatsmeow.StorePath),
		dbLog,
	)
	if err != nil {
		return nil, fmt.Errorf("open whatsmeow sqlite store: %w", err)
	}

	deviceStore, err := container.GetFirstDevice(ctx)
	if err != nil {
		return nil, fmt.Errorf("get device: %w", err)
	}

	client := whatsmeow.NewClient(deviceStore, clientLog)

	b := &Bridge{
		cfg:      cfg,
		store:    st,
		pairing:  pairing.New(st.DB()),
		uploader: up,
		client:   client,
		logger:   clientLog,
		fatalCh:  make(chan error, 1),
	}
	b.decryptSecret = client.DecryptSecretEncryptedMessage
	b.decryptReaction = client.DecryptReaction
	b.isOnWhatsApp = client.IsOnWhatsApp
	b.sendMessage = client.SendMessage
	b.newMessageID = client.GenerateMessageID
	b.lidForPN = client.Store.LIDs.GetLIDForPN
	if up != nil {
		b.uploadThumbnail = up.UploadThumbnail
	}
	st.SetLogger(func(format string, args ...any) { clientLog.Warnf(format, args...) })
	client.AddEventHandler(b.handleEvent)
	return b, nil
}

// Start connects to WhatsApp. If no device session exists, it streams QR
// codes to both stdout (terminal fallback) and the wa_pairing MySQL row so
// the React app at /whatsapp can render them.
func (b *Bridge) Start(ctx context.Context) error {
	if b.client.Store.ID == nil {
		qrChan, _ := b.client.GetQRChannel(ctx)
		if err := b.client.Connect(); err != nil {
			return err
		}
		go b.runQRLoop(ctx, qrChan)
		return nil
	}
	// Already paired — mark the bus accordingly so the UI doesn't show stale
	// QR codes from a previous pairing attempt.
	if err := b.pairing.SetPaired(ctx, b.client.Store.ID.String()); err != nil {
		b.logger.Warnf("pairing.SetPaired: %v", err)
	}
	return b.client.Connect()
}

// runQRLoop forwards QR / status events from whatsmeow into wa_pairing and
// the terminal until the channel closes (either by pairing success or
// timeout).
func (b *Bridge) runQRLoop(ctx context.Context, qrChan <-chan whatsmeow.QRChannelItem) {
	for evt := range qrChan {
		switch evt.Event {
		case "code":
			b.logger.Infof("QR code emitted (valid ~20s) - visible at app.enviadores.com.mx/whatsapp")
			b.logger.Infof("Terminal fallback: %s", evt.Code)
			if err := b.pairing.SetQRCode(ctx, evt.Code, 20*time.Second); err != nil {
				b.logger.Warnf("pairing.SetQRCode: %v", err)
			}
		case "success":
			b.logger.Infof("Paired successfully")
			if b.client.Store.ID != nil {
				if err := b.pairing.SetPaired(ctx, b.client.Store.ID.String()); err != nil {
					b.logger.Warnf("pairing.SetPaired: %v", err)
				}
			}
		case "timeout":
			// whatsmeow disconnects after its batch of codes runs out. Restart
			// right away for a fresh batch; otherwise the page shows an
			// expired code until the 5-minute disconnect watchdog fires.
			b.logger.Warnf("QR pairing timed out - restarting for a fresh QR batch")
			_ = b.pairing.SetEvent(ctx, pairing.StatusError, "qr timeout")
			b.signalFatal(fmt.Errorf("qr timeout"))
		default:
			// err-* events end the QR flow just like a timeout.
			b.logger.Errorf("QR pairing failed: %s - restarting", evt.Event)
			_ = b.pairing.SetEvent(ctx, pairing.StatusError, "qr event: "+evt.Event)
			b.signalFatal(fmt.Errorf("qr event: %s", evt.Event))
		}
	}
}

// WatchResetRequests polls wa_pairing for a non-NULL reset_requested_at
// every few seconds. When the web app sets that field, the bridge logs out
// the current WhatsApp session — supervise() then restarts runOnce(), which
// triggers a fresh QR pairing flow.
func (b *Bridge) WatchResetRequests(ctx context.Context) error {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			reset, err := b.pairing.ConsumeResetRequest(ctx)
			if err != nil {
				b.logger.Warnf("pairing.ConsumeResetRequest: %v", err)
				continue
			}
			if !reset {
				continue
			}
			b.logger.Infof("Reset requested from web UI - logging out current session")
			b.recordSessionLost("reset requested from the web UI")
			if err := b.client.Logout(ctx); err != nil {
				b.logger.Warnf("Logout: %v", err)
			}
			// Returning here propagates up to supervise(), which will
			// re-open the tunnel + bridge with a fresh QR flow.
			return fmt.Errorf("reset requested")
		}
	}
}

func (b *Bridge) Stop() {
	if b.client.IsConnected() {
		b.client.Disconnect()
	}
}

func (b *Bridge) handleEvent(evt interface{}) {
	switch v := evt.(type) {
	case *events.Connected:
		b.logger.Infof("Connected to WhatsApp")
		// Mark online so the server starts forwarding ChatPresence
		// (typing) events. This makes the session visible as
		// "online"/last-seen to all contacts — a known trade-off of
		// enabling the typing feature.
		go b.markOnline(context.Background())
		go b.heartbeat()
		// Flush any peer_typing_until rows left over from a previous
		// session: we have no way to know if those contacts are
		// still composing.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.store.ClearAllPeerTyping(ctx); err != nil {
			b.logger.Warnf("ClearAllPeerTyping: %v", err)
		}
	case *events.ChatPresence:
		b.handleChatPresence(v)
	case *events.Disconnected:
		// whatsmeow auto-reconnects on transient drops; the watchdog in
		// WatchConnection() escalates to a full restart if the gap
		// outlasts whatsmeow's own retries.
		b.logger.Warnf("Disconnected from WhatsApp (whatsmeow will retry)")
	case *events.LoggedOut:
		// Terminal: the WhatsApp server has revoked our session (user
		// removed the device, security flag, etc.). whatsmeow has
		// already cleared the local device store; bounce supervise()
		// so the next runOnce() starts a fresh QR flow.
		reason := loggedOutReason(v)
		b.logger.Errorf("Logged out: %s - triggering bridge restart", reason)
		b.recordSessionLost("logged out by WhatsApp (" + reason + ")")
		b.signalFatal(fmt.Errorf("logged out: %s", reason))
	case *events.StreamReplaced:
		// Another client connected with our keys (e.g. a second copy of
		// wabridge using the same whatsmeow.db). The session survives, but
		// whatsmeow won't reconnect on its own.
		b.logger.Errorf("Stream replaced - another client is using this session")
	case *events.TemporaryBan:
		b.logger.Errorf("Temporary ban: %s", v.String())
		b.recordSessionLost("temporary ban: " + v.String())
	case *events.ClientOutdated:
		b.logger.Errorf("WhatsApp rejected the client as outdated - update whatsmeow and release a new wabridge")
		b.recordSessionLost("client outdated: update whatsmeow")
	case *events.ConnectFailure:
		// Usually transient (whatsmeow retries); log-only so a recovered
		// connection doesn't leave the web UI stuck on an error.
		b.logger.Errorf("Connect failure: %s %s", v.Reason, v.Message)
	case *events.Receipt:
		b.handleReceipt(v)
	case *events.Message:
		b.handleMessage(v)
	case *events.HistorySync:
		// History sync can carry thousands of messages; offload to a
		// goroutine so we don't block subsequent live events.
		go b.handleHistorySync(v)
	}
}

// loggedOutReason turns a LoggedOut event into readable text. Reason codes
// only come with connect-time failures; otherwise it was a stream:error
// (typically the device being removed from the phone).
func loggedOutReason(v *events.LoggedOut) string {
	if v.OnConnect {
		return fmt.Sprintf("%s, code %d", v.Reason, int(v.Reason))
	}
	return "stream error, usually the device was removed on the phone"
}

// recordSessionLost persists why the linked device went away into
// wa_pairing so it survives the QR loop that follows.
func (b *Bridge) recordSessionLost(reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.pairing.SetSessionLost(ctx, reason); err != nil {
		b.logger.Warnf("pairing.SetSessionLost: %v", err)
	}
}

// Fatal returns a channel that receives an error when the bridge needs to
// be torn down and re-started from scratch (LoggedOut, or a prolonged
// disconnect that whatsmeow's own backoff didn't recover from).
func (b *Bridge) Fatal() <-chan error { return b.fatalCh }

func (b *Bridge) signalFatal(err error) {
	select {
	case b.fatalCh <- err:
	default: // already signalled, drop
	}
}

// WatchConnection escalates a stuck disconnect to a full bridge restart.
// whatsmeow has internal reconnect logic but it can wedge after long
// network outages or remote socket resets; if IsConnected() stays false
// for more than the threshold, we return an error so supervise() can
// rebuild the tunnel + client from scratch.
func (b *Bridge) WatchConnection(ctx context.Context) error {
	const checkInterval = 30 * time.Second
	const disconnectThreshold = 5 * time.Minute
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()
	var disconnectedSince time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if b.client.IsConnected() {
				disconnectedSince = time.Time{}
				b.heartbeat()
				continue
			}
			if disconnectedSince.IsZero() {
				disconnectedSince = time.Now()
				continue
			}
			if time.Since(disconnectedSince) >= disconnectThreshold {
				return fmt.Errorf("disconnected for >%s - restarting", disconnectThreshold)
			}
		}
	}
}

// heartbeat stamps wa_pairing.last_seen_at so the web app can show whether
// the bridge is alive. Runs on connect and every 30 s from WatchConnection.
func (b *Bridge) heartbeat() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.store.Heartbeat(ctx); err != nil {
		b.logger.Warnf("heartbeat: %v", err)
	}
}

// handleHistorySync walks the conversations + messages whatsmeow delivers
// after pair (and periodically during normal operation) and writes them
// into wa_chats / wa_messages. Media is NOT re-downloaded here — the URLs
// in history-sync envelopes are usually expired; we just persist metadata
// (mime, filename) so the UI shows "documento" etc. instead of nothing.
func (b *Bridge) handleHistorySync(evt *events.HistorySync) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	data := evt.Data
	convs := data.GetConversations()
	b.logger.Infof("History sync: type=%s progress=%d%% conversations=%d",
		data.GetSyncType().String(), data.GetProgress(), len(convs))

	totalInserted := 0
	for _, conv := range convs {
		select {
		case <-ctx.Done():
			b.logger.Warnf("History sync cancelled: %v", ctx.Err())
			return
		default:
		}

		rawChatJID, err := types.ParseJID(conv.GetID())
		if err != nil {
			b.logger.Warnf("History sync: bad JID %s: %v", conv.GetID(), err)
			continue
		}
		if isSkippedChat(rawChatJID) {
			continue
		}
		// Canonicalize PN → LID for the storage keys so history-sync rows
		// land on the same JID the real-time path will subsequently use.
		// Keep the raw JID for ParseWebMessage so any sender lookups inside
		// the parser see the form WhatsApp actually delivered.
		chatJID := b.canonicalChatJID(ctx, rawChatJID)
		chatJIDStr := chatJID.String()
		isGroup := chatJID.Server == types.GroupServer
		histChats := b.chatAliases(ctx, rawChatJID, chatJID)

		displayName := b.resolveDisplayNameForJID(ctx, chatJID, conv.GetName())
		phoneE164 := sql.NullString{}
		if chatJID.Server == types.DefaultUserServer && chatJID.User != "" {
			phoneE164 = nullString("+" + chatJID.User)
		} else if chatJID.Server == types.HiddenUserServer {
			if pn := b.resolvePNForLID(ctx, chatJID); !pn.IsEmpty() && pn.User != "" {
				phoneE164 = nullString("+" + pn.User)
			}
		}

		// Initial upsert with no last_message_* — we'll fill those after
		// inserting the conversation's messages.
		chatRow := store.Chat{
			JID:             chatJIDStr,
			DisplayName:     displayName,
			PhoneE164:       phoneE164,
			IsGroup:         isGroup,
			ProfilePicURL:   sql.NullString{},
			IncrementUnread: false, // history backfill does not bump unread
		}
		if err := b.store.UpsertChat(ctx, chatRow); err != nil {
			b.logger.Warnf("History sync UpsertChat %s: %v", chatJIDStr, err)
			continue
		}

		inserted := 0
		for _, histMsg := range conv.GetMessages() {
			webMsg := histMsg.GetMessage()
			if webMsg == nil {
				continue
			}
			parsed, err := b.client.ParseWebMessage(rawChatJID, webMsg)
			if err != nil {
				continue
			}

			// Deletes for everyone inside the history flag the original
			// row instead of adding a "deleted" bubble next to it.
			if act := resolveAction(ctx, parsed, nil); act.Kind == actionRevoke {
				_, found, rerr := b.store.RevokeMessage(ctx, histChats, act.TargetID, parsed.Info.IsFromMe, isGroup)
				if errors.Is(rerr, store.ErrNotAuthor) || (rerr == nil && found) {
					continue
				}
			}

			msgType, body, mediaInfo := classifyMessage(parsed.Message)
			if msgType == "system" {
				continue
			}
			if msgType == "reaction" {
				if rm, ok, _ := reactionOf(ctx, parsed, nil); ok && rm != nil {
					rec := reactionRecord(parsed.Info, chatJIDStr, rm)
					rec.SenderAliases = b.senderAliases(ctx, parsed.Info.Sender)
					if rerr := b.store.UpsertReaction(ctx, rec); rerr != nil {
						b.logger.Warnf("History sync reaction %s: %v", parsed.Info.ID, rerr)
					}
				}
				continue
			}
			quote := quoteFromContext(contextInfoOf(parsed.Message))

			var mediaName, mediaMime sql.NullString
			if mediaInfo != nil {
				mediaName = nullString(mediaInfo.filename)
				mediaMime = nullString(mediaInfo.mime)
			}

			senderJID := sql.NullString{}
			if s := parsed.Info.Sender.String(); s != "" {
				senderJID = nullString(s)
			}

			// History media is never downloaded, but a location's map
			// preview travels inside the message, so it is kept.
			locName, locAddress := locationFields(mediaInfo)
			m := store.Message{
				ID:                parsed.Info.ID,
				ChatJID:           chatJIDStr,
				SenderJID:         senderJID,
				FromMe:            parsed.Info.IsFromMe,
				MessageType:       msgType,
				Body:              nullString(body),
				MediaMime:         mediaMime,
				MediaFilename:     mediaName,
				MediaThumbnailURL: b.uploadLocationPreview(parsed.Info.ID, mediaInfo),
				QuotedMessageID:   quote.MessageID,
				QuotedPreview:     quote.Preview,
				QuotedSenderJID:   quote.SenderJID,
				LocationName:      locName,
				LocationAddress:   locAddress,
				Timestamp:         parsed.Info.Timestamp,
				Status:            sql.NullString{String: defaultStatus(parsed.Info.IsFromMe), Valid: true},
			}
			if err := b.store.InsertMessage(ctx, m); err != nil {
				// transient row error — keep going on the next message
				continue
			}
			inserted++
		}

		if inserted > 0 {
			if err := b.store.RecomputeChatTail(ctx, chatJIDStr, tailPreview); err != nil {
				b.logger.Warnf("RecomputeChatTail %s: %v", chatJIDStr, err)
			}
		}
		totalInserted += inserted
	}

	b.logger.Infof("History sync: inserted %d messages across %d conversations",
		totalInserted, len(convs))
}

// resolveDisplayNameForJID is the equivalent of resolveDisplayName but for
// the history-sync path, where we have a JID + a hint name from the
// conversation envelope instead of an *events.Message.
func (b *Bridge) resolveDisplayNameForJID(ctx context.Context, jid types.JID, convName string) sql.NullString {
	if name := strings.TrimSpace(convName); name != "" {
		return nullString(name)
	}
	if jid.Server == types.GroupServer {
		return sql.NullString{}
	}
	if name := b.contactNameForJID(ctx, jid); name != "" {
		return nullString(name)
	}
	if pn := b.resolvePNForLID(ctx, jid); !pn.IsEmpty() {
		if name := b.contactNameForJID(ctx, pn); name != "" {
			return nullString(name)
		}
	}
	return sql.NullString{}
}

func (b *Bridge) handleMessage(evt *events.Message) {
	// Skip status@broadcast (WhatsApp "Status" / Stories from contacts).
	// They aren't user-actionable for a business inbox, and processing
	// them was choking the queue — bursts of contacts posting Status
	// would each call UpsertChat on the broadcast row over the slow
	// SSH-tunneled MySQL link, hit the 60s context deadline, and stall
	// real inbound behind them. Filtering at the top is the cheapest
	// fix and lets the React UI carry on as before (it never showed
	// status@broadcast anyway). Chats on the bot server (Meta AI) are noise
	// of the same kind.
	if isSkippedChat(evt.Info.Chat) {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Normalize the chat JID to its canonical form before any DB write so
	// LID/PN dupes can never accumulate in wa_chats again.
	canonicalChat := b.canonicalChatJID(ctx, evt.Info.Chat)
	chatJID := canonicalChat.String()
	senderJID := evt.Info.Sender.String()
	fromMe := evt.Info.IsFromMe
	timestamp := evt.Info.Timestamp

	// Every form this chat may be stored under: an edit, delete or reaction
	// can target a message stored before the chat's LID mapping was known.
	chats := b.chatAliases(ctx, evt.Info.Chat, canonicalChat)

	// Edits and deletes act on an earlier row instead of adding one.
	if b.applyProtocolAction(ctx, evt, chats, resolveAction(ctx, evt, b.decryptSecret)) {
		return
	}
	// Reactions update the reacted-to message; they never move the chat.
	if rm, isReaction, rerr := reactionOf(ctx, evt, b.decryptReaction); isReaction {
		if rerr != nil || rm == nil {
			b.logger.Infof("Reaction %s not stored: %v", evt.Info.ID, rerr)
			return
		}
		b.storeReaction(ctx, evt, chats, rm)
		return
	}

	msgType, body, mediaInfo := classifyMessage(evt.Message)
	// 'system' rows are E2E protocol envelopes (SenderKeyDistribution
	// etc.) — never user-facing. Skipping them here keeps wa_chats
	// tail metadata (last_message_at / preview / from_me) honest
	// instead of advancing to a row the UI hides anyway.
	if msgType == "system" {
		return
	}
	quote := quoteFromContext(contextInfoOf(evt.Message))

	// Download & upload media if present.
	var (
		mediaURL      sql.NullString
		mediaMime     sql.NullString
		mediaSize     sql.NullInt64
		mediaName     sql.NullString
		mediaSHA256   sql.NullString
		mediaThumbURL sql.NullString
	)
	if mediaInfo != nil && mediaInfo.downloadable == nil {
		mediaThumbURL = b.uploadLocationPreview(evt.Info.ID, mediaInfo)
	} else if mediaInfo != nil {
		data, err := b.client.Download(ctx, mediaInfo.downloadable)
		if err != nil {
			b.logger.Warnf("Download media for %s: %v", evt.Info.ID, err)
		} else {
			publicURL, sha, err := b.uploader.Upload(data, mediaInfo.mime, mediaInfo.filename)
			if err != nil {
				b.logger.Warnf("SFTP upload for %s: %v", evt.Info.ID, err)
			} else {
				mediaURL = nullString(publicURL)
				mediaMime = nullString(mediaInfo.mime)
				mediaSize = sql.NullInt64{Int64: int64(len(data)), Valid: true}
				mediaName = nullString(mediaInfo.filename)
				mediaSHA256 = nullString(sha)

				// Inline thumbnail for the chat bubble — keeps the
				// React inbox from rendering a generic file-icon card
				// for PDFs and lets long-tail formats (HEIC, video
				// frame 0) show a preview without per-format decoders.
				if thumb, terr := b.deriveInboundThumbnail(ctx, msgType, mediaInfo, data); terr == nil && len(thumb) > 0 {
					if turl, uerr := b.uploadThumbnail(sha, thumb); uerr == nil {
						mediaThumbURL = nullString(turl)
					} else {
						b.logger.Warnf("SFTP upload thumb for %s: %v", evt.Info.ID, uerr)
					}
				}
			}
		}
	}

	// Upsert chat row first (FK target for the message).
	preview := previewFor(msgType, body, mediaInfo)
	chat := store.Chat{
		JID:                chatJID,
		DisplayName:        b.resolveDisplayName(ctx, evt),
		PhoneE164:          b.resolvePhone(ctx, evt),
		IsGroup:            evt.Info.IsGroup,
		ProfilePicURL:      b.fetchProfilePicURL(ctx, canonicalChat),
		LastMessageAt:      sql.NullTime{Time: timestamp, Valid: true},
		LastMessagePreview: nullString(preview),
		LastMessageFromMe:  fromMe,
		IncrementUnread:    !fromMe,
	}
	// A DB or tunnel hiccup must not lose the customer's message: WhatsApp
	// does not re-deliver it, so both writes go through storeRetry like the
	// edit and delete paths (fresh deadline per attempt, 3 attempts).
	if err := storeRetry(func(c context.Context) error { return b.store.UpsertChat(c, chat) }); err != nil {
		b.logger.Errorf("UpsertChat %s: %v", chatJID, err)
		return
	}

	locName, locAddress := locationFields(mediaInfo)
	msg := store.Message{
		ID:                evt.Info.ID,
		ChatJID:           chatJID,
		SenderJID:         nullString(senderJID),
		FromMe:            fromMe,
		MessageType:       msgType,
		Body:              nullString(body),
		MediaURL:          mediaURL,
		MediaMime:         mediaMime,
		MediaSize:         mediaSize,
		MediaFilename:     mediaName,
		MediaSHA256:       mediaSHA256,
		MediaThumbnailURL: mediaThumbURL,
		QuotedMessageID:   quote.MessageID,
		QuotedPreview:     quote.Preview,
		QuotedSenderJID:   quote.SenderJID,
		LocationName:      locName,
		LocationAddress:   locAddress,
		Timestamp:         timestamp,
		Status:            sql.NullString{String: defaultStatus(fromMe), Valid: true},
	}
	b.storeInbound(chat, msg)
}

// storeInbound writes the chat row, then the message (its FK target). A DB or
// tunnel hiccup must not lose the customer's message: WhatsApp does not
// re-deliver it, so both writes go through storeRetry like the edit and delete
// paths (3 attempts, fresh deadline each). If the chat row never lands the
// message cannot be written either (FK), so it stops there. A retry after a
// write that did land but timed out can count one extra unread: harmless next
// to a lost message.
func (b *Bridge) storeInbound(chat store.Chat, msg store.Message) {
	if err := storeRetry(func(c context.Context) error { return b.store.UpsertChat(c, chat) }); err != nil {
		b.logger.Errorf("UpsertChat %s: %v", chat.JID, err)
		return
	}
	if err := storeRetry(func(c context.Context) error { return b.store.InsertMessage(c, msg) }); err != nil {
		b.logger.Errorf("InsertMessage %s: %v", msg.ID, err)
	}
}

// applyProtocolAction carries out an edit or a delete-for-everyone against the
// stored original. chats lists the forms the chat may be stored under,
// canonical first. It reports whether the event was fully handled (and so
// must not be stored as a message of its own).
func (b *Bridge) applyProtocolAction(ctx context.Context, evt *events.Message, chats []string, act protoAction) bool {
	switch act.Kind {
	case actionDrop:
		b.logger.Infof("Ignoring %s: %s", evt.Info.ID, act.Reason)
		return true

	case actionEdit:
		_, body, _ := classifyMessage(act.Edited)
		var (
			ref   store.MessageRef
			found bool
		)
		err := storeRetry(func(c context.Context) error {
			var e error
			ref, found, e = b.store.ApplyEdit(c, chats, act.TargetID, evt.Info.IsFromMe, nullString(body))
			return e
		})
		switch {
		case errors.Is(err, store.ErrNotAuthor):
			b.logger.Warnf("Edit %s names message %s of the other side - ignored", evt.Info.ID, act.TargetID)
		case errors.Is(err, store.ErrEditsUnsupported):
			// Old schema: keep the original and store the new text next to it.
			b.storeEditAsRow(evt, ref.ChatJID, body)
		case err != nil:
			b.logger.Errorf("ApplyEdit %s failed after retries, the edit is lost: %v", act.TargetID, err)
		case !found:
			// Edit of a message we never stored (older than the bridge, or
			// sent before pairing). Nothing visible to fix.
			b.logger.Infof("Edit for unknown message %s ignored", act.TargetID)
		default:
			b.recomputeTail(ref.ChatJID)
		}
		return true

	case actionRevoke:
		var (
			ref   store.MessageRef
			found bool
		)
		err := storeRetry(func(c context.Context) error {
			var e error
			ref, found, e = b.store.RevokeMessage(c, chats, act.TargetID, evt.Info.IsFromMe, evt.Info.IsGroup)
			return e
		})
		switch {
		case errors.Is(err, store.ErrNotAuthor):
			// Only a modified client can delete the other side's message in
			// a 1:1 chat.
			b.logger.Warnf("Delete %s names message %s of the other side - ignored", evt.Info.ID, act.TargetID)
			return true
		case err != nil:
			// The original could not be flagged: store the 'revoked' row so
			// the delete is at least visible in the thread.
			b.logger.Errorf("RevokeMessage %s failed after retries: %v", act.TargetID, err)
			return false
		case !found:
			// Original not stored: keep the old behaviour (a 'revoked' row)
			// so the delete is still visible in the thread.
			return false
		}
		b.recomputeTail(ref.ChatJID)
		return true
	}
	return false
}

// storeEditAsRow keeps an edit on a schema without the edit columns: the new
// text becomes a row of its own, the original stays as it was.
func (b *Bridge) storeEditAsRow(evt *events.Message, chatJID, body string) {
	err := storeRetry(func(c context.Context) error {
		return b.store.InsertMessage(c, store.Message{
			ID:          evt.Info.ID,
			ChatJID:     chatJID,
			SenderJID:   nullString(evt.Info.Sender.String()),
			FromMe:      evt.Info.IsFromMe,
			MessageType: "text",
			Body:        nullString(body),
			Timestamp:   evt.Info.Timestamp,
			Status:      sql.NullString{String: defaultStatus(evt.Info.IsFromMe), Valid: true},
		})
	})
	if err != nil {
		b.logger.Errorf("Store edit %s as a row: %v", evt.Info.ID, err)
		return
	}
	b.recomputeTail(chatJID)
}

func (b *Bridge) recomputeTail(chatJID string) {
	if err := storeRetry(func(c context.Context) error {
		return b.store.RecomputeChatTail(c, chatJID, tailPreview)
	}); err != nil {
		b.logger.Warnf("RecomputeChatTail %s: %v", chatJID, err)
	}
}

// tailPreview is the chat-list label for a recomputed tail row, with the same
// rules as the live path (previewFor).
func tailPreview(t store.TailRow) string {
	if t.Revoked {
		return "Mensaje eliminado"
	}
	var m *mediaDescriptor
	if t.MediaFilename.Valid || t.LocationName.Valid {
		m = &mediaDescriptor{filename: t.MediaFilename.String, locationName: t.LocationName.String}
	}
	return previewFor(t.MessageType, t.Body.String, m)
}

// retryDelays are the waits before each attempt of storeRetry (tests shorten
// them).
var retryDelays = []time.Duration{0, 2 * time.Second, 5 * time.Second}

// storeRetry runs a store call up to len(retryDelays) times, each attempt with
// a fresh 20 s deadline: the event's own context may already be spent by a
// slow tunnel, and an edit or delete that fails here is never re-delivered.
// ErrNotAuthor and ErrEditsUnsupported are answers, not failures.
func storeRetry(fn func(context.Context) error) error {
	var err error
	for _, d := range retryDelays {
		if d > 0 {
			time.Sleep(d)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err = fn(ctx)
		cancel()
		if err == nil || errors.Is(err, store.ErrNotAuthor) || errors.Is(err, store.ErrEditsUnsupported) {
			return err
		}
	}
	return err
}

// storeReaction writes a reaction (or its removal) without touching the
// chat's last-message tail or unread count. It creates no chat row: a reaction
// in a chat we have no messages for has nothing to attach to, and the
// INSERT IGNORE in the store drops it on the foreign key.
func (b *Bridge) storeReaction(ctx context.Context, evt *events.Message, chats []string, rm *waProto.ReactionMessage) {
	if rm.GetKey().GetID() == "" {
		b.logger.Infof("Reaction %s without a target message ignored", evt.Info.ID)
		return
	}
	rec := reactionRecord(evt.Info, chats[0], rm)
	// The reaction lives in the same chat row as the message it targets.
	if len(chats) > 1 {
		if ref, found, err := b.store.LocateMessage(ctx, rec.TargetID, chats); err == nil && found {
			rec.ChatJID = ref.ChatJID
		}
	}
	rec.SenderAliases = b.senderAliases(ctx, evt.Info.Sender)
	if err := b.store.UpsertReaction(ctx, rec); err != nil {
		b.logger.Warnf("UpsertReaction %s: %v", evt.Info.ID, err)
	}
}

// chatAliases lists every form a chat may be stored under, canonical first:
// the canonical JID, the raw one the event came with, and the phone JID of a
// LID chat (rows stored before the mapping was learned keep that form).
func (b *Bridge) chatAliases(ctx context.Context, raw, canonical types.JID) []string {
	out := []string{canonical.String()}
	add := func(j types.JID) {
		if j.IsEmpty() || j.User == "" {
			return
		}
		s := j.String()
		for _, o := range out {
			if o == s {
				return
			}
		}
		out = append(out, s)
	}
	add(raw)
	if b.client != nil && b.client.Store != nil && b.client.Store.LIDs != nil {
		add(b.resolvePNForLID(ctx, canonical))
		add(b.resolvePNForLID(ctx, raw))
	}
	return out
}

// senderAliases lists every form a group member's reactions may be stored
// under: the JID without device suffix, its phone/LID counterpart, and the raw
// form with the device suffix.
func (b *Bridge) senderAliases(ctx context.Context, sender types.JID) []string {
	if sender.IsEmpty() {
		return nil
	}
	base := sender.ToNonAD()
	out := []string{base.String()}
	add := func(j types.JID) {
		if j.IsEmpty() || j.User == "" {
			return
		}
		s := j.String()
		for _, o := range out {
			if o == s {
				return
			}
		}
		out = append(out, s)
	}
	add(sender)
	if b.client != nil && b.client.Store != nil && b.client.Store.LIDs != nil {
		switch base.Server {
		case types.HiddenUserServer:
			add(b.resolvePNForLID(ctx, base))
		case types.DefaultUserServer:
			if lid, err := b.client.Store.LIDs.GetLIDForPN(ctx, base); err == nil {
				add(lid)
			}
		}
	}
	return out
}

// markOnline tells WhatsApp we're available. Without it the server
// won't push ChatPresence events to us. Refreshes every 5 minutes —
// whatsmeow doesn't expose the exact timeout but the protocol's
// available state is treated as ephemeral and benefits from periodic
// reassertion.
func (b *Bridge) markOnline(ctx context.Context) {
	send := func() {
		if !b.client.IsConnected() {
			return
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := b.client.SendPresence(cctx, types.PresenceAvailable); err != nil {
			b.logger.Warnf("SendPresence(Available): %v", err)
		}
	}
	send()
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			send()
		}
	}
}

// handleChatPresence persists peer typing state. Composing stamps a
// future expiry on wa_chats; paused (or any other state) clears it.
// The window is short — whatsmeow refreshes composing every few seconds
// for as long as the contact is typing, so we don't need a long TTL.
func (b *Bridge) handleChatPresence(evt *events.ChatPresence) {
	const composingTTL = 15 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Canonicalize so the typing flag lands on the same wa_chats row that
	// inbound/outbound messages use.
	chatJID := b.canonicalChatJID(ctx, evt.Chat).String()
	switch evt.State {
	case types.ChatPresenceComposing:
		until := time.Now().UTC().Add(composingTTL)
		if err := b.store.SetPeerTyping(ctx, chatJID, &until); err != nil {
			b.logger.Warnf("SetPeerTyping composing %s: %v", chatJID, err)
		}
	default:
		if err := b.store.SetPeerTyping(ctx, chatJID, nil); err != nil {
			b.logger.Warnf("SetPeerTyping paused %s: %v", chatJID, err)
		}
	}
}

// handleReceipt processes delivery/read receipts for outbound messages. A
// single receipt may carry multiple message IDs; whatsmeow's Type field
// distinguishes delivered vs read (empty Type is delivered).
func (b *Bridge) handleReceipt(evt *events.Receipt) {
	if len(evt.MessageIDs) == 0 {
		return
	}
	// The staff read the chat on the phone or WhatsApp Web: it is no longer
	// unread here either.
	if isSelfRead(evt) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		chatJID := b.canonicalChatJID(ctx, evt.Chat).String()
		ids := make([]string, 0, len(evt.MessageIDs))
		for _, id := range evt.MessageIDs {
			ids = append(ids, string(id))
		}
		// Only what the receipt covers is read: a message that arrived
		// after the staff opened the chat on the phone stays unread.
		if err := b.store.ClearUnreadUpTo(ctx, chatJID, ids); err != nil {
			b.logger.Warnf("ClearUnreadUpTo %s: %v", chatJID, err)
		}
		return
	}
	var newStatus string
	switch evt.Type {
	case types.ReceiptTypeRead, types.ReceiptTypeReadSelf, types.ReceiptTypePlayed:
		newStatus = "read"
	case types.ReceiptTypeDelivered:
		// ReceiptTypeDelivered is the empty string in whatsmeow; this
		// case also catches receipts where the field was omitted.
		newStatus = "delivered"
	default:
		// Sender / Retry / others — not user-facing status transitions.
		return
	}
	ids := make([]string, 0, len(evt.MessageIDs))
	for _, id := range evt.MessageIDs {
		ids = append(ids, string(id))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.store.MarkMessagesStatus(ctx, ids, newStatus); err != nil {
		b.logger.Warnf("MarkMessagesStatus (%s, %d ids): %v", newStatus, len(ids), err)
	}
}

// isSelfRead reports a read receipt from one of our own devices.
func isSelfRead(evt *events.Receipt) bool {
	return evt.IsFromMe && (evt.Type == types.ReceiptTypeRead || evt.Type == types.ReceiptTypeReadSelf)
}

// resolvePNForLID returns the phone-number JID associated with an @lid
// JID, if whatsmeow has the mapping cached. Empty/zero JID means we
// don't know it yet; callers should fall back to the LID-only path.
func (b *Bridge) resolvePNForLID(ctx context.Context, lid types.JID) types.JID {
	if lid.Server != types.HiddenUserServer {
		return types.EmptyJID
	}
	pn, err := b.client.Store.LIDs.GetPNForLID(ctx, lid)
	if err != nil {
		return types.EmptyJID
	}
	return pn
}

// canonicalChatJID picks one JID per chat, so wa_chats never sprouts a
// duplicate when WhatsApp routes the same conversation through both its
// PN (<phone>@s.whatsapp.net) and LID (<id>@lid) forms.
//
// LID is WhatsApp's long-term identifier — phone-hiding by design and
// stable even if the contact changes number. We rewrite PN → LID when
// whatsmeow's LID store knows the mapping, and otherwise fall through to
// the raw JID (first-contact case where the mapping hasn't been learned
// yet). Groups and other server types are passed through unchanged.
//
// See migrations/2026_05_13_wa_chats_merge_lid_pn_dupes.sql for the
// one-shot backfill that cleaned up dupes created before this normalization
// existed.
func (b *Bridge) canonicalChatJID(ctx context.Context, raw types.JID) types.JID {
	if raw.Server != types.DefaultUserServer || raw.User == "" {
		return raw
	}
	lookup := b.lidForPN
	if lookup == nil {
		lookup = b.client.Store.LIDs.GetLIDForPN
	}
	lid, err := lookup(ctx, raw)
	if err != nil || lid.IsEmpty() || lid.User == "" {
		return raw
	}
	return lid
}

// contactNameForJID consults whatsmeow's contact store for the best
// human-readable label, in the order WhatsApp itself uses: full name →
// first name → business name → push name. Returns "" when nothing is
// known.
func (b *Bridge) contactNameForJID(ctx context.Context, jid types.JID) string {
	if b.client == nil || jid.IsEmpty() {
		return ""
	}
	c, err := b.client.Store.Contacts.GetContact(ctx, jid)
	if err != nil || !c.Found {
		return ""
	}
	if s := strings.TrimSpace(c.FullName); s != "" {
		return s
	}
	if s := strings.TrimSpace(c.FirstName); s != "" {
		return s
	}
	if s := strings.TrimSpace(c.BusinessName); s != "" {
		return s
	}
	if s := strings.TrimSpace(c.PushName); s != "" {
		return s
	}
	return ""
}

// resolveDisplayName picks the best human-readable name for the chat.
// Priority: contact-book name on the chat JID → contact-book name on
// the LID-mapped PN JID (so LID-only chats inherit the address-book
// entry) → envelope PushName for inbound messages.
//
// The phone's address book is synced into whatsmeow_contacts on pair, so
// for known contacts FullName is what shows up — same as what WhatsApp
// itself displays in the chat list.
func (b *Bridge) resolveDisplayName(ctx context.Context, evt *events.Message) sql.NullString {
	if !evt.Info.IsGroup {
		if name := b.contactNameForJID(ctx, evt.Info.Chat); name != "" {
			return nullString(name)
		}
		// LID chats hide the phone, so contact lookup on the LID JID
		// usually misses. Fall through to the PN mapping if we know it.
		if pn := b.resolvePNForLID(ctx, evt.Info.Chat); !pn.IsEmpty() {
			if name := b.contactNameForJID(ctx, pn); name != "" {
				return nullString(name)
			}
		}
	}
	// Fall back to the PushName on the message envelope — but ONLY for
	// inbound messages. On outbound (from_me) messages PushName is the
	// sender (us), not the recipient, so it would mislabel the chat with
	// our own name.
	if !evt.Info.IsFromMe {
		if name := strings.TrimSpace(evt.Info.PushName); name != "" {
			return nullString(name)
		}
	}
	return sql.NullString{}
}

// resolvePhone returns the +E.164 number for the chat. For phone-number
// JIDs that's trivial; for @lid JIDs we ask whatsmeow's LID store for
// the mapped PN so the chat list can show the phone (and the name
// fallback chain can lookup the address book).
func (b *Bridge) resolvePhone(ctx context.Context, evt *events.Message) sql.NullString {
	chat := evt.Info.Chat
	if chat.Server == types.DefaultUserServer && chat.User != "" {
		return nullString("+" + chat.User)
	}
	if chat.Server == types.HiddenUserServer {
		if pn := b.resolvePNForLID(ctx, chat); !pn.IsEmpty() && pn.User != "" {
			return nullString("+" + pn.User)
		}
	}
	return sql.NullString{}
}

func (b *Bridge) fetchProfilePicURL(ctx context.Context, jid types.JID) sql.NullString {
	pic, err := b.client.GetProfilePictureInfo(ctx, jid, nil)
	if err != nil || pic == nil || pic.URL == "" {
		return sql.NullString{}
	}
	// Profile picture URLs from WhatsApp are temporary signed URLs. We could
	// download + SFTP them like media. For v1 we just store the URL; the
	// front-end falls back to initials when it 404s.
	return nullString(pic.URL)
}

// classifyMessage returns (type, text body, optional media descriptor).
// Recursively unwraps the container proto types whatsmeow surfaces:
//   - DeviceSentMessage: messages sent from another linked device (e.g.
//     when you send from your phone, your linked clients receive it
//     wrapped in this).
//   - EphemeralMessage: disappearing messages.
//   - ViewOnceMessage / ViewOnceMessageV2: "view once" media.
//   - DocumentWithCaptionMessage: documents that carry a caption.
//
// Without unwrapping, the outer envelope has none of the leaf accessors
// set and we'd misclassify the whole thing as "other".
func classifyMessage(msg *waProto.Message) (string, string, *mediaDescriptor) {
	msg = unwrapMessage(msg)

	switch {
	case msg.GetConversation() != "":
		return "text", msg.GetConversation(), nil
	case msg.GetExtendedTextMessage() != nil:
		return "text", msg.GetExtendedTextMessage().GetText(), nil
	case msg.GetImageMessage() != nil:
		m := msg.GetImageMessage()
		return "image", m.GetCaption(), &mediaDescriptor{
			downloadable:      m,
			mime:              m.GetMimetype(),
			embeddedThumbnail: m.GetJPEGThumbnail(),
		}
	case msg.GetVideoMessage() != nil:
		m := msg.GetVideoMessage()
		return "video", m.GetCaption(), &mediaDescriptor{
			downloadable:      m,
			mime:              m.GetMimetype(),
			embeddedThumbnail: m.GetJPEGThumbnail(),
		}
	case msg.GetAudioMessage() != nil:
		m := msg.GetAudioMessage()
		return "audio", "", &mediaDescriptor{downloadable: m, mime: m.GetMimetype()}
	case msg.GetDocumentMessage() != nil:
		m := msg.GetDocumentMessage()
		return "document", m.GetCaption(), &mediaDescriptor{
			downloadable:      m,
			mime:              m.GetMimetype(),
			filename:          m.GetFileName(),
			embeddedThumbnail: m.GetJPEGThumbnail(),
		}
	case msg.GetStickerMessage() != nil:
		m := msg.GetStickerMessage()
		return "sticker", "", &mediaDescriptor{downloadable: m, mime: m.GetMimetype()}
	case msg.GetLocationMessage() != nil:
		l := msg.GetLocationMessage()
		return "location", coordinates(l.GetDegreesLatitude(), l.GetDegreesLongitude()), &mediaDescriptor{
			embeddedThumbnail: l.GetJPEGThumbnail(),
			locationName:      strings.TrimSpace(l.GetName()),
			locationAddress:   strings.TrimSpace(l.GetAddress()),
		}
	case msg.GetLiveLocationMessage() != nil:
		// A live location is stored as a plain location at the position it
		// was shared from (no place name); later position updates are not
		// tracked.
		l := msg.GetLiveLocationMessage()
		return "location", coordinates(l.GetDegreesLatitude(), l.GetDegreesLongitude()), &mediaDescriptor{
			embeddedThumbnail: l.GetJPEGThumbnail(),
		}
	case msg.GetContactMessage() != nil:
		return "contact", msg.GetContactMessage().GetDisplayName(), nil
	case msg.GetReactionMessage() != nil:
		return "reaction", msg.GetReactionMessage().GetText(), nil
	case msg.GetProtocolMessage() != nil:
		return classifyProtocol(msg.GetProtocolMessage().GetType())

	// Rich / interactive types that aren't strictly media — keep
	// message_type='other' but populate body with an informative label so
	// the bubble + chat-list preview both render something useful.
	case msg.GetPollCreationMessage() != nil:
		return "other", pollPreview(msg.GetPollCreationMessage().GetName(), pollOptionNames(msg.GetPollCreationMessage().GetOptions())), nil
	case msg.GetPollCreationMessageV2() != nil:
		return "other", pollPreview(msg.GetPollCreationMessageV2().GetName(), pollOptionNames(msg.GetPollCreationMessageV2().GetOptions())), nil
	case msg.GetPollCreationMessageV3() != nil:
		return "other", pollPreview(msg.GetPollCreationMessageV3().GetName(), pollOptionNames(msg.GetPollCreationMessageV3().GetOptions())), nil
	case msg.GetPollUpdateMessage() != nil:
		return "other", "🗳️ Voto en encuesta", nil

	// Encryption-protocol envelopes — silently classified as 'system' so
	// the UI hides them (bodylessPlaceholder returns null for system).
	// Not user-facing content, just a side effect of group / sender-key
	// setup that whatsmeow surfaces alongside real messages.
	case msg.GetSenderKeyDistributionMessage() != nil:
		return "system", "", nil
	// An album header only announces how many photos follow; each photo
	// arrives as its own associatedChildMessage and is classified on its own.
	case msg.GetAlbumMessage() != nil:
		return "system", "", nil
	// Encrypted edits / reactions that the live path could not decrypt (or
	// that arrive through history sync): nothing to show.
	case msg.GetSecretEncryptedMessage() != nil, msg.GetEncReactionMessage() != nil:
		return "system", "", nil
	case msg.GetButtonsMessage() != nil:
		content := strings.TrimSpace(msg.GetButtonsMessage().GetContentText())
		if content == "" {
			content = "Mensaje con botones"
		}
		return "other", "🔘 " + content, nil
	case msg.GetButtonsResponseMessage() != nil:
		return "other", "▶ " + msg.GetButtonsResponseMessage().GetSelectedDisplayText(), nil
	case msg.GetListMessage() != nil:
		title := strings.TrimSpace(msg.GetListMessage().GetTitle())
		if title == "" {
			title = strings.TrimSpace(msg.GetListMessage().GetDescription())
		}
		if title == "" {
			title = "Lista interactiva"
		}
		return "other", "📋 " + title, nil
	case msg.GetListResponseMessage() != nil:
		return "other", "▶ " + msg.GetListResponseMessage().GetTitle(), nil
	case msg.GetTemplateMessage() != nil:
		return "other", "📋 Plantilla", nil

	default:
		// Diagnostic: list the proto field names actually populated on
		// this Message so we can extend the classifier next time. The
		// body is shown in the bubble + chat preview so any uncovered
		// type becomes visible at a glance instead of a generic
		// "Mensaje no compatible".
		fields := setProtoFields(msg)
		if len(fields) > 0 {
			return "other", "[proto: " + strings.Join(fields, ", ") + "]", nil
		}
		return "other", "", nil
	}
}

// classifyProtocol maps the ProtocolMessage subtypes that are not edits or
// deletes. Plumbing (ephemeral settings, history-sync notifications, key
// shares, app state, peer data, LID migration, ...) is 'system' and never
// stored. Anything else stays 'other' but names its subtype in the body so
// the logs and the DB show what it was; the web UI hides such rows.
func classifyProtocol(t waProto.ProtocolMessage_Type) (string, string, *mediaDescriptor) {
	switch t {
	case waProto.ProtocolMessage_REVOKE:
		return "revoked", "", nil
	case waProto.ProtocolMessage_MESSAGE_EDIT,
		waProto.ProtocolMessage_EPHEMERAL_SETTING,
		waProto.ProtocolMessage_EPHEMERAL_SYNC_RESPONSE,
		waProto.ProtocolMessage_HISTORY_SYNC_NOTIFICATION,
		waProto.ProtocolMessage_APP_STATE_SYNC_KEY_SHARE,
		waProto.ProtocolMessage_APP_STATE_SYNC_KEY_REQUEST,
		waProto.ProtocolMessage_MSG_FANOUT_BACKFILL_REQUEST,
		waProto.ProtocolMessage_INITIAL_SECURITY_NOTIFICATION_SETTING_SYNC,
		waProto.ProtocolMessage_APP_STATE_FATAL_EXCEPTION_NOTIFICATION,
		waProto.ProtocolMessage_SHARE_PHONE_NUMBER,
		waProto.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_MESSAGE,
		waProto.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_RESPONSE_MESSAGE,
		waProto.ProtocolMessage_REQUEST_WELCOME_MESSAGE,
		waProto.ProtocolMessage_MEDIA_NOTIFY_MESSAGE,
		waProto.ProtocolMessage_CLOUD_API_THREAD_CONTROL_NOTIFICATION,
		waProto.ProtocolMessage_LID_MIGRATION_MAPPING_SYNC,
		waProto.ProtocolMessage_LIMIT_SHARING,
		waProto.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE,
		waProto.ProtocolMessage_MESSAGE_UNSCHEDULE,
		waProto.ProtocolMessage_CHAT_THEME_SETTING,
		waProto.ProtocolMessage_MARK_AS_VERIFIED_ACTION,
		waProto.ProtocolMessage_COEX_STATE_SYNC,
		waProto.ProtocolMessage_SHARED_DEVICE_CONTACT_HASH_KEY_SHARE,
		waProto.ProtocolMessage_SHARED_DEVICE_CONTACT_HASH_KEY_REQUEST:
		return "system", "", nil
	}
	return "other", "[proto: protocolMessage/" + t.String() + "]", nil
}

// setProtoFields returns the names of fields populated on a proto Message
// using reflection. Filters out a couple of envelope fields that show up
// on nearly every message and aren't useful for diagnostics.
func setProtoFields(msg *waProto.Message) []string {
	if msg == nil {
		return nil
	}
	skip := map[string]bool{
		"messageContextInfo": true,
	}
	var out []string
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		name := string(fd.Name())
		if !skip[name] {
			out = append(out, name)
		}
		return true
	})
	return out
}

func pollOptionNames(opts []*waProto.PollCreationMessage_Option) []string {
	out := make([]string, 0, len(opts))
	for _, o := range opts {
		if name := strings.TrimSpace(o.GetOptionName()); name != "" {
			out = append(out, name)
		}
	}
	return out
}

func pollPreview(name string, options []string) string {
	parts := []string{"📊 Encuesta"}
	if n := strings.TrimSpace(name); n != "" {
		parts[0] = "📊 " + n
	}
	for _, o := range options {
		parts = append(parts, "• "+o)
	}
	return strings.Join(parts, "\n")
}

type mediaDescriptor struct {
	// downloadable is nil for a location: there is no file to fetch, only
	// the embedded map preview.
	downloadable whatsmeow.DownloadableMessage
	mime         string
	filename     string
	// Sender-embedded inline preview, if the proto carried one. We keep
	// these as the option-1 source for media_thumbnail_url — much cheaper
	// than rendering our own and works for the long tail of formats
	// (HEIC, video first frame, doc cover) we can't generate locally. For a
	// location it is WhatsApp's rendered map tile.
	embeddedThumbnail []byte
	// The place a location points at (empty for a bare pin or a live
	// location).
	locationName    string
	locationAddress string
}

// coordinates is the body of every location row: "lat, lng" with 6
// decimals. The web inbox parses the pin back out of it.
func coordinates(lat, lng float64) string {
	return fmt.Sprintf("%.6f, %.6f", lat, lng)
}

// locationFields are the location_name / location_address values of a row,
// clipped to the column widths.
func locationFields(m *mediaDescriptor) (name, address sql.NullString) {
	if m == nil {
		return
	}
	return nullString(truncateRunes(m.locationName, store.LocationNameMax)),
		nullString(truncateRunes(m.locationAddress, store.LocationAddressMax))
}

// uploadLocationPreview stores a location's embedded map preview through the
// thumbnail path and returns its public URL (NULL when there is none or the
// upload failed). There is no original file, so the preview is keyed by the
// hash of its own bytes: the same pin shared twice reuses one file.
func (b *Bridge) uploadLocationPreview(msgID string, m *mediaDescriptor) sql.NullString {
	if m == nil || m.downloadable != nil || len(m.embeddedThumbnail) == 0 || b.uploadThumbnail == nil {
		return sql.NullString{}
	}
	sum := sha256.Sum256(m.embeddedThumbnail)
	turl, err := b.uploadThumbnail(hex.EncodeToString(sum[:]), m.embeddedThumbnail)
	if err != nil {
		b.logger.Warnf("SFTP upload location preview for %s: %v", msgID, err)
		return sql.NullString{}
	}
	return nullString(turl)
}

// deriveInboundThumbnail picks the JPEG bytes we'll persist as the
// chat-bubble preview for an incoming media message.
//
// Priority:
//  1. Sender-embedded thumbnail from the proto (DocumentMessage.JPEGThumbnail,
//     etc.) — free, already encoded, works for any sender-rendered format.
//  2. For PDFs only, fall back to rendering the first page via pdftoppm so
//     senders whose clients don't pre-render get one anyway.
//
// Returns (nil, nil) when neither option produces bytes — that's an
// expected outcome (e.g. an mp3 attachment, or a PDF on a host without
// poppler) and not an error worth bubbling up.
func (b *Bridge) deriveInboundThumbnail(ctx context.Context, msgType string, info *mediaDescriptor, data []byte) ([]byte, error) {
	if info == nil {
		return nil, nil
	}
	if len(info.embeddedThumbnail) > 0 {
		return info.embeddedThumbnail, nil
	}
	// Only PDFs justify the subprocess cost; other doc types
	// (Office files, archives) would need format-specific renderers
	// we're not pulling in.
	if msgType == "document" && strings.Contains(info.mime, "pdf") {
		prev, err := media.ExtractPDFPreview(ctx, data)
		if err != nil {
			return nil, err
		}
		return prev.JPEGThumbnail, nil
	}
	return nil, nil
}

func previewFor(msgType, body string, m *mediaDescriptor) string {
	// A location's body is its coordinates: never show those in the list.
	if msgType == "location" {
		name := ""
		if m != nil {
			name = m.locationName
		}
		return locationLabel(name)
	}
	if body != "" {
		return truncate(body, 160)
	}
	switch msgType {
	case "image":
		return "📷 Imagen"
	case "video":
		return "🎥 Video"
	case "audio":
		return "🎤 Audio"
	case "document":
		if m != nil && m.filename != "" {
			return "📄 " + m.filename
		}
		return "📄 Documento"
	case "sticker":
		return "Sticker"
	case "contact":
		return "👤 Contacto"
	case "reaction":
		return body
	case "revoked":
		return "Mensaje eliminado"
	}
	return ""
}

// locationLabel names a location in the chat list and in quotes: its place
// name when it has one.
func locationLabel(name string) string {
	if name = strings.TrimSpace(name); name != "" {
		return truncate("📍 "+name, 160)
	}
	return "📍 Ubicación"
}

func defaultStatus(fromMe bool) string {
	if fromMe {
		return "sent"
	}
	return "received"
}

// truncate shortens s to n characters (not bytes: cutting inside a UTF-8
// sequence makes MySQL reject the whole insert) and appends an ellipsis.
func truncate(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}

func nullString(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

// WatchProfilePics periodically refreshes wa_chats.profile_pic_url for
// non-group chats whose stored URL is approaching its 24-48h WhatsApp
// signed-URL expiry. The frontend falls back to initials on 404 so a
// stale URL doesn't break the UI, but a fresh one keeps avatars visible
// in quiet chats that no longer trigger UpsertChat on each message.
func (b *Bridge) WatchProfilePics(ctx context.Context) error {
	// First sweep ~5min after start (lets the initial history sync settle
	// without us contesting CPU/network), then every 30min thereafter.
	// Refresh anything older than ~18h, well under WhatsApp's 24h floor.
	const staleAfter = 18 * time.Hour
	const batchLimit = 30
	timer := time.NewTimer(5 * time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if b.client.IsConnected() {
				b.refreshStaleProfilePics(ctx, staleAfter, batchLimit)
			}
			timer.Reset(30 * time.Minute)
		}
	}
}

func (b *Bridge) refreshStaleProfilePics(ctx context.Context, staleAfter time.Duration, limit int) {
	jids, err := b.store.FindStaleProfilePics(ctx, staleAfter, limit)
	if err != nil {
		b.logger.Warnf("FindStaleProfilePics: %v", err)
		return
	}
	if len(jids) == 0 {
		return
	}
	b.logger.Infof("Refreshing %d stale profile pic URL(s)", len(jids))
	refreshed := 0
	for _, jidStr := range jids {
		if ctx.Err() != nil {
			return
		}
		jid, err := types.ParseJID(jidStr)
		if err != nil {
			continue
		}
		pic, err := b.client.GetProfilePictureInfo(ctx, jid, nil)
		newURL := ""
		if err == nil && pic != nil {
			newURL = pic.URL
		}
		if err := b.store.UpdateProfilePic(ctx, jidStr, newURL); err != nil {
			b.logger.Warnf("UpdateProfilePic %s: %v", jidStr, err)
			continue
		}
		if newURL != "" {
			refreshed++
		}
		// Tiny pause to avoid hammering WhatsApp's profile-pic endpoint
		// when there's a big backlog (first run after the column lands
		// will sweep every chat).
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	b.logger.Infof("Profile pic refresh: %d/%d entries got new URLs", refreshed, len(jids))
}

// WatchTypingOutbound flushes queued ChatPresence requests written by
// the React inbox into WhatsApp. Atomic drain-and-delete: each tick
// reads whatever rows are in wa_typing_outbound, deletes them, then
// calls SendChatPresence outside the DB transaction. Lossy on purpose —
// presence is ephemeral; a dropped state will be superseded by the
// next keystroke or by the natural TTL.
func (b *Bridge) WatchTypingOutbound(ctx context.Context) error {
	// 500ms is fast enough that "starts typing" feels live without
	// pegging MySQL. We also short-circuit when not connected.
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if !b.client.IsConnected() {
				continue
			}
			b.flushTypingOutbound(ctx)
		}
	}
}

func (b *Bridge) flushTypingOutbound(ctx context.Context) {
	batch, err := b.store.DrainTypingOutbound(ctx, 25)
	if err != nil {
		b.logger.Warnf("DrainTypingOutbound: %v", err)
		return
	}
	for _, r := range batch {
		jid, err := types.ParseJID(r.ChatJID)
		if err != nil {
			b.logger.Warnf("Typing outbound: bad JID %s: %v", r.ChatJID, err)
			continue
		}
		var state types.ChatPresence
		switch r.State {
		case "composing":
			state = types.ChatPresenceComposing
		case "paused":
			state = types.ChatPresencePaused
		default:
			continue
		}
		if err := b.client.SendChatPresence(ctx, jid, state, types.ChatPresenceMediaText); err != nil {
			// Not retried — the next keystroke will refresh.
			b.logger.Warnf("SendChatPresence %s %s: %v", r.ChatJID, state, err)
		}
	}
}

// WatchOutbound polls wa_outbound for pending rows and sends them via
// whatsmeow. On success it stamps status='sent' + whatsapp_message_id and
// also inserts a row into wa_messages so the UI sees the outbound message
// on the next listMessages poll without waiting for an event echo (which
// whatsmeow doesn't always deliver back to the originating device).
func (b *Bridge) WatchOutbound(ctx context.Context) error {
	// 500ms keeps perceived send latency close to network RTT without
	// hammering MySQL — even at one outbox check per 500ms across a quiet
	// queue, this is ~120 cheap indexed reads per minute.
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if !b.client.IsConnected() {
				continue
			}
			if err := b.processOutboundBatch(ctx); err != nil {
				b.logger.Warnf("processOutboundBatch: %v", err)
			}
		}
	}
}

type outboundRow struct {
	ID              int64
	ClientRequestID string
	ChatJID         string
	Body            string
	Kind            string // "text", "image", "document", "audio", "video", "reaction", "location"
	MediaURL        sql.NullString
	MediaMime       sql.NullString
	MediaFilename   sql.NullString
	MediaSize       sql.NullInt64
	MediaSHA256     sql.NullString
	Attempts        int
	// QuotedMessageID is the reply target of a text/media row, and the
	// reacted-to message of kind='reaction'.
	QuotedMessageID sql.NullString
}

// outboundBackoffSQL is the WHERE clause that holds a row back after N
// failed attempts for the per-attempt backoff (bare 0 for attempts=0, so
// brand-new rows go out immediately). Shared by the pending and the
// new-chat (status='resolve') queries.
const outboundBackoffSQL = `(
		    last_attempt_at IS NULL
		    OR last_attempt_at < (UTC_TIMESTAMP() - INTERVAL (CASE attempts
		        WHEN 0 THEN 0
		        WHEN 1 THEN 10
		        WHEN 2 THEN 30
		        WHEN 3 THEN 60
		        WHEN 4 THEN 120
		        ELSE 300 END) SECOND)
		  )`

// Cap on retries before we permanently mark a row 'failed'. Tuned with
// the backoff schedule below to ~9 minutes of total elapsed time before
// giving up (10 + 30 + 60 + 120 + 300 ≈ 520s).
const outboundMaxAttempts = 5

func (b *Bridge) processOutboundBatch(ctx context.Context) error {
	var batch []outboundRow
	// Without the quoted_message_id column (migration not applied yet) the
	// bridge keeps working with the legacy column list: no replies/reactions.
	err := b.store.Fallback("wa_outbound.quoted_message_id", func() (err error) {
		batch, err = b.queryPendingOutbound(ctx, true)
		return err
	}, func() (err error) {
		batch, err = b.queryPendingOutbound(ctx, false)
		return err
	})
	if err != nil {
		return err
	}
	for _, r := range batch {
		b.sendOutboundRow(ctx, r)
	}
	// New chats by phone (status='resolve') after the existing-chat rows:
	// at most one per tick, paced by newChatMinGap.
	b.processNewChats(ctx)
	return nil
}

func (b *Bridge) queryPendingOutbound(ctx context.Context, withQuote bool) ([]outboundRow, error) {
	// The CASE expression mirrors the per-attempt backoff: a row that's
	// failed N times waits backoffForAttempt(N) seconds before its next
	// SELECT picks it up. Bare 0 for attempts=0 makes brand-new rows
	// process immediately.
	quoteCol := "NULL"
	if withQuote {
		quoteCol = "quoted_message_id"
	}
	rows, err := b.store.DB().QueryContext(ctx, `
		SELECT id, client_request_id, chat_jid, body, kind,
		       media_url, media_mime, media_filename, media_size, media_sha256,
		       attempts, `+quoteCol+`
		FROM wa_outbound
		WHERE status = 'pending'
		  AND attempts < ?
		  AND `+outboundBackoffSQL+`
		ORDER BY id
		LIMIT 10
	`, outboundMaxAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []outboundRow
	for rows.Next() {
		var r outboundRow
		if err := rows.Scan(
			&r.ID, &r.ClientRequestID, &r.ChatJID, &r.Body, &r.Kind,
			&r.MediaURL, &r.MediaMime, &r.MediaFilename, &r.MediaSize, &r.MediaSHA256,
			&r.Attempts, &r.QuotedMessageID,
		); err != nil {
			return nil, err
		}
		batch = append(batch, r)
	}
	return batch, rows.Err()
}

func (b *Bridge) sendOutboundRow(ctx context.Context, r outboundRow) {
	chatJID, err := types.ParseJID(r.ChatJID)
	if err != nil {
		// Bad JID is not a transient error — no point retrying.
		b.markOutboundPermanentlyFailed(ctx, r.ID, "INVALID_JID", "invalid chat_jid: "+err.Error())
		return
	}

	// Storage key for wa_chats / wa_messages: canonicalize so an outbound
	// row queued under PN doesn't recreate a PN twin if WhatsApp routes
	// the matching inbound through LID.
	storeChatJID := b.canonicalChatJID(ctx, chatJID).String()

	if r.Kind == "reaction" {
		b.sendReactionRow(ctx, r, chatJID, storeChatJID)
		return
	}

	// Reply target: look the quoted row up first (cheap) so a transient DB
	// error retries before any media is uploaded.
	var quote *outboundQuote
	if r.QuotedMessageID.Valid && r.QuotedMessageID.String != "" {
		q, err := b.lookupQuote(ctx, r, chatJID, storeChatJID)
		if err != nil {
			b.markOutboundAttempt(ctx, r, "quote lookup: "+err.Error())
			return
		}
		quote = q
	}

	var (
		msg      *waProto.Message
		msgType  string
		thumbURL sql.NullString
		place    *outboundLocation
		sendErr  error
	)
	if r.Kind == "location" {
		msgType = "location"
		msg, place, sendErr = b.buildLocationMessage(ctx, r)
	} else {
		msg, msgType, thumbURL, sendErr = b.buildOutboundMessage(ctx, r)
	}
	if sendErr != nil {
		// buildOutboundMessage marks permanent failures itself for bad
		// configuration; re-marking them here would reset attempts and
		// overwrite the real reason. Anything else is transient (SFTP,
		// upload to WhatsApp CDN) and gets the normal backoff treatment.
		if !errors.Is(sendErr, errOutboundPermanent) {
			b.markOutboundAttempt(ctx, r, sendErr.Error())
		}
		return
	}

	if quote != nil {
		msg = attachQuote(msg, quote.ctxInfo)
	}

	resp, err := b.sendMessage(ctx, chatJID, msg)
	if err != nil {
		b.markOutboundAttempt(ctx, r, err.Error())
		return
	}

	// Stamp the outbound row.
	if _, err := b.store.DB().ExecContext(ctx, `
		UPDATE wa_outbound
		SET status = 'sent',
		    whatsapp_message_id = ?,
		    sent_at = NOW(),
		    error_message = NULL
		WHERE id = ?
	`, resp.ID, r.ID); err != nil {
		b.logger.Warnf("Failed to mark outbound %d sent: %v", r.ID, err)
	}

	// Insert into wa_messages so the UI sees the message right away.
	// Carry the client_request_id forward so the React inbox can match
	// its optimistic bubble against this real row deterministically,
	// regardless of whether send.php has already responded with the
	// whatsapp_message_id (the two race).
	//
	// Media metadata is the public URL the PHP gateway already stored —
	// not the WhatsApp CDN URL, which is encrypted and useless to the UI.
	msgRow := store.Message{
		ID:                resp.ID,
		ChatJID:           storeChatJID,
		SenderJID:         nullString(b.selfJID()),
		FromMe:            true,
		MessageType:       msgType,
		Body:              nullString(r.Body),
		MediaURL:          r.MediaURL,
		MediaMime:         r.MediaMime,
		MediaSize:         r.MediaSize,
		MediaFilename:     r.MediaFilename,
		MediaSHA256:       r.MediaSHA256,
		MediaThumbnailURL: thumbURL,
		ClientRequestID:   nullString(r.ClientRequestID),
		Timestamp:         resp.Timestamp,
		Status:            sql.NullString{String: "sent", Valid: true},
	}
	if quote != nil {
		msgRow.QuotedMessageID = nullString(r.QuotedMessageID.String)
		msgRow.QuotedPreview = nullString(quote.preview)
		msgRow.QuotedSenderJID = nullString(quote.senderJID)
	}
	if place != nil {
		// The body the web inbox parses the pin from, in the one format
		// every location row uses, plus the place it shows on the card.
		msgRow.Body = nullString(coordinates(place.lat, place.lng))
		msgRow.LocationName = nullString(place.name)
		msgRow.LocationAddress = nullString(place.address)
	}
	if err := b.store.InsertMessage(ctx, msgRow); err != nil {
		b.logger.Warnf("Insert outbound wa_messages %s: %v", resp.ID, err)
	}

	// Reflect on chat tail so the chat list re-sorts.
	preview := r.Body
	if place != nil {
		// Never the coordinates: "📍 <place>".
		preview = locationLabel(place.name)
	} else if preview == "" {
		preview = previewForKind(msgType, r.MediaFilename.String)
	}
	chatRow := store.Chat{
		JID:                storeChatJID,
		LastMessageAt:      sql.NullTime{Time: resp.Timestamp, Valid: true},
		LastMessagePreview: nullString(truncate(preview, 160)),
		LastMessageFromMe:  true,
		IncrementUnread:    false,
	}
	if err := b.store.UpsertChat(ctx, chatRow); err != nil {
		b.logger.Warnf("Outbound UpsertChat %s: %v", storeChatJID, err)
	}

	b.logger.Infof("Sent outbound %d (%s, %s) -> %s", r.ID, resp.ID, msgType, storeChatJID)
}

// outboundQuote is a resolved reply target.
type outboundQuote struct {
	ctxInfo   *waProto.ContextInfo
	preview   string // stored in wa_messages.quoted_preview
	senderJID string // stored in wa_messages.quoted_sender_jid
}

// lookupQuote resolves the message a reply points at. A target that is not
// in the table (or whose author we cannot name in a group) is not an error:
// the message goes out as a plain one and the reason is logged.
func (b *Bridge) lookupQuote(ctx context.Context, r outboundRow, chatJID types.JID, storeChatJID string) (*outboundQuote, error) {
	row, found, err := b.findMessageRow(ctx, r, storeChatJID)
	if err != nil {
		return nil, err
	}
	if !found {
		b.logger.Infof("Outbound %d: quoted message %s not found, sending without quote", r.ID, r.QuotedMessageID.String)
		return nil, nil
	}
	if !row.Quotable() {
		// A deleted message's body is kept for audit only: quoting it
		// would send the deleted text back to every recipient.
		b.logger.Infof("Outbound %d: quoted message %s was deleted or cannot be quoted, sending without quote", r.ID, r.QuotedMessageID.String)
		return nil, nil
	}
	participant := participantFor(row, chatJID, b.ownPN(), b.ownLID())
	if participant.IsEmpty() {
		b.logger.Infof("Outbound %d: author of quoted message %s unknown, sending without quote", r.ID, r.QuotedMessageID.String)
		return nil, nil
	}
	return &outboundQuote{
		ctxInfo:   buildQuoteContext(r.QuotedMessageID.String, participant, row),
		preview:   truncateRunes(quoteLabel(row.MessageType, row.Body.String, row.MediaFilename.String), quotedPreviewMax),
		senderJID: participant.String(),
	}, nil
}

// findMessageRow loads the row an outbound reply / reaction targets. The
// PHP gateway validated the id against the chat_jid it queued, so that key
// goes first; the canonical key covers a LID/PN rewrite.
func (b *Bridge) findMessageRow(ctx context.Context, r outboundRow, storeChatJID string) (store.QuotedRow, bool, error) {
	id := r.QuotedMessageID.String
	row, found, err := b.store.GetQuotedRow(ctx, r.ChatJID, id)
	if err != nil || found || storeChatJID == r.ChatJID {
		return row, found, err
	}
	return b.store.GetQuotedRow(ctx, storeChatJID, id)
}

// sendReactionRow sends a reaction (kind='reaction': body = the emoji, empty
// body = remove, quoted_message_id = the reacted-to message) and records the
// reaction row, replacing our previous one on that message.
func (b *Bridge) sendReactionRow(ctx context.Context, r outboundRow, chatJID types.JID, storeChatJID string) {
	if !r.QuotedMessageID.Valid || r.QuotedMessageID.String == "" {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "REACTION_TARGET", "reaction without a target message")
		return
	}
	row, found, err := b.findMessageRow(ctx, r, storeChatJID)
	if err != nil {
		b.markOutboundAttempt(ctx, r, "reaction target lookup: "+err.Error())
		return
	}
	if !found {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "REACTION_TARGET", "reacted message not found: "+r.QuotedMessageID.String)
		return
	}
	if !row.Quotable() {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "REACTION_TARGET", "reacted message was deleted or cannot take a reaction: "+r.QuotedMessageID.String)
		return
	}
	sender := participantFor(row, chatJID, b.ownPN(), b.ownLID())
	if sender.IsEmpty() {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "REACTION_TARGET", "author of the reacted message is unknown")
		return
	}
	msg := b.client.BuildReaction(chatJID, sender, r.QuotedMessageID.String, r.Body)
	resp, err := b.client.SendMessage(ctx, chatJID, msg)
	if err != nil {
		b.markOutboundAttempt(ctx, r, err.Error())
		return
	}
	if _, err := b.store.DB().ExecContext(ctx, `
		UPDATE wa_outbound
		SET status = 'sent',
		    whatsapp_message_id = ?,
		    sent_at = NOW(),
		    error_message = NULL
		WHERE id = ?
	`, resp.ID, r.ID); err != nil {
		b.logger.Warnf("Failed to mark outbound %d sent: %v", r.ID, err)
	}
	if err := b.store.UpsertReaction(ctx, store.Reaction{
		ID:        resp.ID,
		ChatJID:   storeChatJID,
		SenderJID: nullString(b.selfJID()),
		FromMe:    true,
		IsGroup:   chatJID.Server == types.GroupServer,
		TargetID:  r.QuotedMessageID.String,
		Emoji:     r.Body,
		Timestamp: resp.Timestamp,
	}); err != nil {
		b.logger.Warnf("Outbound %d: store reaction: %v", r.ID, err)
	}
	b.logger.Infof("Sent outbound %d (%s, reaction) -> %s", r.ID, resp.ID, storeChatJID)
}

// ownPN / ownLID are our own account JIDs without the device suffix.
func (b *Bridge) ownPN() types.JID {
	if b.client == nil || b.client.Store.ID == nil {
		return types.EmptyJID
	}
	return b.client.Store.ID.ToNonAD()
}

func (b *Bridge) ownLID() types.JID {
	if b.client == nil {
		return types.EmptyJID
	}
	return b.client.Store.GetLID().ToNonAD()
}

// buildOutboundMessage materialises the proto message to send for a row,
// reading any media bytes from the shared SFTP host and uploading them to
// WhatsApp's CDN. Returns the message, the wa_messages.message_type
// string to record, an optional thumbnail public URL to persist on the
// outbound wa_messages row (empty if no thumbnail was generated /
// uploaded), and a non-nil error on retryable failure.
func (b *Bridge) buildOutboundMessage(ctx context.Context, r outboundRow) (*waProto.Message, string, sql.NullString, error) {
	var thumbURL sql.NullString
	kind := r.Kind
	if kind == "" {
		kind = "text"
	}

	if kind == "text" {
		return &waProto.Message{
			Conversation: proto.String(r.Body),
		}, "text", thumbURL, nil
	}

	mediaType, ok := mediaTypeForKind(kind)
	if !ok {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "UNSUPPORTED_KIND", "unsupported kind: "+kind)
		return nil, "", thumbURL, fmt.Errorf("unsupported kind %q: %w", kind, errOutboundPermanent)
	}
	if !r.MediaURL.Valid || r.MediaURL.String == "" {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "MEDIA", "media row missing media_url")
		return nil, "", thumbURL, fmt.Errorf("media row missing media_url: %w", errOutboundPermanent)
	}

	basename := b.uploader.BasenameFromPublicURL(r.MediaURL.String)
	if basename == "" {
		b.markOutboundPermanentlyFailed(ctx, r.ID, "MEDIA",
			"media_url path is not under public_base_url ("+b.cfg.Media.PublicBaseURL+"): "+r.MediaURL.String)
		return nil, "", thumbURL, fmt.Errorf("media_url %q is not under the configured public base: %w", r.MediaURL.String, errOutboundPermanent)
	}
	data, err := b.uploader.Read(basename)
	if err != nil {
		return nil, "", thumbURL, fmt.Errorf("read media: %w", err)
	}

	up, err := b.client.Upload(ctx, data, mediaType)
	if err != nil {
		return nil, "", thumbURL, fmt.Errorf("upload to WA CDN: %w", err)
	}

	mime := r.MediaMime.String
	switch kind {
	case "image":
		img := &waProto.ImageMessage{
			Caption:       protoStringPtrOrNil(r.Body),
			Mimetype:      proto.String(mime),
			URL:           &up.URL,
			DirectPath:    &up.DirectPath,
			MediaKey:      up.MediaKey,
			FileEncSHA256: up.FileEncSHA256,
			FileSHA256:    up.FileSHA256,
			FileLength:    &up.FileLength,
		}
		// Inline JPEG thumbnail + dimensions are what makes WhatsApp
		// render an actual preview in chat instead of a gray placeholder
		// that the recipient has to tap to download. Thumbnail
		// generation is best-effort — an unknown image format (e.g.
		// HEIC, which Go's stdlib can't decode) just sends without a
		// preview rather than failing the whole message.
		//
		// The image bubble in our React UI uses media_url directly
		// (full-res image), so we don't bother persisting the thumbnail
		// for outbound images — the sender already sees the file inline.
		if thumb, w, h, terr := media.MakeImageThumbnail(data); terr == nil {
			img.JPEGThumbnail = thumb
			wu, hu := uint32(w), uint32(h)
			img.Width, img.Height = &wu, &hu
		} else {
			b.logger.Warnf("Outbound %d: thumbnail skipped (%s): %v", r.ID, mime, terr)
		}
		return &waProto.Message{ImageMessage: img}, "image", thumbURL, nil

	case "video":
		return &waProto.Message{
			VideoMessage: &waProto.VideoMessage{
				Caption:       protoStringPtrOrNil(r.Body),
				Mimetype:      proto.String(mime),
				URL:           &up.URL,
				DirectPath:    &up.DirectPath,
				MediaKey:      up.MediaKey,
				FileEncSHA256: up.FileEncSHA256,
				FileSHA256:    up.FileSHA256,
				FileLength:    &up.FileLength,
			},
		}, "video", thumbURL, nil

	case "audio":
		return &waProto.Message{
			AudioMessage: &waProto.AudioMessage{
				Mimetype:      proto.String(mime),
				URL:           &up.URL,
				DirectPath:    &up.DirectPath,
				MediaKey:      up.MediaKey,
				FileEncSHA256: up.FileEncSHA256,
				FileSHA256:    up.FileSHA256,
				FileLength:    &up.FileLength,
			},
		}, "audio", thumbURL, nil

	case "document":
		doc := &waProto.DocumentMessage{
			FileName:      protoStringPtrOrNil(r.MediaFilename.String),
			Mimetype:      proto.String(mime),
			URL:           &up.URL,
			DirectPath:    &up.DirectPath,
			MediaKey:      up.MediaKey,
			FileEncSHA256: up.FileEncSHA256,
			FileSHA256:    up.FileSHA256,
			FileLength:    &up.FileLength,
		}
		// Title is the human-readable name WhatsApp displays on the
		// document card; default it to the original filename so the
		// recipient sees something sensible even when pdfinfo doesn't
		// surface a Title metadata field.
		if r.MediaFilename.String != "" {
			doc.Title = proto.String(r.MediaFilename.String)
		}
		// PDF cover thumbnail + page count is what turns the document
		// card from a generic paper-clip blob into a real first-page
		// preview. Best-effort — when poppler isn't installed we just
		// send the document without a preview.
		//
		// We also persist the rendered thumbnail to SFTP so the sender's
		// own chat (rendered by the React UI from wa_messages) shows
		// the same cover the recipient will see.
		if strings.Contains(mime, "pdf") {
			if prev, err := media.ExtractPDFPreview(ctx, data); err == nil {
				if prev.PageCount > 0 {
					pc := uint32(prev.PageCount)
					doc.PageCount = &pc
				}
				if prev.Title != "" {
					doc.Title = proto.String(prev.Title)
				}
				if len(prev.JPEGThumbnail) > 0 {
					doc.JPEGThumbnail = prev.JPEGThumbnail
					tw, th := uint32(prev.ThumbnailWidth), uint32(prev.ThumbnailHeight)
					doc.ThumbnailWidth, doc.ThumbnailHeight = &tw, &th
					if r.MediaSHA256.Valid && r.MediaSHA256.String != "" {
						if turl, uerr := b.uploader.UploadThumbnail(r.MediaSHA256.String, prev.JPEGThumbnail); uerr == nil {
							thumbURL = nullString(turl)
						} else {
							b.logger.Warnf("Outbound %d: SFTP upload thumb: %v", r.ID, uerr)
						}
					}
				}
			} else {
				b.logger.Warnf("Outbound %d: PDF preview skipped: %v", r.ID, err)
			}
		}
		// DocumentMessage's own Caption field is ignored by WhatsApp
		// clients; the supported way to caption a document is to wrap
		// it in DocumentWithCaptionMessage.
		if r.Body != "" {
			return &waProto.Message{
				DocumentWithCaptionMessage: &waProto.FutureProofMessage{
					Message: &waProto.Message{
						DocumentMessage: doc,
					},
				},
			}, "document", thumbURL, nil
		}
		return &waProto.Message{DocumentMessage: doc}, "document", thumbURL, nil
	}

	// Unreachable — mediaTypeForKind already validated kind above.
	return nil, "", thumbURL, fmt.Errorf("internal: unhandled kind %q", kind)
}

func mediaTypeForKind(kind string) (whatsmeow.MediaType, bool) {
	switch kind {
	case "image":
		return whatsmeow.MediaImage, true
	case "video":
		return whatsmeow.MediaVideo, true
	case "audio":
		return whatsmeow.MediaAudio, true
	case "document":
		return whatsmeow.MediaDocument, true
	}
	return "", false
}

func protoStringPtrOrNil(s string) *string {
	if s == "" {
		return nil
	}
	return proto.String(s)
}

// previewForKind returns a chat-list preview when a media message has no
// caption to use. Mirrors the labels used by the React inbox so the chat
// list stays consistent across refreshes.
func previewForKind(kind, filename string) string {
	switch kind {
	case "image":
		return "📷 Imagen"
	case "video":
		return "🎬 Video"
	case "audio":
		return "🎵 Audio"
	case "document":
		if filename != "" {
			return "📄 " + filename
		}
		return "📄 Documento"
	}
	return ""
}

// markOutboundAttempt records a send failure and, if the attempts cap has
// been reached, transitions the row to status='failed' (error_code
// SEND_FAILED). Otherwise the row keeps its status and the next
// processOutboundBatch tick (after the per-attempt backoff window) will
// retry it.
func (b *Bridge) markOutboundAttempt(ctx context.Context, r outboundRow, msg string) {
	b.markAttempt(ctx, r.ID, r.Attempts, codeSendFailed, msg)
}

// markAttempt is markOutboundAttempt for any row: id, its attempts so far,
// and the error_code to write when this attempt reaches the cap. It never
// touches the status below the cap, so a 'resolve' row stays 'resolve'.
func (b *Bridge) markAttempt(ctx context.Context, id int64, attempts int, capCode, msg string) {
	if len(msg) > 500 {
		msg = msg[:500]
	}
	nextAttempts := attempts + 1
	if nextAttempts >= outboundMaxAttempts {
		if err := b.store.FailOutbound(ctx, id, nextAttempts, capCode, msg); err != nil {
			b.logger.Warnf("Failed to mark outbound %d failed: %v", id, err)
			return
		}
		b.logger.Warnf("Outbound %d permanently failed after %d attempts (%s): %s", id, nextAttempts, capCode, msg)
		return
	}
	if _, err := b.store.DB().ExecContext(ctx, `
		UPDATE wa_outbound
		SET attempts = ?,
		    last_attempt_at = UTC_TIMESTAMP(),
		    error_message = ?
		WHERE id = ?
	`, nextAttempts, msg, id); err != nil {
		b.logger.Warnf("Failed to bump attempts on outbound %d: %v", id, err)
		return
	}
	b.logger.Infof("Outbound %d attempt %d/%d failed: %s - will retry", id, nextAttempts, outboundMaxAttempts, msg)
}

// errOutboundPermanent marks an outbound failure that markOutboundPermanentlyFailed
// has already recorded, so the caller doesn't overwrite it with a retry attempt.
var errOutboundPermanent = errors.New("outbound permanently failed")

// markOutboundPermanentlyFailed terminates retries immediately. Use for
// errors that won't fix themselves on the next try (bad JID, etc.). code is
// the machine reason written to error_code (and as the error_message prefix).
func (b *Bridge) markOutboundPermanentlyFailed(ctx context.Context, id int64, code, msg string) {
	// Loud on purpose: a permanent failure means an attachment silently never
	// reaches the customer, and the web UI never re-reads the row to notice.
	b.logger.Errorf("Outbound %d permanently failed (%s): %s", id, code, msg)
	if err := b.store.FailOutbound(ctx, id, outboundMaxAttempts, code, msg); err != nil {
		b.logger.Warnf("Failed to mark outbound %d permanently failed: %v", id, err)
	}
}

func (b *Bridge) selfJID() string {
	if b.client == nil || b.client.Store.ID == nil {
		return ""
	}
	return b.client.Store.ID.String()
}

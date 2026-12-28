package nbus

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Handler processes a decoded nervous-bus envelope. On an error the event
// stays pending and is delivered again after ReapMinIdle, up to MaxDeliveries
// times, then goes to bus.dead_letter. A handler that succeeded is not called
// again for the same event id, but a crash between its side effect and the
// record of it does repeat the call, so an effect that must happen once needs
// its own guard (a unique key on env.ID). A retry can arrive after newer events.
// Return Permanent(err) for a failure that a retry cannot fix.
type Handler func(ctx context.Context, env Envelope) error

// Permanent marks err as one that every retry would repeat, such as a payload
// that does not decode or a name nobody registered. The event is dead-lettered
// at once, unless another handler of the same event still needs a retry.
// Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

// Subscriber consumes events from a nervous-bus Redis Stream using a
// consumer group, so multiple replicas can share the work while each event
// is still delivered at-least-once. Construct with NewSubscriber, register
// handlers with On, then call Run.
type Subscriber struct {
	rdb      *redis.Client
	cfg      Config
	handlers []registration
	logger   *slog.Logger
	// lastID is the newest entry read, where a lost group is recreated.
	lastID string
}

// registration is one handler. key names it in the handled record, so it must
// stay the same across restarts: the pattern plus its position among the
// handlers registered for that pattern.
type registration struct {
	key     string
	pattern string
	handle  Handler
}

// PEL (pending-entries-list) recovery tuning. This mirrors the XAUTOCLAIM
// reaper pattern proven in tachyonac-engine's internal/nbus (reapStale): a
// message is only eligible for reclaim once it has sat unacked for
// ReapMinIdle — long enough that a normal in-flight handler wouldn't trigger
// a false reclaim — and the sweep runs on a fixed cadence so a crashed
// consumer's PEL entries drain on their own instead of leaking forever.
const (
	// ReapMinIdle is how long an entry must sit unacked in the PEL before a
	// different consumer is allowed to reclaim it via XAUTOCLAIM.
	ReapMinIdle = 2 * time.Minute
	// ReapInterval is how often the periodic sweep runs inside Run's loop.
	ReapInterval = 30 * time.Second
	// ReapBatchSize bounds how many stale entries a single XAUTOCLAIM call
	// reclaims, so one sweep can't monopolize the loop if the PEL is large.
	// 100 matches Redis's own XAUTOCLAIM default COUNT.
	ReapBatchSize = 100
	// MaxDeliveries is how many times one entry is delivered before it is
	// dead-lettered. Deliveries that ended in a crash count too, so an event
	// that kills its consumer cannot do so forever.
	MaxDeliveries = 5
	// HandledTTL is how long a group remembers which handlers finished an event.
	HandledTTL = 24 * time.Hour
	// settleTimeout bounds the bookkeeping after a handler, which still runs
	// when shutdown has cancelled the handler's context.
	settleTimeout = 5 * time.Second
)

// NewSubscriber creates a Subscriber. The caller owns the redis client's
// lifetime. Consumer defaults to os.Hostname() when cfg.Consumer is empty.
// If logger is nil, a discard logger is used. The caller must call Run to
// start consuming.
func NewSubscriber(rdb *redis.Client, cfg Config, logger *slog.Logger) *Subscriber {
	if cfg.Consumer == "" {
		if host, err := os.Hostname(); err == nil {
			cfg.Consumer = host
		}
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Subscriber{
		rdb:    rdb,
		cfg:    cfg,
		logger: logger,
		lastID: "$",
	}
}

// On registers a handler for events matching the channel pattern. Patterns
// support "*" (exactly one dot-delimited segment) and "#" (any suffix,
// including zero segments), matching the nervous-bus routing convention used
// across every SDK in this repo.
func (s *Subscriber) On(pattern string, h Handler) {
	n := 0
	for _, r := range s.handlers {
		if r.pattern == pattern {
			n++
		}
	}
	s.handlers = append(s.handlers, registration{pattern + "#" + strconv.Itoa(n), pattern, h})
}

// Run starts the consumer-group loop. It blocks until ctx is cancelled.
// It creates the consumer group on the configured stream (default nbus:all)
// if it doesn't already exist, reclaims anything left over in the PEL from a
// prior crash, then reads new entries via XREADGROUP, dispatching each to
// matching handlers and XACKing it once they all succeed. A periodic
// XAUTOCLAIM sweep (every ReapInterval) redelivers entries whose handler failed
// or whose consumer died. If the group disappears (a server that lost its
// data), Run recreates it after the last entry it read.
func (s *Subscriber) Run(ctx context.Context) {
	stream := s.cfg.streamOrDefault()

	if err := s.ensureGroup(ctx, stream); err != nil {
		s.logger.Error("nbus: failed to ensure consumer group",
			"stream", stream, "group", s.cfg.Group, "err", err)
	}

	s.logger.Info("nbus: subscriber running",
		"stream", stream,
		"group", s.cfg.Group,
		"consumer", s.cfg.Consumer,
	)

	// Reclaim anything orphaned by a prior crash (process died between
	// XReadGroup and XAck, or the consumer identity changed across a
	// redeploy) before reading fresh entries.
	s.reapStale(ctx, stream)
	lastReap := time.Now()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Periodic sweep for entries stranded by consumers that crashed (or
		// were rescheduled under a new identity) since this loop started.
		if time.Since(lastReap) >= ReapInterval {
			lastReap = time.Now()
			s.reapStale(ctx, stream)
		}

		entries, err := s.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    s.cfg.Group,
			Consumer: s.cfg.Consumer,
			Streams:  []string{stream, ">"},
			Count:    10,
			Block:    time.Second,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			s.logger.Warn("nbus: XReadGroup error", "err", err)
			if strings.HasPrefix(err.Error(), "NOGROUP") {
				if err := s.ensureGroup(ctx, stream); err != nil {
					s.logger.Error("nbus: failed to recreate consumer group",
						"stream", stream, "group", s.cfg.Group, "err", err)
				}
			}
			time.Sleep(time.Second)
			continue
		}

		for _, str := range entries {
			for _, msg := range str.Messages {
				s.lastID = msg.ID
				s.processMessage(ctx, stream, msg)
			}
		}
	}
}

// ensureGroup makes sure the configured consumer group exists on stream,
// creating both the stream and group (via XGROUP CREATE MKSTREAM) only when
// needed. It first checks for the group with XINFO GROUPS so the common
// steady-state case (group already exists, e.g. every process restart) never
// issues a create call at all. If the group turns out to be missing, it
// creates it; a BUSYGROUP error from that create (another replica won the
// race between our existence check and our create) is expected under
// concurrent startup and is swallowed. Any other error — including a
// genuinely missing permission or a broken connection — is returned so the
// caller can log or act on it instead of it being silently discarded.
func (s *Subscriber) ensureGroup(ctx context.Context, stream string) error {
	groups, err := s.rdb.XInfoGroups(ctx, stream).Result()
	if err == nil {
		for _, g := range groups {
			if g.Name == s.cfg.Group {
				return nil
			}
		}
	}
	// err != nil here typically means the stream itself doesn't exist yet
	// ("ERR no such key"); either way (stream missing, or stream present but
	// our group isn't in it) we fall through and attempt to create it.
	if err := s.rdb.XGroupCreateMkStream(ctx, stream, s.cfg.Group, s.lastID).Err(); err != nil {
		if strings.Contains(err.Error(), "BUSYGROUP") {
			return nil
		}
		return err
	}
	return nil
}

// processMessage runs the matching handlers for one entry and settles it. It
// is the single path for fresh and reclaimed entries.
//
// The entry is acknowledged when every handler has succeeded, in the same
// transaction that records them as done. When one fails, the ones that
// succeeded are recorded and the entry stays pending for the next reap.
func (s *Subscriber) processMessage(ctx context.Context, stream string, msg redis.XMessage) {
	if ctx.Err() != nil {
		return // shutting down: the entry stays pending for the next start
	}
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()

	env, raw, err := decodeEntry(msg)
	if err != nil {
		s.deadLetter(settleCtx, stream, msg, env, raw, "malformed_json", err, 1)
		return
	}
	var matched []registration
	for _, r := range s.handlers {
		if raw != "" && matchesPattern(r.pattern, env.Type) {
			matched = append(matched, r)
		}
	}
	if len(matched) == 0 {
		s.settle(settleCtx, stream, msg.ID, "", nil, true)
		return
	}

	handledKey := s.handledKey(stream, env.ID, msg.ID)
	handled, err := s.rdb.SMembersMap(settleCtx, handledKey).Result()
	if err != nil {
		s.logger.Warn("nbus: handled lookup failed, entry stays pending", "id", msg.ID, "err", err)
		return
	}
	var done []any
	var failure error
	retry := false
	for _, r := range matched {
		if _, ok := handled[r.key]; ok {
			continue
		}
		if err := r.handle(ctx, env); err != nil {
			s.logger.Warn("nbus: handler error",
				"channel", env.Type, "pattern", r.pattern, "event_id", env.ID, "err", err)
			failure = errors.Join(failure, err)
			var permanent permanentError
			retry = retry || !errors.As(err, &permanent)
			continue
		}
		done = append(done, r.key)
	}
	// Handlers may have run for longer than settleTimeout.
	settleCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	s.settle(settleCtx, stream, msg.ID, handledKey, done, failure == nil)
	if failure == nil || ctx.Err() != nil {
		return
	}
	if n := s.deliveries(settleCtx, stream, msg.ID); !retry || n >= MaxDeliveries {
		s.deadLetter(settleCtx, stream, msg, env, raw, "handler_failed", failure, n)
	}
}

// handledKey names the record of which handlers finished an event. It is per
// stream and group, because two subscribers may share a group name.
func (s *Subscriber) handledKey(stream, eventID, entryID string) string {
	if eventID == "" {
		eventID = entryID
	}
	return "nbus:handled:" + stream + ":" + s.cfg.Group + ":" + eventID
}

// settle records finished handlers and, when ack is set, acknowledges the entry
// in the same transaction.
func (s *Subscriber) settle(ctx context.Context, stream, entryID, handledKey string, done []any, ack bool) {
	if len(done) == 0 && !ack {
		return
	}
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		if len(done) > 0 {
			p.SAdd(ctx, handledKey, done...)
			p.Expire(ctx, handledKey, HandledTTL)
		}
		if ack {
			p.XAck(ctx, stream, s.cfg.Group, entryID)
		}
		return nil
	})
	if err != nil {
		s.logger.Warn("nbus: settle failed, entry may be delivered again", "id", entryID, "err", err)
	}
}

// deliveries returns how often the entry has been delivered, or 0 when that is
// unknown, which keeps the entry pending.
func (s *Subscriber) deliveries(ctx context.Context, stream, entryID string) int64 {
	pending, err := s.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: stream, Group: s.cfg.Group, Start: entryID, End: entryID, Count: 1,
	}).Result()
	if err != nil {
		s.logger.Warn("nbus: delivery count lookup failed", "id", entryID, "err", err)
		return 0
	}
	if len(pending) == 0 {
		return 0
	}
	return pending[0].RetryCount
}

// deadLetter gives up on an entry: it writes a bus.dead_letter event and
// acknowledges the entry in one transaction, so the entry is never in neither
// place. A failed bus.dead_letter event is only acknowledged, because a dead
// letter about a dead letter would never end.
func (s *Subscriber) deadLetter(ctx context.Context, stream string, msg redis.XMessage, env Envelope, raw, reason string, cause error, deliveries int64) {
	s.logger.Error("nbus: giving up on entry",
		"stream", stream, "id", msg.ID, "channel", env.Type, "event_id", env.ID,
		"reason", reason, "deliveries", deliveries, "err", cause)
	if env.Type == deadLetterChannel || stream == "nbus:"+deadLetterChannel {
		s.settle(ctx, stream, msg.ID, "", nil, true)
		return
	}
	originalType := env.Type
	if originalType == "" {
		originalType = "UNKNOWN"
	}
	dl, err := NewEnvelope(s.cfg.Source, deadLetterChannel, handlerDeadLetter{
		FailureReason:          reason,
		OriginalType:           originalType,
		OriginalSource:         env.Source,
		OriginalPayloadExcerpt: excerpt(raw, deadLetterExcerptRunes),
		RetryCount:             max(deliveries-1, 0),
		OriginalID:             env.ID,
		Stream:                 stream,
		StreamID:               msg.ID,
		Group:                  s.cfg.Group,
		Error:                  excerpt(cause.Error(), deadLetterExcerptRunes),
	})
	var dlRaw []byte
	if err == nil {
		dlRaw, err = json.Marshal(dl)
	}
	if err == nil {
		values := entryValues(dl, string(dlRaw))
		_, err = s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.XAdd(ctx, &redis.XAddArgs{Stream: "nbus:" + deadLetterChannel, MaxLen: deadLetterMaxLen, Approx: true, Values: values})
			p.XAdd(ctx, &redis.XAddArgs{Stream: fanoutStream, MaxLen: fanoutStreamMaxLen, Approx: true, Values: values})
			p.XAck(ctx, stream, s.cfg.Group, msg.ID)
			return nil
		})
	}
	if err != nil {
		s.logger.Warn("nbus: dead-letter write failed, entry stays pending", "id", msg.ID, "err", err)
	}
}

// handlerDeadLetter is the data of a bus.dead_letter event written by a
// Subscriber. Stream and StreamID locate the full event while the stream
// still holds it.
type handlerDeadLetter struct {
	FailureReason          string `json:"failure_reason"`
	OriginalType           string `json:"original_type"`
	OriginalSource         string `json:"original_source"`
	OriginalPayloadExcerpt string `json:"original_payload_excerpt"`
	RetryCount             int64  `json:"retry_count"`
	OriginalID             string `json:"original_id"`
	Stream                 string `json:"stream"`
	StreamID               string `json:"stream_id"`
	Group                  string `json:"consumer_group"`
	Error                  string `json:"error"`
}

// reapStale reclaims PEL entries that have been idle longer than ReapMinIdle
// via XAUTOCLAIM and runs them through processMessage. Idle time is measured
// from each entry's last delivery, so it reaches entries whose handler failed
// and entries whose consumer never came back. An entry past MaxDeliveries is
// dead-lettered without running it again: earlier deliveries ended without
// settling it, so its handler probably kills the process. Errors are logged
// and swallowed, and must never stop the read loop.
func (s *Subscriber) reapStale(ctx context.Context, stream string) {
	messages, _, err := s.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   stream,
		Group:    s.cfg.Group,
		Consumer: s.cfg.Consumer,
		MinIdle:  ReapMinIdle,
		Start:    "0",
		Count:    ReapBatchSize,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		s.logger.Warn("nbus: XAUTOCLAIM reap failed", "stream", stream, "err", err)
		return
	}
	if len(messages) == 0 {
		return
	}
	s.logger.Info("nbus: reclaimed stale PEL entries", "stream", stream, "count", len(messages))
	for _, msg := range messages {
		if ctx.Err() != nil {
			return
		}
		if n := s.deliveries(ctx, stream, msg.ID); n > MaxDeliveries {
			env, raw, _ := decodeEntry(msg)
			s.deadLetter(ctx, stream, msg, env, raw, "handler_failed",
				errors.New("delivered too often without being settled"), n-1)
			continue
		}
		s.processMessage(ctx, stream, msg)
	}
}

// decodeEntry returns the envelope of a stream entry and its raw JSON. The
// canonical field is "_raw"; some legacy producers wrote "payload". An entry
// with neither is not an envelope: raw is empty and there is no error.
func decodeEntry(msg redis.XMessage) (Envelope, string, error) {
	raw, ok := msg.Values["_raw"].(string)
	if !ok {
		raw, _ = msg.Values["payload"].(string)
	}
	var env Envelope
	if raw == "" {
		return env, "", nil
	}
	err := json.Unmarshal([]byte(raw), &env)
	return env, raw, err
}

// matchesPattern matches a channel name against a glob pattern. "*" matches
// exactly one dot-delimited segment; "#" matches any suffix (including zero
// segments). This is the same routing grammar used by the shell and Rust
// SDKs in this repo.
func matchesPattern(pattern, channel string) bool {
	if pattern == channel {
		return true
	}
	pp := strings.Split(pattern, ".")
	cp := strings.Split(channel, ".")
	return matchSegments(pp, cp)
}

func matchSegments(pp, cp []string) bool {
	for len(pp) > 0 {
		switch pp[0] {
		case "#":
			return true
		case "*":
			if len(cp) == 0 {
				return false
			}
			pp, cp = pp[1:], cp[1:]
		default:
			if len(cp) == 0 || pp[0] != cp[0] {
				return false
			}
			pp, cp = pp[1:], cp[1:]
		}
	}
	return len(cp) == 0
}

package bot

// Brick consent: declare what the bot does (S65 activities: apps show a consent badge) when
// recording or transcription starts and stops, and mark the bot kind bot (S63) when the kit
// mints its own token.

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant"
)

// Activities (S65) of the media contracts.
const (
	ActivityRecording    = media.ActivityRecording
	ActivityTranscribing = media.ActivityTranscribing
	ActivityTranslating  = media.ActivityTranslating
	ActivityAssisting    = media.ActivityAssisting
)

// Kinds (S63) of the media contracts.
const (
	KindHuman = media.KindHuman
	KindBot   = media.KindBot
)

// LeaveConsentRefused is the leave reason when the node refuses recording or transcribing
// (the token's kind is not bot) and the bot does not continue without consent.
const LeaveConsentRefused = "consent_refused"

// Consent keeps the bot's activities on the event channel: Start and Stop add and remove one,
// the set is sent again after a reconnect, and cleared when the bot stops.
//
// It fails closed: when the node answers forbidden to recording or transcribing (a token whose
// kind is not bot), the bot leaves, and Granted stays false so bricks never capture without
// the badge. Set AllowForbidden before Start to continue anyway (the apps then show nothing).
type Consent struct {
	// AllowForbidden keeps the bot running when recording or transcribing is refused.
	AllowForbidden bool

	bot *Bot

	mu           sync.Mutex
	activities   []string
	sendMu       sync.Mutex // one set_activities at a time, paced
	lastAccepted time.Time
	settled      chan struct{} // closed once the first declaration was answered
	settleOnce   sync.Once
	refused      bool
	lapsed       bool // the restricted set is not declared on the current event channel
	// setActivities sends a set (default: the participant's SetActivities; tests replace it).
	setActivities func(ctx context.Context, activities []string) error
}

// restricted reports whether a set needs a bot token (S65).
func restricted(activities []string) bool {
	return slices.Contains(activities, ActivityRecording) || slices.Contains(activities, ActivityTranscribing)
}

// NewConsent attaches consent to a bot (before Start), with initial activities sent once joined.
func NewConsent(bot *Bot, initial ...string) *Consent {
	consent := &Consent{bot: bot, activities: slices.Clone(initial), settled: make(chan struct{})}
	var declare func(ctx context.Context)
	declare = func(ctx context.Context) {
		defer consent.settle()
		activities := consent.Activities()
		if len(activities) == 0 {
			consent.setLapsed(false)
			return
		}
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := consent.sendLatest(attempt)
		cancel()
		strict := restricted(activities) && !consent.AllowForbidden
		switch {
		case err == nil:
			consent.setLapsed(false)
		case participant.IsForbidden(err) && strict:
			// Not a bot token, or a relay (bots connect to the origin only): no badge possible.
			consent.mu.Lock()
			consent.refused = true
			consent.mu.Unlock()
			bot.log.Error("bot: recording/transcribing refused: leaving", "activities", activities, "error", err)
			bot.Leave(LeaveConsentRefused)
		case participant.CommandCode(err) == "invalid_command":
			// A node before S65 does not know set_activities: no badge exists there.
			consent.setLapsed(false)
			bot.log.Warn("bot: the node does not take activities", "error", err)
		case strict:
			// Not declared (rate limits exhausted, timeout, connection lost): capture pauses
			// (Granted is false) until the set stands again.
			consent.setLapsed(true)
			bot.log.Warn("bot: activities not declared, capture paused; retrying", "error", err)
			select {
			case <-bot.leave:
			case <-ctx.Done():
			case <-time.After(setActivitiesInterval):
				go declare(ctx)
			}
		default:
			bot.log.Warn("bot: activities not set", "error", err)
		}
	}
	bot.OnReady(func(ctx context.Context) { go declare(context.WithoutCancel(ctx)) })
	bot.Handle(participant.Handlers{OnConnected: func(media.Participant) {
		// Activities are node state (S65): every new event channel starts without them, so the
		// set is declared again after each welcome (the first one arrives before Participant is
		// set and is covered by OnReady).
		if bot.Participant() != nil {
			if restricted(consent.Activities()) && !consent.AllowForbidden {
				consent.setLapsed(true) // no badge on the new channel until the node acknowledges
			}
			go declare(context.Background())
		}
	}})
	bot.OnStop(func(ctx context.Context) {
		consent.mu.Lock()
		empty := len(consent.activities) == 0
		consent.activities = nil
		consent.mu.Unlock()
		if !empty {
			_ = consent.sendLatest(ctx)
		}
	})
	return consent
}

func (consent *Consent) settle() { consent.settleOnce.Do(func() { close(consent.settled) }) }

// Settled is closed once the first declaration after the join was answered.
func (consent *Consent) Settled() <-chan struct{} { return consent.settled }

// Granted reports whether the declared activities stand: the first declaration was answered
// and not refused (recorders drop media until then).
func (consent *Consent) Granted() bool {
	select {
	case <-consent.settled:
	default:
		return false
	}
	consent.mu.Lock()
	defer consent.mu.Unlock()
	return !consent.refused && !consent.lapsed
}

func (consent *Consent) setLapsed(lapsed bool) {
	consent.mu.Lock()
	consent.lapsed = lapsed
	consent.mu.Unlock()
}

// Activities returns the declared set.
func (consent *Consent) Activities() []string {
	consent.mu.Lock()
	defer consent.mu.Unlock()
	return slices.Clone(consent.activities)
}

// Set replaces the activities (at most 4 of recording, transcribing, translating, assisting).
// A bot whose token is not kind bot gets participant.IsForbidden for recording/transcribing;
// the set is then unchanged and the caller must not start that activity.
func (consent *Consent) Set(ctx context.Context, activities ...string) error {
	return consent.update(ctx, func([]string) []string { return slices.Clone(activities) })
}

// Start adds an activity: call it before recording or transcription begins, and do not begin
// when it fails.
func (consent *Consent) Start(ctx context.Context, activity string) error {
	return consent.update(ctx, func(current []string) []string {
		if slices.Contains(current, activity) {
			return current
		}
		return append(current, activity)
	})
}

// Stop removes an activity.
func (consent *Consent) Stop(ctx context.Context, activity string) error {
	return consent.update(ctx, func(current []string) []string {
		return slices.DeleteFunc(current, func(value string) bool { return value == activity })
	})
}

// update computes the next set under the lock, sends it, and restores the previous set when
// the node refuses it (spec S65: the set is unchanged on an error).
func (consent *Consent) update(ctx context.Context, next func(current []string) []string) error {
	consent.mu.Lock()
	previous := slices.Clone(consent.activities)
	activities := next(slices.Clone(previous))
	if err := media.ValidateActivities(activities); err != nil {
		consent.mu.Unlock()
		return err
	}
	consent.activities = activities
	consent.mu.Unlock()
	err := consent.sendLatest(ctx)
	if participant.IsForbidden(err) {
		consent.mu.Lock()
		if slices.Equal(consent.activities, activities) {
			consent.activities = previous
		}
		consent.mu.Unlock()
	}
	return err
}

// setActivitiesInterval is the node's minimum delay between accepted set_activities (S65).
var setActivitiesInterval = time.Duration(media.SetActivitiesMinIntervalMS) * time.Millisecond

// maxRateLimitedRetries bounds the resends of a set refused rate_limited.
const maxRateLimitedRetries = 5

// sendLatest sends the current set, at most one change per setActivitiesInterval (S65). A set
// refused rate_limited is unchanged on the node, so the latest set is sent again after the
// interval: a badge never lags behind a recording.
func (consent *Consent) sendLatest(ctx context.Context) error {
	set := consent.setActivities
	if set == nil {
		p := consent.bot.Participant()
		if p == nil {
			return nil // declared once joined
		}
		set = p.SetActivities
	}
	consent.sendMu.Lock()
	defer consent.sendMu.Unlock()
	for attempt := 0; ; attempt++ {
		if wait := time.Until(consent.lastAccepted.Add(setActivitiesInterval)); wait > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
		}
		err := set(ctx, consent.Activities())
		if err == nil {
			consent.lastAccepted = time.Now()
			return nil
		}
		if !participant.IsRateLimited(err) || attempt >= maxRateLimitedRetries {
			return err
		}
		// Refused within the node's interval (for example right after a reconnection): count the
		// interval from now and send the latest set again.
		consent.lastAccepted = time.Now()
	}
}

// ---- bot tokens ----

// MintBotToken mints a beam-media-token/v1 with the claim kind "bot" (S63, written after meta
// by the contract): the holder is announced as a bot (even when it only subscribes), connects to
// the origin sfu only and may declare recording and transcribing.
func MintBotToken(signer *media.Signer, options media.MintOptions) (string, error) {
	kind := media.KindBot
	options.Kind = &kind
	token, _, err := signer.Mint(options)
	return token, err
}

// TokenKind returns the kind of a token without verifying it: bot, human (also when the claim
// is absent) or "" when the token cannot be read.
func TokenKind(token string) string {
	claims, _, _, err := media.ParseTokenUnverified(token)
	if err != nil {
		return ""
	}
	return media.ParticipantKindOf(claims)
}

package participant

import (
	"context"
	"errors"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// Bots (spec S63–S65): participants carry their kind (media.Participant.Kind, "" for a human,
// media.KindBot for a bot) and activities (media.Participant.Activities); SetActivities declares
// this participant's own activities for consent badges.

// SetActivities replaces this participant's activities (S65: at most 4 of recording,
// transcribing, translating, assisting; an empty list clears them); peers see
// participant_updated and Core sends the webhook participant.updated. It goes to the origin sfu
// only: a relay answers forbidden. A participant whose kind is not bot gets forbidden for
// recording and transcribing, and a change within media.SetActivitiesMinIntervalMS of the last
// accepted one gets rate_limited; the set is then unchanged (IsForbidden, IsRateLimited).
// Activities are node state: send the set again on every new event channel (OnConnected).
func (participant *Participant) SetActivities(ctx context.Context, activities []string) error {
	if err := media.ValidateActivities(activities); err != nil {
		return err
	}
	if activities == nil {
		activities = []string{}
	}
	_, err := participant.command(ctx, media.SetActivitiesCommand{CommandHeader: media.CommandHeader{Type: "set_activities"},
		Activities: activities})
	return err
}

// IsBot reports whether a participant joined with a bot token (S63).
func IsBot(member media.Participant) bool { return member.Kind == media.KindBot }

// IsForbidden reports whether err is a command refused with code forbidden.
func IsForbidden(err error) bool { return commandCode(err) == "forbidden" }

// IsRateLimited reports whether err is a command refused with code rate_limited.
func IsRateLimited(err error) bool { return commandCode(err) == "rate_limited" }

// CommandCode is the code of a command refused by the node ("" for other errors).
func CommandCode(err error) string { return commandCode(err) }

func commandCode(err error) string {
	var command *CommandError
	if errors.As(err, &command) {
		return command.Code
	}
	return ""
}

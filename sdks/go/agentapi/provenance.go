package agentapi

// MessageProvenance is the provenance of a delivered message (a live message, a kept one, a
// whisper): the Provenance method of each message type.
type MessageProvenance struct {
	// Verified is true when the agent opened the content from an authenticated MLS delivery or
	// log record; false when a keeper served it and the agent could not authenticate it (the
	// bytes are the keeper's word); nil when the agent did not say (an agent before the Room
	// platform's keeper, whose messages come from authenticated deliveries only).
	Verified *bool
	// KeeperMemberID is the keeper that served the content, when one did.
	KeeperMemberID string
	// EnvelopeVersion is 2 for a message envelope v2 (its content type and payload are the
	// envelope's inner ones), else 1.
	EnvelopeVersion int64
	// MentionsSource is sender (the envelope v2 list) or text (read from the text), or "".
	MentionsSource string
}

// Unverified reports that the content is the word of a keeper the agent could not authenticate
// (content_verified false). An absent field is not unverified: an older agent leaves it out.
func (p MessageProvenance) Unverified() bool {
	return p.Verified != nil && !*p.Verified
}

func newProvenance(verified *bool, source *MessageSource, envelopeVersion *int64, mentionsSource *string) MessageProvenance {
	out := MessageProvenance{EnvelopeVersion: 1}
	if verified != nil {
		value := *verified
		out.Verified = &value
	}
	if source != nil && source.Kind == "keeper" {
		out.KeeperMemberID = source.MemberID
	}
	if envelopeVersion != nil {
		out.EnvelopeVersion = *envelopeVersion
	}
	if mentionsSource != nil {
		out.MentionsSource = *mentionsSource
	}
	return out
}

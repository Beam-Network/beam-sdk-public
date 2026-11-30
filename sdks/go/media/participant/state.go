package participant

import (
	"sync"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

// stateStore is the session as the event channel describes it: participants, tracks and the
// track each receive slot carries.
type stateStore struct {
	mu         sync.RWMutex
	me         media.Participant
	nodeID     string
	members    map[string]media.Participant
	published  map[string]media.Track
	slots      map[string]string // mid -> track id
	isWelcomed bool
}

func (store *stateStore) reset() {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.members, store.published, store.slots = map[string]media.Participant{}, map[string]media.Track{}, map[string]string{}
	store.isWelcomed = false
}

func (store *stateStore) welcome(event media.WelcomeEvent) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.me = media.Participant{ParticipantID: event.ParticipantID, Identity: event.Identity, Role: event.Role}
	store.nodeID = event.NodeID
	for _, member := range event.Participants {
		store.members[member.ParticipantID] = member
		if member.ParticipantID == event.ParticipantID {
			store.me = member
		}
	}
	for _, track := range event.Tracks {
		store.published[track.TrackID] = track
	}
}

func (store *stateStore) snapshot(event media.SnapshotEvent) {
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, member := range event.Participants {
		store.members[member.ParticipantID] = member
	}
	for _, track := range event.Tracks {
		store.published[track.TrackID] = track
	}
}

func (store *stateStore) markWelcomed() {
	store.mu.Lock()
	store.isWelcomed = true
	store.mu.Unlock()
}

func (store *stateStore) welcomed() bool {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.isWelcomed
}

func (store *stateStore) self() media.Participant {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.me
}

func (store *stateStore) putParticipant(member media.Participant) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.members[member.ParticipantID] = member
	if member.ParticipantID == store.me.ParticipantID {
		store.me = member
	}
}

// removeParticipant drops a participant and its tracks; it returns both.
func (store *stateStore) removeParticipant(participantID string) (media.Participant, []media.Track) {
	store.mu.Lock()
	defer store.mu.Unlock()
	member := store.members[participantID]
	if member.ParticipantID == "" {
		member.ParticipantID = participantID
	}
	delete(store.members, participantID)
	var tracks []media.Track
	for id, track := range store.published {
		if track.ParticipantID == participantID {
			tracks = append(tracks, track)
			delete(store.published, id)
		}
	}
	return member, tracks
}

func (store *stateStore) participant(participantID string) (media.Participant, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	member, ok := store.members[participantID]
	if !ok && participantID == store.me.ParticipantID {
		return store.me, true
	}
	return member, ok
}

func (store *stateStore) byIdentity(identity string) (media.Participant, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, member := range store.members {
		if member.Identity == identity {
			return member, true
		}
	}
	return media.Participant{}, false
}

func (store *stateStore) participants() []media.Participant {
	store.mu.RLock()
	defer store.mu.RUnlock()
	out := make([]media.Participant, 0, len(store.members))
	for _, member := range store.members {
		out = append(out, member)
	}
	return out
}

func (store *stateStore) putTrack(track media.Track) {
	store.mu.Lock()
	store.published[track.TrackID] = track
	store.mu.Unlock()
}

func (store *stateStore) removeTrack(trackID string) (media.Track, bool) {
	store.mu.Lock()
	defer store.mu.Unlock()
	track, ok := store.published[trackID]
	delete(store.published, trackID)
	return track, ok
}

func (store *stateStore) muteTrack(trackID string, muted bool) media.Track {
	store.mu.Lock()
	defer store.mu.Unlock()
	track := store.published[trackID]
	if track.TrackID != "" {
		track.Muted = muted
		store.published[trackID] = track
	}
	return track
}

// setTrackState applies track_state (S54) and returns the updated track (zero when unknown).
func (store *stateStore) setTrackState(event media.TrackStateEvent) media.Track {
	store.mu.Lock()
	defer store.mu.Unlock()
	track := store.published[event.TrackID]
	if track.TrackID != "" {
		track.State, track.GraceUntilMS = "", nil
		if event.State == media.TrackDetached && event.GraceUntilMS != nil {
			until := *event.GraceUntilMS
			track.State, track.GraceUntilMS = media.TrackDetached, &until
		}
		store.published[event.TrackID] = track
	}
	return track
}

func (store *stateStore) track(trackID string) (media.Track, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	track, ok := store.published[trackID]
	return track, ok
}

func (store *stateStore) tracks() []media.Track {
	store.mu.RLock()
	defer store.mu.RUnlock()
	out := make([]media.Track, 0, len(store.published))
	for _, track := range store.published {
		out = append(out, track)
	}
	return out
}

func (store *stateStore) assignSlot(mid, trackID string) {
	store.mu.Lock()
	store.slots[mid] = trackID
	store.mu.Unlock()
}

func (store *stateStore) releaseSlot(mid string) {
	store.mu.Lock()
	delete(store.slots, mid)
	store.mu.Unlock()
}

// slot resolves the participant and track a receive slot carries now.
func (store *stateStore) slot(mid string) (TrackInfo, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	trackID, ok := store.slots[mid]
	if !ok {
		return TrackInfo{}, false
	}
	track, ok := store.published[trackID]
	if !ok {
		return TrackInfo{}, false
	}
	return TrackInfo{Participant: store.members[track.ParticipantID], Track: track, MID: mid}, true
}

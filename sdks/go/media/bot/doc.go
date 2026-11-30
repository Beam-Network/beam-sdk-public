// Package bot is the Beam media bot kit: bricks that any server-side bot (music player,
// recorder, note-taker, AI voice agent, live captions) is assembled from, on top of
// .../media/participant (spec D14: a bot is a participant like a browser, with the same token,
// SFU, SFrame keys and event channel). The Python kit (beam_network_sdk.media.bot) has the same
// bricks, names, profiles and commands; their shared protocol (command and poll messages,
// delivery events, settings) is described in docs/media-bots.md at the repository root.
//
// The bricks, one file each:
//
//   - runtime: Settings from the environment or a Beam action request (secrets apart), token
//     sources (static, token URL, the project signing key), the customer key provider, the Bot
//     lifecycle (Start, Ready, leave when alone after N s, max duration, graceful stop on
//     SIGTERM with stop hooks), a health endpoint and structured logs (NewLogger).
//   - audio_in: AudioIn, per-speaker PCM (Chunk) with participant info, Listen (all or
//     identities), receive slot sizing (D-B4: listening to everyone asks 32 audio slots, any kind),
//     resampling (Resampler) and a local mix of every speaker.
//   - segmentation: Segmenter, voice activity (EnergyVAD) to utterances {participant, start_ms,
//     end_ms, pcm}, partial-speech events and a speaker Timeline.
//   - audio_out: AudioOut publications with the profiles voice and music (S64: stereo, Opus
//     application audio at 96–128 kbit/s, no DTX, source music), a Mixer with per-source
//     volume and Ducking, Players with a queue, and cancel on barge-in.
//   - sources: Media sources (file, HTTP URL, HLS, RTMP) decoded to PCM by an ffmpeg
//     subprocess (no cgo binding), with seek; pause is the player's.
//   - ai: OpenAI-compatible clients over net/http: streaming speech to text (STT), chat with
//     tools (Chat) and text to speech (TTS); base URLs are configuration.
//   - turns: Turns, who to answer (always, wake names, addressed only), one answer at a time,
//     barge-in and a maximum answer length.
//   - text_out: Transcript store, live Captions, a Summarize helper and Delivery of signed
//     webhooks to the customer with retries.
//   - control: Control, the command endpoint signed like Media API webhooks (Standard
//     Webhooks) or polling (D-B5), the Router of commands play, pause, resume, skip, volume,
//     say, leave and custom ones, and moderation helpers (mute_participant, kick; admin token).
//   - capture: rolling buffers of the last N seconds per track and mixed, Ogg Opus, WAV and
//     IVF writers, a session Recorder with its manifest, and Upload with HTTP PUT.
//   - consent: activities (S65: recording, transcribing, translating, assisting) set on start
//     and cleared on stop; resent on every new event channel, paced to one change per second and
//     resent after rate_limited), and MintBotToken (claim kind bot, S63) when the kit signs its
//     token (BEAM_BOT_KIND: bot by default, human for nodes that predate S63).
//
// Raw audio needs codecs: the bot module is pure Go and takes participant.Codecs, for example
// the optional cgo packages .../participant/codec/opus (libopus) and .../participant/codec/vp8
// (libvpx). The recorder (encoded frames only) builds without cgo.
//
// Participant kind, activities, set_activities, the music source and the Opus parameters are
// the media contracts' (spec S63–S65). A bot token (kind bot) connects to the origin sfu only;
// set_activities goes to the origin only (relays answer forbidden).
package bot

// Command server-music-bot-go is a minimal music bot on the bot kit (sdks/go/media/bot): it
// publishes one music track (S64: stereo, Opus application audio at 96–128 kbit/s, no DTX,
// source music), plays files or URLs (HTTP, HLS, RTMP) decoded by ffmpeg, lowers the music
// while people speak, and takes the commands play, pause, resume, skip, volume, status, say
// (when a TTS endpoint is set) and leave from your backend through the control brick (signed
// HTTPS endpoint, or polling).
//
// It needs cgo with libopus (raw audio is encoded by .../participant/codec/opus) and ffmpeg.
//
// Settings, besides the kit's (BEAM_MEDIA_DIRECTORY_URL, the token settings, BEAM_BOT_CONTROL_ADDR
// or BEAM_BOT_CONTROL_POLL_URL with the secret BEAM_BOT_CONTROL_SECRET, BEAM_BOT_ALONE_SECONDS,
// BEAM_BOT_TTS_URL, BEAM_BOT_FFMPEG, …):
//
//	BEAM_MUSIC_URL       a file or URL to play once joined (optional)
//	BEAM_MUSIC_DIR       folder that play {"file"} may read (default: no files)
//	BEAM_MUSIC_BITRATE   Opus bitrate, 96000 to 128000 (default 128000)
//	BEAM_MUSIC_VOLUME    initial volume, 0 to 2 (default 0.8)
//
// play {"url"} refuses private addresses unless BEAM_BOT_SOURCE_ALLOW_PRIVATE=true; restrict
// hosts with BEAM_BOT_SOURCE_ALLOW_HOSTS / BEAM_BOT_SOURCE_DENY_HOSTS.
package main

import (
	"context"
	"log/slog"
	"os"
	"sync/atomic"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/bot"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/participant/codec/opus"
)

var musicSettings = map[string]string{
	"BEAM_MUSIC_URL": "musicUrl", "BEAM_MUSIC_DIR": "musicDir", "BEAM_MUSIC_BITRATE": "musicBitrate", "BEAM_MUSIC_VOLUME": "musicVolume",
}

func main() {
	settings := bot.LoadSettings(nil, musicSettings)
	if settings.Get("BEAM_BOT_IDENTITY", "") == "" {
		settings.Set("BEAM_BOT_IDENTITY", "music")
	}
	config, err := bot.ConfigFromSettings(settings)
	if err != nil {
		slog.Error("music bot", "error", err)
		os.Exit(1)
	}
	config.Listen = bot.Listen{} // publish only: ducking follows the node's active speakers
	config.Codecs = bot.Codecs{NewAudioEncoder: opus.NewEncoder, NewAudioEncoderWithOptions: opus.NewEncoderWithOptions}
	log := config.Logger
	_, _, tts := bot.AIFromSettings(settings)
	var mixer atomic.Pointer[bot.Mixer]

	err = bot.Run(config, func(b *bot.Bot) error {
		b.OnHumansSpeaking(func(speaking bool) {
			if m := mixer.Load(); m != nil {
				m.SetSpeaking(speaking)
			}
		})
		return nil
	}, func(ctx context.Context, b *bot.Bot) error {
		out, err := b.PublishAudio(ctx, bot.MusicProfile(int(settings.Float("BEAM_MUSIC_BITRATE", 128000))))
		if err != nil {
			return err
		}
		mixer.Store(out.Mixer)
		player := out.Player("music", bot.InputOptions{Duck: true, Volume: settings.Float("BEAM_MUSIC_VOLUME", 0.8)})
		player.OnEnd(func(item bot.Item, err error) {
			log.Info("track ended", "id", item.ID, "title", item.Title, "error", err)
		})
		router := bot.NewRouter()
		bot.RegisterPlayer(router, player, bot.PlayerCommandOptions{FFmpeg: settings.Get("BEAM_BOT_FFMPEG", ""),
			FileRoot: settings.Get("BEAM_MUSIC_DIR", ""), Hosts: bot.HostPolicyFromSettings(settings)})
		bot.RegisterLeave(router, b)
		if tts != nil {
			bot.RegisterSay(router, out, tts)
		}
		control, err := bot.NewControl(bot.ControlFromSettings(settings), router)
		if err != nil {
			return err
		}
		if err := control.Start(b); err != nil {
			return err
		}
		if input := settings.Get("BEAM_MUSIC_URL", ""); input != "" {
			player.Enqueue(bot.MediaItem("initial", bot.MediaSource{Input: input, FFmpeg: settings.Get("BEAM_BOT_FFMPEG", "")}))
		}
		log.Info("music bot ready", "session", b.Participant().Join().SessionID, "commands", router.Names())
		return nil
	})
	if err != nil {
		log.Error("music bot stopped", "error", err)
		os.Exit(1)
	}
}

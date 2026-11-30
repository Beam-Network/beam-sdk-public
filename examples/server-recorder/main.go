// Command server-recorder joins a call or stage as a server-side participant and records every
// track (or the tracks of listed identities) as it arrives: Opus to Ogg, VP8 to IVF, SFrame-
// decrypted in e2ee sessions, with a manifest of participants, tracks and dominant speakers.
// It is built on the bot kit only (sdks/go/media/bot: runtime, consent and capture bricks):
// it declares the activity "recording" while it runs (S65) and stores nothing before the node
// accepts it; a token whose kind is not bot is refused and the recorder leaves.
// It runs on your servers, or as a Beam action (action/): with /workspace/request.json present it
// takes its settings from the request and writes the recording to its outputs.
//
// Settings (environment, or the action config in camelCase), besides the kit's
// (BEAM_MEDIA_DIRECTORY_URL, BEAM_MEDIA_TOKEN or BEAM_BOT_TOKEN_URL or the signing key,
// BEAM_MEDIA_KEY_URL, BEAM_BOT_LISTEN, BEAM_BOT_MAX_SECONDS, BEAM_BOT_ALONE_SECONDS, …):
//
//	BEAM_RECORDER_OUT          output directory (default ./recording)
//	BEAM_RECORDER_UPLOAD_URL   upload each file with HTTP PUT under this base URL (secret BEAM_RECORDER_UPLOAD_AUTH: Authorization);
//	                           with BEAM_BOT_DELIVERY_URL (secret BEAM_BOT_DELIVERY_SECRET) each uploaded track is
//	                           announced as a bot.recording delivery
package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
	"github.com/Beam-Network/beam-sdk-public/sdks/go/media/bot"
)

var recorderSettings = map[string]string{"BEAM_RECORDER_OUT": "out", "BEAM_RECORDER_UPLOAD_URL": "uploadUrl"}

func run(ctx context.Context, settings bot.Settings, log *slog.Logger) (string, []string, error) {
	if settings.Get("BEAM_BOT_IDENTITY", "") == "" {
		settings.Set("BEAM_BOT_IDENTITY", "recorder")
	}
	config, err := bot.ConfigFromSettings(settings)
	if err != nil {
		return "", nil, err
	}
	config.Logger = log
	config.Listen = bot.ParseListen(settings.Get("BEAM_BOT_LISTEN", "all")).WithKinds("audio", "video")
	directory := settings.Get("BEAM_RECORDER_OUT", "recording")
	b := bot.New(config)
	// Nothing is stored before the recording badge stands; a token whose kind is not bot is
	// refused recording and the recorder leaves.
	consent := bot.NewConsent(b, bot.ActivityRecording)
	recorder, err := bot.NewRecorder(b, bot.RecorderConfig{Directory: directory, Consent: consent})
	if err != nil {
		return "", nil, err
	}
	if err := b.Start(ctx); err != nil {
		return "", nil, err
	}
	sessionID := b.Participant().Join().SessionID
	log.Info("recording", "session", sessionID, "directory", directory)
	waitErr := b.Wait(ctx)
	if waitErr != nil {
		log.Info("the session ended for the recorder", "cause", waitErr)
	}
	names, err := recorder.Finish(sessionID)
	if err != nil {
		return sessionID, names, err
	}
	if url := settings.Get("BEAM_RECORDER_UPLOAD_URL", ""); url != "" {
		uploader := bot.Uploader{BaseURL: url, Authorization: settings.Secret("BEAM_RECORDER_UPLOAD_AUTH")}
		uploaded, err := uploader.UploadFiles(context.Background(), directory, names)
		if err != nil {
			return sessionID, names, err
		}
		// One bot.recording delivery per uploaded track (BEAM_BOT_DELIVERY_URL, signed).
		if delivery := bot.DeliveryFromSettings(settings); delivery != nil {
			delivery.SessionID = sessionID
			for _, recording := range recorder.Recordings(uploaded) {
				if err := delivery.Send(context.Background(), bot.EventRecording, recording); err != nil {
					log.Warn("recording delivery failed", "location", recording.Location, "error", err)
				}
			}
		}
	}
	return sessionID, names, nil
}

// ---- Beam action (task lifetime) ----

func writeResult(value any) {
	data, _ := json.Marshal(value)
	path := filepath.Join(bot.ActionWorkspace, "result.json")
	_ = os.WriteFile(path+".tmp", data, 0o644)
	_ = os.Rename(path+".tmp", path)
}

// archive writes the recording files as one tar.gz output port.
func archive(target, directory string, names []string) error {
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	file, err := os.Create(target)
	if err != nil {
		return err
	}
	defer file.Close()
	compressed := gzip.NewWriter(file)
	writer := tar.NewWriter(compressed)
	for _, name := range names {
		source, err := os.Open(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		info, _ := source.Stat()
		if err := writer.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: info.Size(), ModTime: info.ModTime()}); err != nil {
			source.Close()
			return err
		}
		_, err = io.Copy(writer, source)
		source.Close()
		if err != nil {
			return err
		}
	}
	return errors.Join(writer.Close(), compressed.Close())
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := bot.SignalContext()
	defer stop()
	request, isAction, err := bot.ReadActionRequest(bot.ActionWorkspace)
	if !isAction {
		if _, _, err := run(ctx, bot.LoadSettings(nil, recorderSettings, "BEAM_RECORDER_UPLOAD_AUTH"), log); err != nil {
			log.Error("recorder failed", "error", err)
			os.Exit(1)
		}
		return
	}
	if err != nil {
		writeResult(map[string]any{"ok": false, "error": map[string]any{"retryable": false, "code": "request_invalid", "message": err.Error()}})
		os.Exit(1)
	}
	settings := bot.LoadSettings(request, recorderSettings, "BEAM_RECORDER_UPLOAD_AUTH")
	settings.Set("BEAM_RECORDER_OUT", filepath.Join(bot.ActionWorkspace, "scratch", "recording"))
	sessionID, names, err := run(ctx, settings, log)
	if err == nil {
		err = archive(filepath.Join(bot.ActionWorkspace, "outputs", "recording"), settings.Get("BEAM_RECORDER_OUT", ""), names)
	}
	if err != nil {
		code := media.ErrorCode(err)
		retryable := code == "topology_pending" || code == "no_capacity" || code == "network_error"
		if code == "" {
			code = "internal_error"
		}
		writeResult(map[string]any{"ok": false, "error": map[string]any{"retryable": retryable, "code": code, "message": err.Error()}})
		if retryable {
			os.Exit(75)
		}
		os.Exit(1)
	}
	writeResult(map[string]any{"ok": true, "result": map[string]any{"session_id": sessionID, "files": len(names)}})
}

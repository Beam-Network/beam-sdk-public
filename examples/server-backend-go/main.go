// Command server-backend-go is a customer backend for Beam media in Go: it mints
// media tokens for its users, serves the customer key URL of e2ee sessions and verifies Media
// API webhooks.
//
//	BEAM_MEDIA_PROJECT_ID=mprj_… BEAM_MEDIA_KEY_ID=k-1 BEAM_MEDIA_SIGNING_KEY=<seed> \
//	BEAM_MEDIA_MASTER_SECRET=<64 hex> BEAM_WEBHOOK_SECRET=whsec_… go run .
//
// Optional: BEAM_API_KEY (and BEAM_API_URL) with CREATE_SESSION=interactive|stage|broadcast to create
// a session at start (CREATE_SESSION_LADDER=source: a broadcast without a GPU, the publisher's
// H.264 copied as one rendition), BEAM_MEDIA_TOKEN_AUDIENCE, HOST (default 127.0.0.1), PORT (default 8787).
// Without BEAM_MEDIA_SIGNING_KEY an ephemeral key pair is generated for this run only: register the
// printed public key with POST /v1/media/projects/{id}/keys (the private key is never printed).
//
// DEMO ONLY: authenticateUser below trusts an X-Demo-User header. Replace it with your own
// authentication (session cookie, OAuth, …) before exposing the backend.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/media"
)

func main() {
	projectID := os.Getenv("BEAM_MEDIA_PROJECT_ID")
	if projectID == "" {
		log.Fatal("BEAM_MEDIA_PROJECT_ID is required")
	}
	key, err := media.ParseSigningKey(os.Getenv("BEAM_MEDIA_SIGNING_KEY"))
	if err != nil {
		var public string
		if key, public, err = media.GenerateSigningKey(); err != nil {
			log.Fatal(err)
		}
		log.Printf("generated an ephemeral signing key for this run: register public key %s", public)
	}
	keyID := os.Getenv("BEAM_MEDIA_KEY_ID")
	if keyID == "" {
		keyID = "k-1"
	}
	signer, err := media.NewSigner(media.SignerOptions{ProjectID: projectID, KeyID: keyID, PrivateKey: key,
		Audience: os.Getenv("BEAM_MEDIA_TOKEN_AUDIENCE")})
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()

	// Tokens for your users: the identity comes from your authentication and the role from your
	// own policy, never from the request body.
	mux.HandleFunc("POST /media/token", func(writer http.ResponseWriter, request *http.Request) {
		user, ok := authenticateUser(request)
		if !ok {
			http.Error(writer, "unauthenticated", http.StatusUnauthorized)
			return
		}
		var body struct {
			Session string `json:"session"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			http.Error(writer, "invalid JSON", http.StatusBadRequest)
			return
		}
		role, allowed := roleFor(user, body.Session)
		if !allowed {
			http.Error(writer, "forbidden", http.StatusForbidden)
			return
		}
		token, claims, err := signer.Mint(media.MintOptions{Session: body.Session, Identity: user.ID, Role: role, Name: user.Name})
		if err != nil {
			http.Error(writer, err.Error(), http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]string{"token": token,
			"expires_at": time.Unix(claims.Expires, 0).UTC().Format(time.RFC3339)})
	})

	// e2ee sessions with key_provider "customer". The in-memory counter and epochs suit one
	// process; implement media.CounterStore on your database for several instances.
	epochs := media.NewMemoryEpochs(1)
	if secret := os.Getenv("BEAM_MEDIA_MASTER_SECRET"); secret != "" {
		master, err := hex.DecodeString(secret)
		if err != nil || len(master) != 32 {
			log.Fatal("BEAM_MEDIA_MASTER_SECRET is 64 hex characters")
		}
		// UnsafeInMemory: one process, counters lost on restart. Use a database-backed
		// CounterStore in production, and move every session to a new epoch after a restart.
		issuer, err := media.NewKeyIssuer(media.KeyIssuerOptions{MasterSecret: media.StaticMasterSecret(master), Epoch: epochs.Current,
			UnsafeInMemory: true})
		if err != nil {
			log.Fatal(err)
		}
		mux.Handle("POST /media/keys", media.KeyHandler(media.KeyHandlerOptions{Issuer: issuer, ProjectID: projectID,
			Audience: signer.Audience(), Keys: []media.TokenKey{{KeyID: signer.KeyID(), PublicKey: signer.PublicKey()}}}))
	}

	if secrets := os.Getenv("BEAM_WEBHOOK_SECRET"); secrets != "" {
		mux.Handle("POST /webhooks/beam", media.WebhookHandler(strings.Split(secrets, ","), func(_ *http.Request, event media.VerifiedWebhook) error {
			log.Printf("webhook %s %s", event.Type, event.Data)
			// Membership changed: a new key epoch, so the leaver loses the next keys.
			if left, ok := event.Data.(*media.ParticipantLeftData); ok {
				epochs.Bump(left.SessionID)
			}
			return nil
		}))
	}

	if apiKey, profile := os.Getenv("BEAM_API_KEY"), os.Getenv("CREATE_SESSION"); apiKey != "" && profile != "" {
		client, err := media.NewClient(media.ClientOptions{APIKey: apiKey, BaseURL: os.Getenv("BEAM_API_URL")})
		if err != nil {
			log.Fatal(err)
		}
		request := media.CreateSessionRequest{ProjectID: projectID, DeliveryProfile: profile}
		if os.Getenv("CREATE_SESSION_LADDER") == media.SourceLadderKeyword {
			request.Ladder = media.SourceLadderRequest()
		}
		session, err := client.CreateSession(context.Background(), request)
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("created session %s (%s, %s)", session.ID, session.DeliveryProfile, session.Protection.Mode)
	}

	host, port := os.Getenv("HOST"), os.Getenv("PORT")
	if host == "" {
		host = "127.0.0.1"
	}
	if port == "" {
		port = "8787"
	}
	log.Printf("backend on %s:%s", host, port)
	log.Fatal(http.ListenAndServe(host+":"+port, mux))
}

// demoUser is the caller as your authentication knows it.
type demoUser struct {
	ID   string
	Name *string
}

// authenticateUser is a DEMO STUB: it trusts the X-Demo-User header. Replace it with your own
// authentication before exposing this backend.
func authenticateUser(request *http.Request) (demoUser, bool) {
	id := strings.TrimSpace(request.Header.Get("X-Demo-User"))
	return demoUser{ID: id}, id != ""
}

// roleFor is your policy: whether the user may join the session and with which role
// (subscribe, publish or admin). The demo lets every authenticated user publish.
func roleFor(_ demoUser, session string) (string, bool) {
	return media.RolePublish, session != ""
}

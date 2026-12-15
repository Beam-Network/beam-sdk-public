// Package agentapi is the client of the local Beam agent's Agent API (Rooms): the HTTP API the
// agent serves on its Unix socket (~/.beam/agent.sock, or BEAM_AGENT_SOCKET), and to apps with an
// app token on its loopback listener.
//
// The types and the operation table are generated from the contract,
// specs/agent-api/openapi.json (go generate ./agentapi in sdks/go). Client has one method per
// operation, named after its operationId (createRoom is CreateRoom), with the context first, the
// path parameters, the request body, the query and header parameters (a *XParams, nil for none)
// and CallOptions (WithTimeout, WithIdempotencyKey):
//
//	client, err := agentapi.New(agentapi.Options{ClientName: "acme-notes/1.4.2"})
//	record, err := client.CreateRoom(ctx, agentapi.CreateRoomRequest{APIKey: apiKey})
//	roomID := record.Room.RoomID
//	created, err := client.CreateChannel(ctx, roomID, agentapi.CreateChannelRequest{Name: agentapi.Ptr("notes")})
//	channelID := created.Channel.ChannelID
//	result, err := client.Publish(ctx, roomID, channelID, "hello", nil)
//	stream, err := client.Listen(ctx, roomID, channelID, nil)
//	defer stream.Close()
//	for {
//		delivery, err := stream.Next()
//		if err == io.EOF {
//			break
//		}
//		...
//	}
//
// Every call sends Beam-Local-API-Min and Beam-Local-API-Max (LocalAPIVersion) and, with
// ClientName, Beam-Client. A change that takes an Idempotency-Key gets a fresh one unless
// WithIdempotencyKey gives it; a failed change's error carries the key to send it again.
//
// An experimental operation is sent only while GET /v1/status lists its capability (read once,
// read again when a capability is missing and after a 501 or 503): otherwise it fails with a
// *CapabilityUnavailableError before anything is sent. An app token without status:read cannot
// read the status: the call is sent and the agent decides.
//
// Errors are typed by the agent's code, then the HTTP status: *BadRequestError,
// *AuthenticationError, *PermissionDeniedError, *NotFoundError, *ConflictError, *ExpiredError,
// *InsufficientCreditsError, *RateLimitError, *UnavailableError, *UnsupportedError and
// *ServerError, each wrapping an *APIError; *StreamEndedError ends an event stream;
// *LocalAgentUnavailableError reports that nothing answers on the socket; *TimeoutError a call
// the agent did not answer in time. Calls refused before anything was sent wrap
// ErrInvalidArgument.
//
// The streams (ListenMessages, ListenWhispers, StreamEvents, WatchState, ListenAsAppMember and
// the Stream methods of the operations that stream on request) are a *Stream: Next until io.EOF,
// then Close. OpenRoomStream, AcceptRoomStream and ConnectRoomPort return a *RoomStream, an
// io.ReadWriteCloser of the stream's bytes; ReadInboxObject an *ObjectDownload.
//
// Windows named pipes are not supported: on Windows, use the app listener (Options.URL and
// Options.AppToken).
package agentapi

//go:generate go run ./internal/codegen/cmd

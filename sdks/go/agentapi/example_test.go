package agentapi_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"github.com/Beam-Network/beam-sdk-public/sdks/go/agentapi"
)

// Connect to the local agent, create a room and a channel, publish a message and listen.
func Example() {
	ctx := context.Background()
	client, err := agentapi.New(agentapi.Options{ClientName: "acme-notes/1.4.2"})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	record, err := client.CreateRoom(ctx, agentapi.CreateRoomRequest{APIKey: os.Getenv("BEAM_API_KEY")})
	if err != nil {
		log.Fatal(err)
	}
	roomID := record.Room.RoomID
	created, err := client.CreateChannel(ctx, roomID, agentapi.CreateChannelRequest{Name: agentapi.Ptr("notes")})
	if err != nil {
		log.Fatal(err)
	}
	channelID := created.Channel.ChannelID

	if _, err := client.Publish(ctx, roomID, channelID, "hello", nil); err != nil {
		log.Fatal(err)
	}

	stream, err := client.Listen(ctx, roomID, channelID, &agentapi.ListenMessagesParams{History: agentapi.Ptr(true)})
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close()
	for {
		message, err := stream.Next()
		if err == io.EOF {
			break // the agent ended the stream: listen again with since to go on
		}
		if err != nil {
			log.Fatal(err)
		}
		data, _ := message.Data()
		fmt.Printf("%s: %s\n", message.PublisherMemberID, data)
	}
}

// Read the agent's events, opening the stream again where the agent ended it.
func ExampleClient_StreamEvents() {
	ctx := context.Background()
	client, err := agentapi.New(agentapi.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	params := &agentapi.StreamEventsParams{Mentions: "me"}
	for {
		stream, err := client.StreamEvents(ctx, params)
		var unavailable *agentapi.CapabilityUnavailableError
		if errors.As(err, &unavailable) {
			log.Fatalf("the agent does not serve %s", unavailable.Capability)
		}
		if err != nil {
			log.Fatal(err)
		}
		for {
			event, err := stream.Next()
			var ended *agentapi.StreamEndedError
			if errors.As(err, &ended) {
				params.Since = ended.ResumeSince
				break
			}
			if err != nil {
				stream.Close()
				return
			}
			fmt.Println(event.Type)
		}
		stream.Close()
	}
}

// Retry a change under its idempotency key.
func ExampleWithIdempotencyKey() {
	ctx := context.Background()
	client, err := agentapi.New(agentapi.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	key := agentapi.NewIdempotencyKey()
	for attempt := 0; attempt < 3; attempt++ {
		_, err = client.Publish(ctx, "btr_room_r", "btr_channel_c", "hello", nil, agentapi.WithIdempotencyKey(key))
		var apiErr *agentapi.APIError
		if err == nil || !errors.As(err, &apiErr) || !apiErr.Retryable {
			break
		}
	}
	if err != nil {
		log.Fatal(err)
	}
}

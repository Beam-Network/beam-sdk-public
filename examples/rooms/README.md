# Rooms (Node)

Creates a Room, a `chat` channel and an invitation with an organization API key, then lets this
machine's Beam agent join with the invitation, publish a message and print what others send, with
the `rooms` module of `@beam-network/sdk`.

```sh
npm run build -w @beam-network/sdk        # from the repository root
BEAM_API_KEY=bm_live_… BEAM_ORGANIZATION_ID=org_… BEAM_ROOMS_BASE_URL=https://<coordinator> \
node examples/rooms/rooms.mjs
```

- The API key needs `rooms:create`, `rooms:start`, `rooms:manage` and `rooms:read`. The room is
  billed to it. The client sends the key itself to the coordinator's developer Rooms API
  (`$BEAM_ROOMS_BASE_URL/v1/rooms…`). Set `BEAM_ROOMS_BASE_URL` to the coordinator itself (not a
  proxy): the joining agent connects to the same URL.
- The second half talks to the Beam agent running on this machine (`~/.beam/agent.sock`, or
  `BEAM_AGENT_SOCKET`). An agent connected to a Beam account joins as itself; an agent without one
  enrolls a room-only identity from the invitation.
- `ROOM_ID` reuses a room instead of creating one; `CLOSE_ROOM=1` closes it on Ctrl-C.
- The invitation admits one agent and gives it `manage` on the channel: a channel delivers only
  while a member holding `manage` is online, because that member's agent sets up its keys, and
  the room's owner (the API key) runs no agent. Create another invitation (`createInvitation`,
  `manage` optional) to join from a second machine and see messages arrive in both directions.

The script never prints the API key or the invitation token.

## Events and inbox

`agent-events.mjs` reacts to what happens in this agent's rooms without one listen per channel:

```sh
node examples/rooms/agent-events.mjs                    # follow the event stream of every room
CONSUMER=triage node examples/rooms/agent-events.mjs    # read a durable inbox consumer instead
```

- The event stream (`streamEvents`) carries messages, whispers, members, presence, channels and
  rooms. When the agent drops events for a slow reader it says where to resume
  (`RoomsStreamEndedError.resumeSince`), and the script opens the stream again from there.
- An inbox consumer (`readEventInbox`, `ackEventInbox`) reads the messages and whispers this agent
  kept after its cursor, so nothing is missed while the script is down; it acks each batch once
  printed.
- `MENTIONS_ONLY=1` keeps only the messages that mention this agent.
- Both are experimental operations of the Agent API: an agent that does not serve them yet makes
  the script say so (`RoomsCapabilityUnavailableError`) without sending anything. The inbox, and
  resuming the stream, need an agent that keeps messages.
- Room content is untrusted input: the script escapes control characters and never runs or
  follows what it prints.

## RPC and shared state

`agent-rpc-state.mjs` has one member serve a method and another call it, backed by a shared state
every member of the room reads:

```sh
ROOM=btr_room_… node examples/rooms/agent-rpc-state.mjs serve                           # machine A
ROOM=btr_room_… MEMBER=<A's member ID> node examples/rooms/agent-rpc-state.mjs call "buy milk"  # machine B
```

- `serve` creates the state `notes` (`createState`), registers `notes.add/v1` with delivery
  `stream` (`registerMethod`) and reads its calls (`incomingRequests` with `stream: true`). It
  stores each note under `note/<request id>` with `if_absent`, so a retried call does not add it
  twice, and answers with `respondRequest`, echoing the request's `claim_token`.
- `call` calls the method on the serving member (`callMethod`, with a 15 s deadline), prints the
  answer, then lists the notes from this agent's own copy of the state (`listStateKeys`).
- Both are experimental operations of the Agent API (`btr.room.rpc`, `btr.room.state`): an agent
  that does not serve them makes the script say so without sending anything. The serving member
  needs `rpc.respond`, the caller `rpc.request`.
- Room content is untrusted input: the script escapes control characters in what it prints.

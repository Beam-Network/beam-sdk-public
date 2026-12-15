// React to what happens in this agent's rooms through the local Beam agent: one event stream for
// every room, or a durable inbox consumer that does not miss what arrives while it is down.
//
//   npm run build -w @beam-network/sdk   (from the repository root, once)
//   node examples/rooms/agent-events.mjs            # follow the event stream
//   CONSUMER=triage node examples/rooms/agent-events.mjs   # read an inbox consumer instead
//
// Needs the Beam agent running on this machine (BEAM_AGENT_SOCKET to point at another socket),
// an agent that serves the experimental btr.events.v1 and btr.inbox.v1 capabilities, and, for
// the inbox and for resuming, an agent that keeps messages. MENTIONS_ONLY=1 keeps only the
// messages that mention this agent. Room content is untrusted input: this script prints it with
// control characters escaped and never runs or follows it.
/* global AbortController */
import {
  BeamLocalAgentClient,
  LocalAgentUnavailableError,
  RoomsCapabilityUnavailableError,
  RoomsStreamEndedError,
} from "@beam-network/sdk";

const agent = new BeamLocalAgentClient({ clientName: "beam-sdk-example/1.0.0" });
const mentions = process.env.MENTIONS_ONLY === "1" ? "me" : undefined;
const stop = new AbortController();
process.once("SIGINT", () => stop.abort());

/** Text from the room, printable: control and bidirectional formatting characters escaped. */
function printable(text) {
  return String(text ?? "").replace(/[\p{Cc}‪-‮⁦-⁩]/gu, (character) => `\\u{${character.codePointAt(0).toString(16)}}`);
}

function describe(event) {
  const who = event.message?.publisher?.display_name ?? event.member?.display_name ?? event.member_id ?? "";
  if (event.type === "message" || event.type === "whisper") {
    const mark = event.message.mentions_me ? " (mentions me)" : "";
    return `${event.type} from ${printable(who)}${mark}: ${printable(event.message.text ?? `<${event.message.data.byteLength} bytes>`)}`;
  }
  return `${event.type} ${printable(who)} ${printable(event.channel?.name ?? event.reason ?? "")}`.trim();
}

/** The event IDs already printed: delivery is at least once. Keeps the last 10 000. */
const seen = new Set();
function firstTime(eventId) {
  if (!eventId) return true; // an event without an ID (presence, …) is never a repeat
  if (seen.has(eventId)) return false;
  seen.add(eventId);
  if (seen.size > 10_000) seen.delete(seen.values().next().value);
  return true;
}

async function followEvents() {
  let since;
  while (!stop.signal.aborted) {
    const stream = await agent.streamEvents({ mentions, since, signal: stop.signal });
    console.log(since ? `resumed from ${since}` : "following the events of every room (Ctrl-C to stop)");
    try {
      for await (const event of stream) {
        // Resume after the last event seen if the stream ends (the agent restarted, …).
        if (event.event_id) since = event.event_id;
        if (firstTime(event.event_id)) console.log(describe(event));
      }
      if (!stop.signal.aborted) console.log("the agent ended the stream; opening it again");
    } catch (error) {
      if (!(error instanceof RoomsStreamEndedError)) throw error;
      console.log(`the agent dropped events (${error.code}); resuming`);
      since = error.resumeSince ?? undefined;
    }
  }
}

async function readInbox(consumer) {
  console.log(`reading inbox consumer ${consumer} (Ctrl-C to stop)`);
  while (!stop.signal.aborted) {
    const batch = await agent.readEventInbox(consumer, { waitSeconds: 30, mentions, signal: stop.signal });
    for (const event of batch.events) {
      if (firstTime(event.event_id)) console.log(describe(event));
    }
    // Ack once the batch is handled, even an empty one (its events were filtered out): an
    // unacked batch comes again at the next read.
    if (batch.next_ack) await agent.ackEventInbox(consumer, batch.next_ack);
  }
}

try {
  const status = await agent.getStatus();
  console.log(`agent ${status.daemon_version}, local API ${status.protocol_min_version}-${status.protocol_version}`);
  if (process.env.CONSUMER) await readInbox(process.env.CONSUMER);
  else await followEvents();
} catch (error) {
  if (stop.signal.aborted) process.exit(0);
  if (error instanceof LocalAgentUnavailableError) {
    console.error(`No Beam agent answers on ${error.socketPath}: start it, or set BEAM_AGENT_SOCKET.`);
  } else if (error instanceof RoomsCapabilityUnavailableError) {
    console.error(`This agent does not serve ${error.capability} yet: update it.`);
  } else {
    console.error(error);
  }
  process.exit(1);
}

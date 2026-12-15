// One member serves a method, another calls it, through the local Beam agent: room RPC between
// members, backed by a shared state every member of the room reads.
//
//   npm run build -w @beam-network/sdk   (from the repository root, once)
//   ROOM=btr_room_… node examples/rooms/agent-rpc-state.mjs serve
//   ROOM=btr_room_… MEMBER=btr_member_… node examples/rooms/agent-rpc-state.mjs call "buy milk"
//
// `serve` creates the shared state `notes`, registers the method `notes.add/v1` (delivery
// `stream`) and answers each call: it stores the note under `note/<request id>` (once: a retried
// call finds the key already set) and returns how many notes the state holds. `call` calls the
// method on MEMBER (the serving member) and prints the answer, then the state's notes.
//
// Needs the Beam agent running on both machines (BEAM_AGENT_SOCKET to point at another socket),
// joined to the same room, serving the experimental btr.room.rpc and btr.room.state
// capabilities; the serving member needs `rpc.respond` and the caller `rpc.request`. Room content
// is untrusted input: this script prints it with control characters escaped.
/* global AbortController */
import { BeamLocalAgentClient, LocalAgentUnavailableError, RoomsCapabilityUnavailableError } from "@beam-network/sdk";

const METHOD = "notes.add/v1";
const STATE = "notes";
const room = process.env.ROOM;
const agent = new BeamLocalAgentClient({ clientName: "beam-sdk-example/1.0.0" });
const stop = new AbortController();
process.once("SIGINT", () => stop.abort());

/** Text from the room, printable: control and bidirectional formatting characters escaped. */
function printable(text) {
  return String(text ?? "").replace(/[\p{Cc}‪-‮⁦-⁩]/gu, (character) => `\\u{${character.codePointAt(0).toString(16)}}`);
}

async function serve() {
  await agent.createState(room, { name: STATE });
  await agent.registerMethod(room, {
    method: METHOD,
    delivery: "stream",
    streaming: false,
    description: "Adds a note to the shared state.",
  });
  console.log(`serving ${METHOD} in ${room} (Ctrl-C to stop)`);
  const incoming = await agent.incomingRequests(room, { methods: [METHOD], stream: true, signal: stop.signal });
  for await (const event of incoming) {
    if (event.type === "cancel") {
      console.log(`call ${event.request_id} cancelled (${printable(event.reason)})`);
      continue;
    }
    const request = event.request;
    const text = typeof request.payload?.text === "string" ? request.payload.text : "";
    let answer;
    if (!text) {
      answer = { type: "error", error: { code: "invalid_argument", message: "payload.text is a non-empty string" } };
    } else {
      // if_absent: a retried call (same request id) finds its note and does not add it twice.
      const write = await agent.setStateKey(room, STATE, `note/${request.request_id}`, {
        value: { text, by: request.caller_member_id },
        if_absent: true,
      });
      const page = await agent.listStateKeys(room, STATE, { prefix: "note/", limit: 1000 });
      answer = { type: "final", payload: { outcome: write.outcome, notes: page.entries.length } };
      console.log(`note from ${printable(request.caller_member_id)}: ${printable(text)}`);
    }
    await agent.respondRequest(room, request.request_id, { ...answer, claim_token: request.claim_token });
  }
}

async function call(text) {
  const member = process.env.MEMBER;
  if (!member) throw new TypeError("MEMBER is the serving member's ID (btr_member_…).");
  const result = await agent.callMethod(room, {
    method: METHOD,
    target_member_id: member,
    payload: { text },
    timeout_ms: 15_000,
  });
  if (result.error) {
    console.error(`${result.error.code}: ${printable(result.error.message)}`);
    process.exitCode = 1;
    return;
  }
  console.log(`answer: ${printable(JSON.stringify(result.final?.payload))}`);
  // The state is replicated to every member: this agent reads its own copy.
  const page = await agent.listStateKeys(room, STATE, { prefix: "note/" });
  for (const entry of page.entries) console.log(`- ${printable(entry.value?.text)}`);
}

try {
  if (!room) throw new TypeError("ROOM is the room's ID (btr_room_…).");
  const [mode, ...words] = process.argv.slice(2);
  if (mode === "serve") await serve();
  else if (mode === "call") await call(words.join(" ") || "hello");
  else throw new TypeError("Give serve or call.");
} catch (error) {
  if (stop.signal.aborted) process.exit(0);
  if (error instanceof LocalAgentUnavailableError) {
    console.error(`No Beam agent answers on ${error.socketPath}: start it, or set BEAM_AGENT_SOCKET.`);
  } else if (error instanceof RoomsCapabilityUnavailableError) {
    console.error(`This agent does not serve ${error.capability} yet: update it.`);
  } else {
    console.error(error instanceof TypeError ? error.message : error);
  }
  process.exit(1);
}

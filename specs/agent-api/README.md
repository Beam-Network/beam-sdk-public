# Beam Agent API contract

`openapi.json` is the contract of the Beam Agent API (OpenAPI 3.1): the versioned HTTP API of
the Beam agent running on the user's machine, reached over its owner-only local socket
(`~/.beam/agent.sock`, `\\.\pipe\beam-agent` on Windows, or `BEAM_AGENT_SOCKET`) and, with an app
token, over its optional loopback listener. It covers Rooms, members, roles, invitations,
channels and grants, messages (publish, listen, history, retention), whispers, the event stream
and inbox, webhook members and local bots, room objects and app tokens, and the Room platform:
profiles, app streams and port forwarding, RPC between members, shared state, history keepers,
depots and drives, databases, app and hosted members, and replica groups.

- `info.version` is the contract's version; `info.x-beam-local-api-version` the local API version
  a client negotiates (`Beam-Local-API-Min` and `Beam-Local-API-Max`).
- Each operation carries `x-beam-stability` (`stable` or `experimental`) and `x-beam-capability`,
  the capability it belongs to. An experimental operation is served only while `GET /v1/status`
  lists its capability: a client checks it first.
- The file is a copy of the contract published with the agent. It is never edited by hand: a sync
  replaces it, and only prose (descriptions and examples) may differ from the published text.
  `node scripts/sync-agent-api-spec.mjs --git <agent checkout> --ref <ref>` reads it from a git
  ref of the agent's repository (`origin/integration/room-platform`, …) and records the commit
  in `SOURCE`.

The SDKs check their types and requests against it:

- TypeScript: `sdks/typescript/src/rooms/agent-api/` is generated from it
  (`npm run generate:agent-api -w @beam-network/sdk`), and
  `sdks/typescript/test/agent-api.conformance.test.mjs` checks that every schema has its type with
  the same fields, that every operation has its client method, and that each method sends the
  method, path, query parameters, headers and body its operation documents.
- Python: `sdks/python/beam_network_sdk/agent_api/{models,operations}.py` are generated from it
  (`python scripts/agent_api_codegen.py` in `sdks/python`), and
  `sdks/python/tests/test_agent_api_conformance.py` makes the same checks.
- Go: `sdks/go/agentapi/*_gen.go` (the types, the operation table and one `Client` method per
  operation) and `models_gen_test.go` are generated from it by
  `sdks/go/agentapi/internal/codegen` (`go generate ./agentapi` in `sdks/go`, Go standard library
  only). `sdks/go/agentapi/conformance_test.go` fails when the generated files differ from what
  the contract gives, and makes the same checks.
- Rust: `sdks/rust/src/agent_api/generated/{models,operations,client}.rs` are generated from it
  (`cargo run -p beam-agent-api-codegen` in `sdks/rust`; `-- --check` reports stale files),
  `sdks/rust/tests/agent_api_codegen.rs` fails when they are stale, and
  `sdks/rust/tests/agent_api_conformance.rs` makes the same checks.

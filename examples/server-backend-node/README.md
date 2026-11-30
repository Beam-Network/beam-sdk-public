# Customer backend (Node)

Mints media tokens for your users (`POST /media/token`), serves the customer key URL of e2ee
sessions (`POST /media/keys`) and verifies Media API webhooks (`POST /webhooks/beam`), with
`@beam-network/web-sdk-server/media`. Settings are listed at the top of `server.mjs`.

```sh
npm run build -w @beam-network/web-sdk-server        # from the repository root
BEAM_MEDIA_PROJECT_ID=mprj_… BEAM_MEDIA_KEY_ID=k-1 BEAM_MEDIA_SIGNING_KEY=<seed> \
BEAM_MEDIA_MASTER_SECRET=<64 hex> BEAM_WEBHOOK_SECRET=whsec_… node examples/server-backend-node/server.mjs
```

It listens on 127.0.0.1 by default (`HOST`, `PORT`). The token route takes only `{"session"}`: the
identity comes from authentication and the role from your policy. Authentication is a DEMO STUB
that trusts an `X-Demo-User` header: replace it before exposing the backend. The key issuer uses
in-memory stores (`unsafeInMemory`): use database-backed stores in production.

# Box provider

How the `box` provider moves files out of Box and into Box, and why its constraints are
what they are. The TypeScript and Python SDKs implement the same behaviour; the names below
are TypeScript's, with Python's in brackets where they differ.

## As a source

A source is one Box file read at the version current when the transfer is prepared. The
SDK looks the file up with the caller's token, asks Box for its content with redirects off,
and hands BeamCore only the pre-authorised download URL Box redirects to. Workers get that
URL and a `Range` header, never the token. The SDK READMEs cover the details:
`boxFolderSources` [`box_folder_sources`], link sharing across chunks, re-signing.

## As a destination

Box has no presigned uploads: every upload call needs a bearer token. A Box destination is
therefore written through Box upload sessions. Workers upload parts directly into a session
with file-scoped tokens the SDK mints, BeamCore verifies and commits the session with a
separate control token, and the SDK keeps the user's own token and every operation that
needs it.

### Config

```
provider:           "box"
folder_id:          Box folder the files are written to ("0" is the root folder)
file_name:          name of the file; defaults to the source's file name (single source only)
token_provider:     returns the user's current Box access token [sync or async]
revoke_token:       revokes a token the SDK minted, or
client_id, client_secret: the Box app credentials, used for /oauth2/revoke
worker_credentials: upload tokens minted per session for the workers, 1 to 16 (default 1)
api_base_url, upload_base_url, oauth_base_url: Box endpoints (defaults: Box's own)
```

`BoxDestinationConfig.create(...)` [`BoxProviderDestination(...)`] checks it. The SDK
calls `token_provider` for every Box call that needs the user's authority, so refreshing
the token is the caller's job. The token is never sent to BeamCore.

### How a transfer runs

1. **Plan, before `transfer.prepare`.** For each source the SDK:
   - preflights the name with `OPTIONS /files/content`. On a name conflict the existing file
     receives a new version; otherwise the SDK creates an empty placeholder file
     (`placeholder_created: true`);
   - records every version ID of the file, for the post-check;
   - for a source of 20 MiB or more, opens a new-version upload session with
     `POST https://upload.box.com/api/2.0/files/{id}/upload_sessions`. Box chooses the part
     size (8, 16 or 32 MiB), and `transfer.prepare` carries it as `provider_part_size`, so
     every chunk is exactly one part.
   - for a source below 20 MiB, opens no session: the source is one chunk written with a
     single form upload to `https://upload.box.com/api/2.0/files/{id}/content`, and
     `provider_part_size` is 20 MiB.
2. **Credentials, after `transfer.prepare`.** For each file the SDK mints the worker tokens
   and one control token by token exchange: `subject_token` is the user's token,
   `scope=item_upload`, and `resource` is the file's API URL. Each token is limited to
   uploading to that one file.
3. **Route stream.** Each source gets one `box_session` manifest group (below). Routes name
   their group, target its upload URL and carry no credential: BeamCore's offers take a
   worker token from the group, and the control token never reaches a worker. Only the first
   route stream carries the groups. When BeamCore asks for a route replay (it restarted, a
   new Runtime took the transfer over, or the routes expired), the SDK replays the routes
   alone, and BeamCore recovers each group with `describe_group` (below).
4. **Finalization, by BeamCore.** Once every part is accepted, BeamCore lists the session's
   parts. Box lists upload-session parts with `sha1: null`, so BeamCore verifies each listed
   part by its `part_id`: it must be the part ID Box returned to the range's accepted worker.
   That is sound because Box checks every part upload against its `Digest` header and keeps
   the first write of a range. BeamCore then has the SDK revoke the worker tokens and
   confirms each revocation, commits with the control token pinning the part IDs it listed
   and the whole-file `Digest`, which checks the entire file, aborts the session to seal it,
   then asks the SDK to `finalize`.
5. **Post-check, by the SDK.** With the user's token the SDK checks that the file's current
   version and SHA-1 are the committed ones, and that every version beyond those it
   recorded at plan time holds the committed content (same SHA-1 and size). A late retry of
   the same upload can add such a version; a version with any other content fails the
   check. It then revokes every token it minted for the file.

An empty source never reaches BeamCore: the SDK writes the empty file itself (a new empty
version when the name exists).

### Manifest group

```jsonc
{
  "kind": "box_session",
  "multipart_group_id": "…",
  "source_id": "…",
  "destination_id": "…",
  "file_id": "…",
  "placeholder_created": true,
  "session_id": "…",
  "upload_part_url": "…",
  "list_parts_url": "…",
  "commit_url": "…",
  "abort_url": "…",
  "status_url": "…",
  "part_size": 8388608,
  "expected_object_size": 123,
  "trusted_sha1": "<40 hex>|null",
  "control_headers": { "Authorization": "Bearer <control token>" },
  "worker_credentials": [{ "credential_id": "…", "headers": { "Authorization": "Bearer …" }, "expires_at": "…" }],
  "box_user_id": "…",
}
```

- A form upload's session fields are all `null`, and its `upload_part_url` is the file
  content URL.
- `trusted_sha1` is the whole-file SHA-1 from a record the source's own store keeps: a Box
  source's pinned version SHA-1, or an S3 or R2 object's full-object `x-amz-checksum-sha1`
  (read with `x-amz-checksum-mode: ENABLED`; a composite checksum of a multipart upload does
  not count). Box requires the whole-file SHA-1 to commit a session. Without a trusted one,
  the group carries `null` and BeamCore's source digest pass supplies the SHA-1 (see below).
  A form upload can run without it.
- `box_user_id` keys BeamCore's per-user Box rate limiting.

### Sessions without a trusted SHA-1

For an upload-session group with `trusted_sha1: null`, BeamCore runs a source digest pass:
workers on distinct coldkeys each read the whole source with one GET that never follows a
redirect, and BeamCore commits with the SHA-1 they agree on. The SDK applies BeamCore's rule
for which sources that pass can read, so a group BeamCore would refuse is refused before
anything is written:

- **Read by the pass:** a prepared source URL that is `https:`, unless the source is a
  Hugging Face or Box download. That covers S3 and R2 presigned URLs and plain HTTPS.
- **Never read by the pass:** a source labelled `huggingface` or `box` (case-insensitive),
  a URL host of `hf.co`, `huggingface.co`, `box.com` or `boxcloud.com` or any of their
  subdomains, or a URL that is not HTTPS. Hugging Face and Box downloads redirect to a CDN.

A session source with no trusted SHA-1 that the pass cannot read is refused with
`box_trusted_digest_required`. A Box source normally has its version SHA-1, so this refusal
mostly concerns Hugging Face sources and S3-compatible sources served over plain HTTP.

The pass's workers never read with the URL from `transfer.prepare`, which is not pinned to a
version. When a pass starts, BeamCore asks the SDK for `sign_source` (below): a URL for one GET
of the whole source, valid for the transfer's `expiresIn` [`expires_in`] (an hour by default)
and pinned like every read the SDK signs for the source (`If-Match` with the ETag and the
version recorded at prepare), so every digest worker reads the version the uploads read. It asks
again when that URL is about to expire, for a replacement after a failed read or a third worker
after a disagreement. A source the SDK cannot sign a usable URL for fails the transfer
`digest_source_unsignable` after three requests.

A trusted SHA-1 still wins when there is one. It costs no extra read of the source, and
BeamCore records the commit as `verified_trusted`. A commit with the digest pass's SHA-1 is
recorded as `digest_agreement_only`. BeamCore also limits how large a digested source can be:
a source too large to read within one participant lease fails the transfer
`digest_source_too_large` when the manifest attaches (about 13.8 GiB with BeamCore's
defaults), and the SDK then abandons the Box files as for any failed transfer. That limit is
BeamCore configuration, so the SDK does not check it.

### Destination-session control channel

The SDK lists the capability `destination-session/v1` in `runtime.hello`, and serves
`<prefix>.<env>.sdk.<key_prefix>.transfer.<transfer_id>.destination_session` from prepare
until the transfer is terminal or the client closes. A request is JSON:

```json
{
  "schema_version": "transfer-client-control/v7",
  "capability": "destination-session/v1",
  "request_id": "…",
  "transfer_id": "…",
  "key_prefix": "…",
  "environment": "…",
  "multipart_group_id": "…",
  "operation": "…",
  "args": {}
}
```

The SDK checks every scope field exactly. The reply echoes the scope fields and the
operation, plus `ok` and either `result` or `error: { code, message }`.

| operation            | args                                                                        | result                                                                                                  |
| -------------------- | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `renew_credentials`  | `credential_ids?`                                                           | `worker_credentials`, `control_headers`, `control_expires_at`                                           |
| `revoke_credentials` | `credential_ids`                                                            | `revoked`, `failed`                                                                                     |
| `restart_session`    | `reason`: `part_preempted`, `box_session_lost` or `content_digest_mismatch` | a replacement group: same `multipart_group_id`, a new session and new tokens                            |
| `describe_group`     | none                                                                        | the group's current entry: the same session and fresh tokens                                            |
| `sign_source`        | `source_id` (the group's source)                                            | `source_id`, `url`, `headers`, `expires_at`: one GET of the whole source                                |
| `finalize`           | `committed: { file_id, version_id, sha1, size }`                            | `verified`, `current_version_id`, `current_sha1`, `unexpected_versions`, and `reason` when not verified |
| `abandon`            | `reason`                                                                    | `placeholder_deleted`, `revoked`                                                                        |

- `renew_credentials` without `credential_ids` mints a fresh worker set; with them it mints
  one replacement per listed worker credential. Either way it mints a new control token.
  Credentials are never renewed in place: every token has its own `credential_id`.
- `revoke_credentials` revokes worker tokens, never the control token. A revocation request
  is not proof; BeamCore confirms each one itself.
- `restart_session` aborts the old session and revokes every token minted for the file.
- `describe_group` is how BeamCore recovers a group it lost from memory. It revokes every
  token minted for the file, the control token included, then mints a fresh worker set and
  control token and returns the group with the same session, so the parts already uploaded
  stay. It never aborts the session. A token that cannot be revoked fails the request with
  `box_revocation_failed` before anything is minted, so no earlier holder, such as a
  previous BeamCore Runtime, keeps a usable token next to the new ones.
- `sign_source` signs one GET of the group's whole source for BeamCore's digest pass, with a
  fresh expiry: the earlier of `expiresIn` [`expires_in`] and the store's own limit. The
  headers never carry `Range`; they carry `If-Match` with the planned ETag when there is one,
  and an S3 or R2 URL names the planned version. It mints no token and never touches the
  destination file. A request for another source fails with
  `destination_session_invalid_request`, a finalized or abandoned group with
  `destination_session_closed` or `destination_session_abandoned`, and a source the SDK
  cannot sign with `source_sign_failed`.
- `finalize` revokes every token minted for the file, control token included, whatever the
  outcome.
- `abandon` deletes the placeholder the SDK created and revokes every token minted for the
  file. A file whose `finalize` verified is never deleted.

### Credentials and the safety net

The SDK identifies every token it mints by a SHA-256 fingerprint and never logs a token.
Revoking a token needs its value, so the value is held in memory until the token is revoked
or expires. When a transfer is terminal, every token still live is revoked; if the transfer
did not complete, every file BeamCore did not finalize is abandoned too. Closing the client
does the same for every transfer still running, because a Box destination cannot finish
without the client that holds its session.

### Explicit limitation: tokens are not restricted to a byte range

Box cannot restrict a token to a byte range, and the upload session URL is the upload
capability: a worker holding any upload token of that Box user can write any range of the
session, and a revoked token keeps uploading parts for minutes. Box keeps the first write of
a range, and a later write of a covered range gets a new part ID that Box ignores. Box lists
upload-session parts with `sha1: null`, so BeamCore verifies every listed part by its
`part_id` against the one Box returned to the range's accepted worker. Box checked that
upload against its `Digest` header, so a matching part ID means the accepted worker's
bytes. BeamCore commits only with its control token, pins the part IDs it listed and the
whole-file `Digest`, which checks the entire file, and aborts the session right after the
commit, which seals it. A range written first by someone else carries a different part ID,
so it is detected at that check, and BeamCore restarts the file in a fresh session.

### Constraints

- **A Box destination is its transfer's only destination**, because Box dictates the part
  size and a plan carries one chunk size.
- **One kind of upload per transfer.** Sources below 20 MiB (form uploads) and sources of
  20 MiB or more (upload sessions) cannot share a transfer, and session sources must share
  Box's part size: split them into separate transfers.
- **`file_name` names one file**, so it needs a single source. Without it each file is
  named after its source's file name, and two sources cannot share a name.
- **A Box destination cannot be resumed by another client**: the sessions and tokens live
  in the client that prepared it. Keep that client open until the transfer is terminal.
- **Rate limits.** Box answers 429 at about 240 upload requests per minute per user; the
  SDK honours `Retry-After` on its own calls. Every Box call has a 30-second timeout.
- **File size.** Box's free plan caps files at 250 MB.

### Errors

Plan refusals raise `BoxDestinationError` with a `code`:

| code                                                                                                                                      | meaning                                                                                     |
| ----------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `box_destination_not_alone`                                                                                                               | the transfer has another destination                                                        |
| `box_destination_not_resumable`                                                                                                           | a resume tried to take over a Box destination                                               |
| `box_mixed_upload_kinds`                                                                                                                  | form-sized and session-sized sources in one transfer                                        |
| `box_part_size_mismatch`                                                                                                                  | Box chose different part sizes for the sources                                              |
| `box_trusted_digest_required`                                                                                                             | a session source has no trusted whole-file SHA-1, and BeamCore's digest pass cannot read it |
| `box_file_name_requires_single_source`, `box_duplicate_file_name`, `box_file_name_required`, `box_file_name_invalid`, `box_name_conflict` | the files cannot be named as asked                                                          |
| `box_nothing_to_transfer`                                                                                                                 | every source is empty                                                                       |
| `box_plan_mismatch`                                                                                                                       | BeamCore planned differently from the Box sessions                                          |

Control-channel errors carry the same codes, plus `destination_session_unknown_group`,
`destination_session_invalid_request`, `destination_session_closed`,
`destination_session_abandoned`, `destination_session_scope_mismatch`,
`box_revocation_failed` and `source_sign_failed`. Box API failures raise `BoxApiError`
[`BoxAPIError`] naming the status and Box's error code, never a token.

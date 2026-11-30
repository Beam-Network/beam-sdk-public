"""Vector check of the vendored media contracts.

The copies in tests/vectors/media are byte-identical to the media contracts they come from; this check fails when a copy is edited or when the Python implementation of
beam-media-token/v1, beam-sframe-v1 (with RFC 9605) or the webhook signatures disagrees with them.
"""

from __future__ import annotations

import hashlib
import json
import os
import unittest
from pathlib import Path
from typing import Any

try:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    from beam_network_sdk.media import receipts, sframe, token, webhook
    from beam_network_sdk.media._encoding import from_hex
except ImportError:  # pragma: no cover - the media extra is not installed
    if os.environ.get("CI"):
        raise  # CI installs the dev extra (cryptography): a missing import is a failure there
    receipts = sframe = token = webhook = None  # type: ignore[assignment]

VECTORS = Path(__file__).parent / "vectors" / "media"
COPIED = (
    "beam-media-token-v1.json",
    "beam-sframe-v1.json",
    "rfc9605-sframe.json",
    "beam-webhook-v1.json",
    "beam-media-receipt-v1.json",
)


def load(name: str) -> Any:
    return json.loads((VECTORS / name).read_text("utf-8"))


def u64(value: str) -> int:
    if len(value) != 16:
        raise ValueError(f"bad u64 {value}")
    return int(value, 16)


def code(error: BaseException) -> str:
    return getattr(error, "code", repr(error))


@unittest.skipIf(
    token is None, "install beam-network-sdk[media] (cryptography) to check the media vectors"
)
class MediaVectorsTest(unittest.TestCase):
    def test_sha256sums(self) -> None:
        listed: dict[str, str] = {}
        for line in (VECTORS / "SHA256SUMS").read_text("utf-8").strip().splitlines():
            digest, name = line.split("  ")
            listed[name] = digest
        for name in COPIED:
            self.assertIn(name, listed, f"{name} is not listed in SHA256SUMS")
            digest = hashlib.sha256((VECTORS / name).read_bytes()).hexdigest()
            self.assertEqual(
                digest, listed[name], f"{name} does not match its digest: re-vendor it"
            )
        for path in VECTORS.glob("*.json"):
            self.assertIn(path.name, listed, f"unlisted vector file {path.name}")

    def test_tokens(self) -> None:
        file = load("beam-media-token-v1.json")
        keys = {key["kid"]: key for key in file["keys"]}
        signers = {}
        for kid, key in keys.items():
            signer = Ed25519PrivateKey.from_private_bytes(from_hex(key["seed"]))
            self.assertEqual(token.public_key_of(signer), key["public_key"], f"key {kid}")
            signers[kid] = signer

        def verify(vector: dict[str, Any]) -> token.TokenClaims:
            context = {**file["context"], **(vector.get("context") or {})}
            token_keys = [
                token.TokenKey(
                    kid=kid,
                    public_key=keys.get(kid, {}).get("public_key", ""),
                    max_role=keys.get(kid, {}).get("max_role"),
                )
                for kid in context["keys"]
            ]
            deny = token.TokenDenyList(
                nonces=[(entry["nonce"], entry["exp"]) for entry in context["deny"]["nonces"]],
                identities=[
                    (entry["identity"], entry["until"]) for entry in context["deny"]["identities"]
                ],
            )
            return token.verify_token(
                vector["token"],
                audience=context["audience"],
                project=context["project"],
                session=context["session"],
                keys=token_keys,
                deny=deny,
                now=context["now"],
            )

        for vector in file["valid"]:
            with self.subTest(valid=vector["name"]):
                claims = verify(vector)
                self.assertEqual(claims.to_dict(), vector["claims"])
                if vector.get("mint"):
                    minted = token.mint_token(
                        claims_from(vector["claims"]), signers[vector["signing_kid"]]
                    )
                    self.assertEqual(minted, vector["token"])
                for step in vector["authorize"]:
                    try:
                        token.authorize_token(claims, step["role"], step["track"])
                        got = "ok"
                    except token.TokenError as error:
                        got = error.code
                    self.assertEqual(
                        got, step["expect"], f"authorize {step['role']} {step['track']}"
                    )
        for vector in file["invalid"]:
            with self.subTest(invalid=vector["name"]):
                try:
                    verify(vector)
                    got = "ok"
                except token.TokenError as error:
                    got = error.code
                self.assertEqual(got, vector["expect"])
        self.assertTrue(file["admission"], "token admission: no vectors")
        for vector in file["admission"]:
            with self.subTest(admission=vector["name"]):
                protection = vector["protection"]
                refused = token.members_only_refused(
                    protection["mode"], protection["key_provider"], vector["identity"]
                )
                got = token.E2EE_MEMBERS_ONLY if refused else "ok"
                self.assertEqual(got, vector["expect"])

    def test_sframe(self) -> None:
        file = load("beam-sframe-v1.json")
        for vector in file["kids"]:
            kid = sframe.sframe_kid(
                vector["sender_slot"], vector["instance"], vector["sender_index"], vector["epoch"]
            )
            self.assertEqual(f"{kid:016x}", vector["kid"])
            self.assertEqual(sframe.encode_sframe_header(kid, 0).hex(), vector["header_ctr_0"])
            self.assertEqual(
                sframe.split_sframe_kid(kid),
                (
                    vector["sender_slot"],
                    vector["instance"],
                    vector["sender_index"],
                    vector["epoch"] & 0xFF,
                ),
            )
        for vector in file["derivations"]:
            key, salt = sframe.derive_sframe_key_salt(
                u64(vector["kid"]), from_hex(vector["base_key"])
            )
            self.assertEqual((key.hex(), salt.hex()), (vector["sframe_key"], vector["sframe_salt"]))
        for vector in file["frames"]:
            with self.subTest(frame=vector["name"]):
                base_key, kid, ctr = (
                    from_hex(vector["base_key"]),
                    u64(vector["kid"]),
                    u64(vector["ctr"]),
                )
                codec = vector["codec"]

                def keys(
                    candidate: int, kid: int = kid, base_key: bytes = base_key
                ) -> bytes | None:
                    return base_key if candidate == kid else None

                if codec is None:
                    protected = sframe.sframe_encrypt(
                        base_key,
                        kid,
                        ctr,
                        from_hex(vector["metadata"]),
                        from_hex(vector["plaintext"]),
                    )
                    plaintext = sframe.sframe_decrypt(
                        keys, from_hex(vector["metadata"]), from_hex(vector["protected"])
                    )[0]
                else:
                    protected = sframe.sframe_protect_frame(
                        codec, base_key, kid, ctr, from_hex(vector["plaintext"])
                    )
                    plaintext = sframe.sframe_unprotect_frame(
                        codec, keys, from_hex(vector["protected"])
                    )[0]
                self.assertEqual(protected.hex(), vector["protected"])
                self.assertEqual(plaintext.hex(), vector["plaintext"])
        for vector in file["failures"]:
            with self.subTest(failure=vector["name"]):
                base_key, key_kid = from_hex(vector["base_key"]), u64(vector["key_kid"])

                def lookup(
                    candidate: int, key_kid: int = key_kid, base_key: bytes = base_key
                ) -> bytes | None:
                    return base_key if candidate == key_kid else None

                try:
                    if vector["codec"] is None:
                        sframe.sframe_decrypt(
                            lookup, from_hex(vector["metadata"]), from_hex(vector["protected"])
                        )
                    else:
                        sframe.sframe_unprotect_frame(
                            vector["codec"], lookup, from_hex(vector["protected"])
                        )
                    got = "ok"
                except sframe.SFrameError as error:
                    got = error.code
                self.assertEqual(got, vector["expect"])
        for vector in file["mls_exporter"]:
            output = sframe.mls_exporter(
                from_hex(vector["exporter_secret"]),
                from_hex(vector["label"]),
                from_hex(vector["context"]),
                vector["length"],
            )
            self.assertEqual(output.hex(), vector["output"], vector["name"])
        for vector in file["customer_keys"]:
            key = sframe.derive_customer_base_key(
                from_hex(vector["master_secret"]), vector["session_id"], vector["epoch"]
            )
            self.assertEqual(key.hex(), vector["base_key"])
        for vector in file["sender_sequences"]:
            with self.subTest(sender=vector["name"]):
                sender = sframe.SFrameSender(
                    vector["codec"],
                    vector["sender_index"],
                    vector["sender_slot"],
                    vector["instance"],
                )
                receiver = sframe.SFrameReceiver(vector["codec"])
                for index, frame in enumerate(vector["frames"]):
                    base_key = from_hex(vector["base_keys"][index])
                    protected = sender.protect(vector["epochs"][index], base_key, from_hex(frame))
                    self.assertEqual(protected.hex(), vector["protected"][index], f"frame {index}")
                    receiver.set_epoch(vector["epochs"][index], base_key)
                    self.assertEqual(
                        receiver.unprotect(from_hex(vector["protected"][index]))[0].hex(), frame
                    )
        # Concurrent protect() calls on one sender get distinct counters.
        sender = sframe.SFrameSender("opus", 1, 1, 7)
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(8) as pool:
            frames = list(
                pool.map(
                    lambda _: sender.protect(
                        9, from_hex("8f3c1a5e9b2d4f6071829304a5b6c7d8"), b"\x01\x02\x03"
                    ),
                    range(32),
                )
            )
        self.assertEqual(
            len({sframe.decode_sframe_header(frame)[1] for frame in frames}), len(frames)
        )
        for vector in file["replay"]:
            with self.subTest(replay=vector["name"]):
                receiver = sframe.SFrameReceiver(vector["codec"])
                receiver.set_epoch(vector["epoch"], from_hex(vector["base_key"]))
                for index, step in enumerate(vector["steps"]):
                    if step.get("install"):
                        receiver.set_epoch(
                            step["install"]["epoch"], from_hex(step["install"]["base_key"])
                        )
                        continue
                    try:
                        receiver.unprotect(from_hex(step["protected"]))
                        got = "ok"
                    except sframe.SFrameError as error:
                        got = error.code
                    self.assertEqual(got, step["expect"], f"step {index}")
        limits = file["receiver_limits"]
        self.assertTrue(limits, "sframe receiver_limits: no vectors")
        self.assertTrue(
            any(
                vector["max_kids"] == sframe.SFRAME_RECEIVER_MAX_KIDS
                and vector["max_tombstones"] == sframe.SFRAME_RECEIVER_MAX_TOMBSTONES
                for vector in limits
            ),
            "sframe receiver_limits: no case at the contract bounds",
        )
        for vector in limits:
            with self.subTest(receiver_limits=vector["name"]):
                receiver = sframe.SFrameReceiver(
                    vector["codec"],
                    max_kids=vector["max_kids"],
                    max_tombstones=vector["max_tombstones"],
                )
                receiver.set_epoch(vector["epoch"], from_hex(vector["base_key"]))
                for index, step in enumerate(vector["steps"]):
                    if "install" in step:
                        receiver.set_epoch(
                            step["install"]["epoch"], from_hex(step["install"]["base_key"])
                        )
                    elif "remove" in step:
                        receiver.remove_epoch(step["remove"])
                    elif "kid_count" in step:
                        self.assertEqual(receiver.kid_count, step["kid_count"], f"step {index}")
                    elif "tombstone_count" in step:
                        self.assertEqual(
                            receiver.tombstone_count, step["tombstone_count"], f"step {index}"
                        )
                    else:
                        try:
                            receiver.unprotect(from_hex(step["protected"]))
                            got = "ok"
                        except sframe.SFrameError as error:
                            got = error.code
                        self.assertEqual(got, step["expect"], f"step {index}")
        # Receiver lifetime (spec 7.5, S48): one receive state per session key context, kept across
        # reconnects, so a frame received before a reconnect is refused when replayed after it.
        reconnects = file.get("reconnect") or []
        self.assertTrue(reconnects, "sframe reconnect: no vectors")
        for vector in reconnects:
            with self.subTest(reconnect=vector["name"]):
                session = sframe.SFrameSessionReceivers(vector["session_id"])
                session.set_epoch(vector["epoch"], from_hex(vector["base_key"]))
                slot = session.receiver(vector["codec"])
                self.assertIsNotNone(slot)
                for index, step in enumerate(vector["steps"]):
                    if "install" in step:
                        session.set_epoch(
                            step["install"]["epoch"], from_hex(step["install"]["base_key"])
                        )
                    elif "remove" in step:
                        session.remove_epoch(step["remove"])
                    elif "reconnect" in step:
                        again = session.receiver(vector["codec"])
                        self.assertIs(
                            again, slot, f"step {index}: the new connection got another receiver"
                        )
                        slot = again
                        for install in step["reconnect"]:
                            session.set_epoch(install["epoch"], from_hex(install["base_key"]))
                    else:
                        assert slot is not None
                        try:
                            slot.unprotect(from_hex(step["protected"]))
                            got = "ok"
                        except sframe.SFrameError as error:
                            got = error.code
                        self.assertEqual(got, step["expect"], f"step {index}")

    def test_rfc9605(self) -> None:
        file = load("rfc9605-sframe.json")
        for vector in file["headers"]:
            kid, ctr = u64(vector["kid"]), u64(vector["ctr"])
            self.assertEqual(sframe.encode_sframe_header(kid, ctr).hex(), vector["header"])
            self.assertEqual(
                sframe.decode_sframe_header(from_hex(vector["header"])),
                (kid, ctr, len(vector["header"]) // 2),
            )
        for vector in file["encryption"]:
            key, salt = sframe.derive_sframe_key_salt(
                u64(vector["kid"]), from_hex(vector["base_key"])
            )
            self.assertEqual((key.hex(), salt.hex()), (vector["sframe_key"], vector["sframe_salt"]))
            sealed = sframe.sframe_encrypt(
                from_hex(vector["base_key"]),
                u64(vector["kid"]),
                u64(vector["ctr"]),
                from_hex(vector["metadata"]),
                from_hex(vector["plaintext"]),
            )
            self.assertEqual(sealed.hex(), vector["ciphertext"])

    def test_receipts(self) -> None:
        file = load("beam-media-receipt-v1.json")
        client = file["keys"]["client"]
        key = Ed25519PrivateKey.from_private_bytes(from_hex(client["seed"]))
        self.assertEqual(receipts.b64url(key.public_key().public_bytes_raw()), client["public_key"])
        for vector in file["sign"]:
            with self.subTest(sign=vector["name"]):
                receipt = receipts.Receipt(**vector["receipt"])
                self.assertEqual(receipt.signing_input(), vector["signing_input"])
                self.assertEqual(receipts.sign_receipt(receipt, key), vector["value"])
        for vector in file["client_bytes"]:
            with self.subTest(client_bytes=vector["name"]):
                self.assertEqual(
                    receipts.rtc_client_media_bytes(vector["streams"]), vector["media_bytes"]
                )
        for vector in file["client_totals"]:
            with self.subTest(client_totals=vector["name"]):
                total = receipts.RtcClientMediaTotal()
                for reading in vector["readings"]:
                    self.assertEqual(total.update(reading["streams"]), reading["media_bytes"])

    def test_webhooks(self) -> None:
        file = load("beam-webhook-v1.json")
        for vector in file["valid"]:
            body = vector["body"].encode("utf-8")
            self.assertEqual(
                webhook.sign_webhook(
                    vector["secret"], vector["id"], int(vector["timestamp"]), body
                ),
                vector["signature"],
            )
            webhook.verify_webhook(
                vector["secret"],
                vector["id"],
                vector["timestamp"],
                vector["signature_header"],
                body,
                vector["now"],
            )
            # The body is a spec 9.6 body of its message id (S63/S65 deliveries included).
            event = webhook.verify_media_webhook(
                vector["secret"],
                {
                    "webhook-id": vector["id"],
                    "webhook-timestamp": vector["timestamp"],
                    "webhook-signature": vector["signature_header"],
                },
                body,
                vector["now"],
            )
            self.assertEqual(event.id, vector["id"])
        for vector in file["invalid"]:
            with self.subTest(invalid=vector["name"]):
                try:
                    webhook.verify_webhook(
                        vector["secret"],
                        vector["id"],
                        vector["timestamp"],
                        vector["signature_header"],
                        vector["body"].encode("utf-8"),
                        vector["now"],
                    )
                    got = "ok"
                except webhook.WebhookError as error:
                    got = error.code
                self.assertEqual(got, vector["expect"])


def claims_from(record: dict[str, Any]) -> token.TokenClaims:
    return token.TokenClaims(
        aud=record["aud"],
        kid=record["kid"],
        project=record["project"],
        session=record["session"],
        role=record["role"],
        identity=record["identity"],
        iat=record["iat"],
        exp=record["exp"],
        nonce=record["nonce"],
        name=record.get("name"),
        tracks=tuple(record["tracks"]) if "tracks" in record else None,
        region=record.get("region"),
        meta=record.get("meta"),
        kind=record.get("kind"),
        nbf=record.get("nbf"),
    )


if __name__ == "__main__":
    unittest.main()

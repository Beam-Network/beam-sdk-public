"""control brick: command signature check (Standard Webhooks), router (in-flight and remembered
ids), push endpoint, polling, player commands with the location policy, moderation."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import asyncio
import base64
import json
import os
import tempfile
import time
import unittest

import httpx
from media_bot_fakes import FakeParticipant

from beam_network_sdk.media.bot._http import HttpServer
from beam_network_sdk.media.bot.audio_out import Player
from beam_network_sdk.media.bot.control import (
    REMEMBER_SECONDS,
    Command,
    CommandError,
    CommandPoller,
    CommandRouter,
    ControlServer,
    Moderator,
    register_leave,
    register_player,
    register_say,
    sign_command,
    signed_headers,
    verify_command,
    verify_signed,
)
from beam_network_sdk.media.bot.sources import LocationPolicy
from beam_network_sdk.media.webhook import sign_webhook

# An address of the shared range 100.64/10, built so no dotted quad sits in the source.
SHARED = ".".join(str(octet) for octet in (100, 64, 1, 2))
SECRET = "whsec_" + base64.b64encode(b"k" * 32).decode()
OTHER = "whsec_" + base64.b64encode(b"o" * 32).decode()


class SignatureTest(unittest.TestCase):
    def test_signed_command_verifies(self) -> None:
        headers, body = sign_command(
            SECRET, "play", {"url": "https://x/song.mp3"}, command_id="cmd_1"
        )
        command = verify_command(SECRET, headers, body)
        self.assertEqual(
            (command.id, command.name, command.args),
            ("cmd_1", "play", {"url": "https://x/song.mp3"}),
        )
        self.assertEqual(
            json.loads(body),
            {"id": "cmd_1", "command": "play", "args": {"url": "https://x/song.mp3"}},
        )

    def test_same_scheme_as_media_webhooks(self) -> None:
        body = b'{"id":"cmd_2","command":"skip","args":{}}'
        now = int(time.time())
        headers = {
            "webhook-id": "cmd_2",
            "webhook-timestamp": str(now),
            "webhook-signature": sign_webhook(SECRET, "cmd_2", now, body),
        }
        self.assertEqual(verify_command(SECRET, headers, body).name, "skip")

    def test_refusals(self) -> None:
        headers, body = sign_command(SECRET, "skip")
        for secrets, hdrs, data in (
            (OTHER, headers, body),  # wrong secret
            (SECRET, headers, body.replace(b"skip", b"kick")),  # tampered
            (SECRET, {}, body),  # no headers
        ):
            with self.assertRaises(CommandError) as refused:
                verify_command(secrets, hdrs, data)
            self.assertEqual(
                (refused.exception.code, refused.exception.status), ("signature_invalid", 401)
            )
        old_headers, old_body = sign_command(SECRET, "skip", now=int(time.time()) - 301)
        with self.assertRaises(CommandError) as stale:
            verify_command(SECRET, old_headers, old_body)
        self.assertEqual(
            (stale.exception.code, stale.exception.message), ("signature_invalid", "timestamp")
        )
        mismatch = json.dumps({"id": "cmd_x", "command": "skip", "args": {}}).encode()
        with self.assertRaises(CommandError) as other_id:
            verify_command(SECRET, signed_headers(SECRET, mismatch, "cmd_y"), mismatch)
        self.assertEqual(
            (other_id.exception.code, other_id.exception.status), ("invalid_command", 400)
        )

    def test_rotation_signs_with_every_secret(self) -> None:
        headers, body = sign_command([SECRET, OTHER], "pause")
        self.assertEqual(len(headers["webhook-signature"].split()), 2)
        self.assertEqual(verify_command(OTHER, headers, body).name, "pause")
        self.assertEqual(verify_command(SECRET, headers, body).name, "pause")
        self.assertEqual(
            verify_command([SECRET, OTHER], *sign_command(OTHER, "pause")).name, "pause"
        )


class RouterTest(unittest.IsolatedAsyncioTestCase):
    async def test_answers_dedupe_and_errors(self) -> None:
        router = CommandRouter()
        calls = []

        @router.command("volume")
        def volume(command: Command) -> dict:
            calls.append(command.id)
            return {"volume": float(command.args["volume"])}

        first = await router.dispatch(Command("c1", "volume", {"volume": 0.5}))
        self.assertEqual(first, {"id": "c1", "ok": True, "result": {"volume": 0.5}})
        self.assertEqual(await router.dispatch(Command("c1", "volume", {"volume": 0.9})), first)
        self.assertEqual(calls, ["c1"])
        unknown, status = await router.run(Command("c2", "dance"))
        self.assertEqual((unknown["error"]["code"], status), ("unknown_command", 404))
        invalid, status = await router.run(Command("c3", "volume", {}))
        self.assertEqual(
            (invalid["ok"], invalid["error"]["code"], status), (False, "invalid_args", 400)
        )
        # A failure is remembered too: the repeat does not run the handler again.
        self.assertEqual(await router.dispatch(Command("c3", "volume", {"volume": 1})), invalid)
        self.assertEqual(calls, ["c1", "c3"])

    async def test_in_flight_duplicate_waits_for_the_first_run(self) -> None:
        router = CommandRouter()
        runs = []
        gate = asyncio.Event()

        async def slow(command: Command) -> int:
            runs.append(command.id)
            await gate.wait()
            return len(runs)

        router.register("slow", slow)
        first = asyncio.ensure_future(router.dispatch(Command("c1", "slow")))
        await asyncio.sleep(0)
        second = asyncio.ensure_future(router.dispatch(Command("c1", "slow")))
        await asyncio.sleep(0.01)
        gate.set()
        self.assertEqual(await first, await second)
        self.assertEqual(runs, ["c1"])

    async def test_ids_are_remembered_for_twice_the_tolerance(self) -> None:
        now = [0.0]
        router = CommandRouter(clock=lambda: now[0])
        runs = []
        router.register("ping", lambda command: runs.append(1))
        self.assertEqual(REMEMBER_SECONDS, 600)
        await router.dispatch(Command("c1", "ping"))
        now[0] = 599
        await router.dispatch(Command("c1", "ping"))
        self.assertEqual(len(runs), 1)
        now[0] = 1201
        await router.dispatch(Command("c2", "ping"))  # expires c1
        await router.dispatch(Command("c1", "ping"))
        self.assertEqual(len(runs), 3)

    async def test_cancelled_run_is_forgotten(self) -> None:
        router = CommandRouter()
        started = asyncio.Event()

        async def hang(command: Command) -> None:
            started.set()
            await asyncio.sleep(10)

        router.register("hang", hang)
        task = asyncio.ensure_future(router.dispatch(Command("c1", "hang")))
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(router.seen("c1"))


class ServerTest(unittest.IsolatedAsyncioTestCase):
    async def test_push_endpoint(self) -> None:
        server = HttpServer("127.0.0.1", 0)
        router = CommandRouter()
        router.register("skip", lambda command: {"skipped": True})
        ControlServer(server, router, [SECRET])
        await server.start()
        url = f"http://127.0.0.1:{server.port}/commands"
        async with httpx.AsyncClient() as client:
            headers, body = sign_command(SECRET, "skip", command_id="cmd_9")
            ok = await client.post(url, content=body, headers=headers)
            self.assertEqual(
                (ok.status_code, ok.json()),
                (200, {"id": "cmd_9", "ok": True, "result": {"skipped": True}}),
            )
            bad = await client.post(
                url, content=body, headers={**headers, "webhook-signature": "v1,AAAA"}
            )
            self.assertEqual(
                (bad.status_code, bad.json()["error"]["code"]), (401, "signature_invalid")
            )
            headers, body = sign_command(SECRET, "dance")
            unknown = await client.post(url, content=body, headers=headers)
            self.assertEqual(
                (unknown.status_code, unknown.json()["error"]["code"]), (404, "unknown_command")
            )
            missing = await client.get(f"http://127.0.0.1:{server.port}/nothing")
            self.assertEqual(missing.status_code, 404)
        await server.close()

    async def test_http_limits(self) -> None:
        server = HttpServer("127.0.0.1", 0, max_line=256)
        await server.start()
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(b"GET / HTTP/1.1\r\nX-Long: " + b"a" * 1000 + b"\r\n\r\n")
        await writer.drain()
        self.assertIn(b" 431 ", await reader.readline())
        writer.close()
        await server.close()

        busy = HttpServer("127.0.0.1", 0, max_connections=0)
        await busy.start()
        reader, writer = await asyncio.open_connection("127.0.0.1", busy.port)
        self.assertIn(b" 503 ", await reader.readline())
        writer.close()
        await busy.close()


class PollerTest(unittest.IsolatedAsyncioTestCase):
    async def test_polls_signed_commands_and_reports_results(self) -> None:
        requests: list[dict] = []
        answers: list[object] = [
            {
                "commands": [
                    {"id": "cmd_1", "command": "pause", "args": {}},
                    {"id": "cmd_2", "command": "dance"},
                ]
            },
            503,
            None,
        ]

        def handler(request: httpx.Request) -> httpx.Response:
            verify_signed([SECRET], request.headers, request.content)
            self.assertEqual(len(request.headers["webhook-signature"].split()), 2)  # both secrets
            requests.append(json.loads(request.content))
            answer = answers.pop(0) if answers else None
            if answer is None:
                return httpx.Response(204)
            if isinstance(answer, int):
                return httpx.Response(answer)
            body = json.dumps(answer).encode()
            return httpx.Response(200, content=body, headers=signed_headers(SECRET, body))

        router = CommandRouter()
        paused = []
        router.register("pause", lambda command: paused.append(command.id))
        poller = CommandPoller(
            "https://backend.example/bot/poll",
            router,
            [SECRET, OTHER],
            bot="dj",
            session_id="msn_1",
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        self.assertEqual(await poller.poll_once(), 2)
        self.assertEqual(paused, ["cmd_1"])
        self.assertEqual(requests[0], {"bot": "dj", "session_id": "msn_1", "results": []})
        with self.assertRaises(httpx.HTTPStatusError):
            await poller.poll_once()  # 503: the results stay queued
        self.assertEqual(await poller.poll_once(), 0)
        expected = [
            {"id": "cmd_1", "ok": True, "result": None},
            {"id": "cmd_2", "ok": False, "error": {"code": "unknown_command", "message": "dance"}},
        ]
        self.assertEqual(requests[1]["results"], expected)
        self.assertEqual(requests[2]["results"], expected)
        await poller.close()

    async def test_unsigned_answer_is_ignored(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            body = json.dumps({"commands": [{"id": "cmd_9", "command": "leave"}]}).encode()
            return httpx.Response(200, content=body, headers=signed_headers(OTHER, body))

        router = CommandRouter()
        left = []
        router.register("leave", lambda command: left.append(1))
        poller = CommandPoller(
            "https://backend.example/poll",
            router,
            SECRET,
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        self.assertEqual(await poller.poll_once(), 0)
        self.assertEqual(left, [])
        await poller.close()


class PlayerCommandsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.dir.name, "music")
        os.makedirs(self.root)
        with open(os.path.join(self.root, "song.wav"), "wb") as handle:
            handle.write(b"RIFF")
        with open(os.path.join(self.dir.name, "secret.wav"), "wb") as handle:
            handle.write(b"RIFF")
        os.symlink(os.path.join(self.dir.name, "secret.wav"), os.path.join(self.root, "escape.wav"))
        self.player = Player()
        self.router = CommandRouter()
        register_player(self.router, self.player, policy=LocationPolicy(file_root=self.root))

    async def asyncTearDown(self) -> None:
        self.dir.cleanup()

    async def play(self, **args: object) -> tuple[dict, int]:
        # A fresh ID per command: the router answers a repeated ID from memory, and id(args)
        # can repeat once an earlier dict is freed.
        self.sent = getattr(self, "sent", 0) + 1
        return await self.router.run(Command(f"cmd_play_{self.sent}", "play", dict(args)))

    async def test_play_policy(self) -> None:
        answer, status = await self.play(url="https://[2606:4700::1]/song.mp3", title="Song")
        self.assertEqual(status, 200)
        self.assertEqual(answer["result"]["queue"][0]["title"], "Song")
        answer, status = await self.play(file="song.wav")
        self.assertEqual(status, 200)
        for args, code in (
            ({"url": "http://127.0.0.1:8080/admin"}, "forbidden"),
            ({"url": "http://[::1]/x.mp3"}, "forbidden"),
            ({"url": f"http://{SHARED}/x.mp3"}, "forbidden"),
            ({"url": "http://169.254.169.254/latest"}, "forbidden"),
            ({"url": "file:///etc/passwd"}, "invalid_args"),
            ({"url": "/etc/passwd"}, "invalid_args"),
            ({"url": "concat:a|b"}, "invalid_args"),
            ({"file": "../secret.wav"}, "forbidden"),
            ({"file": "/etc/passwd"}, "forbidden"),
            ({"file": "escape.wav"}, "forbidden"),
            ({"url": "https://[2606:4700::1]/a.mp3", "file": "song.wav"}, "invalid_args"),
            ({"url": "https://[2606:4700::1]/a.mp3", "loop": True}, "invalid_args"),
        ):
            answer, status = await self.play(**args)
            self.assertEqual(answer["error"]["code"], code, args)

    async def test_host_rules(self) -> None:
        async def resolve(host: str) -> list[str]:
            return {"cdn.example.com": ["2606:4700::1"], "intranet.example.com": ["10.0.0.5"]}[host]

        policy = LocationPolicy(allow_hosts=("example.com",), deny_hosts=("bad.example.com",))
        self.assertTrue(await policy.remote("https://cdn.example.com/a.mp3", resolve))
        from beam_network_sdk.media.bot.sources import LocationRefused

        for url in (
            "https://intranet.example.com/a.mp3",
            "https://bad.example.com/a",
            "https://other.org/a",
        ):
            with self.assertRaises(LocationRefused):
                await policy.remote(url, resolve)
        private_ok = LocationPolicy(allow_private=True)
        self.assertTrue(await private_ok.remote("http://10.0.0.5/a.mp3", resolve))

    async def test_controls_and_status(self) -> None:
        await self.play(url="https://[2606:4700::1]/a.mp3", title="A")
        answer, _ = await self.router.run(Command("p1", "pause", {}))
        self.assertTrue(answer["result"]["paused"])
        answer, _ = await self.router.run(Command("p2", "pause", {"paused": False}))
        self.assertFalse(answer["result"]["paused"])
        answer, _ = await self.router.run(Command("v1", "volume", {"volume": 0.5}))
        self.assertEqual(answer["result"]["volume"], 0.5)
        answer, status = await self.router.run(Command("v2", "volume", {"volume": 3}))
        self.assertEqual((answer["error"]["code"], status), ("invalid_args", 400))
        answer, _ = await self.router.run(Command("s1", "status", {}))
        self.assertEqual(set(answer["result"]), {"paused", "volume", "queue", "current"})

    async def test_say_and_leave(self) -> None:
        said, left = [], []

        async def say(text: str) -> None:
            said.append(text)

        register_say(self.router, say)
        register_leave(self.router, lambda: left.append(1))
        answer, _ = await self.router.run(Command("y1", "say", {"text": "hello"}))
        self.assertEqual(answer["result"], {"queued": True})
        answer, status = await self.router.run(Command("y2", "say", {"text": ""}))
        self.assertEqual(status, 400)
        answer, _ = await self.router.run(Command("l1", "leave", {}))
        self.assertEqual(answer["result"], {"leaving": True})
        await asyncio.sleep(0.15)
        self.assertEqual((said, left), (["hello"], [1]))


class ModeratorTest(unittest.IsolatedAsyncioTestCase):
    async def test_admin_bot_moderates_itself(self) -> None:
        bot = FakeParticipant(role="admin")
        bot.members = [{"participant_id": "p_7", "identity": "troll"}]
        moderator = Moderator(bot)  # type: ignore[arg-type]
        await moderator.mute("troll")
        await moderator.kick("p_7", "spam")
        self.assertEqual(bot.muted, [("p_7", None)])
        self.assertEqual(bot.kicked, [("p_7", "spam")])

    async def test_publish_bot_uses_a_second_admin_connection(self) -> None:
        bot = FakeParticipant(role="publish")
        admin = FakeParticipant(role="admin", participant_id="p_admin")
        admin.members = [{"participant_id": "p_7", "identity": "troll"}]
        configs = []

        async def connect(config):  # noqa: ANN001, ANN202
            configs.append(config)
            return admin

        async def admin_token() -> str:
            return "bmt1.admin"

        moderator = Moderator(bot, admin_token=admin_token, connect=connect)  # type: ignore[arg-type]
        await moderator.kick("troll")
        await moderator.mute("troll", "t_1")
        self.assertEqual(len(configs), 1)
        self.assertEqual((configs[0].audio_slots, configs[0].video_slots), (0, 0))
        self.assertEqual(admin.kicked, [("p_7", None)])
        self.assertEqual(admin.muted, [("p_7", "t_1")])
        router = CommandRouter()
        router.moderation(Moderator(bot))  # type: ignore[arg-type]
        answer, status = await router.run(Command("c0", "kick", {"participant": "troll"}))
        self.assertEqual((answer["error"]["code"], status), ("forbidden", 403))
        router = CommandRouter()
        router.moderation(moderator)
        answer, _ = await router.run(
            Command("c1", "kick", {"participant": "troll", "reason": "spam"})
        )
        self.assertEqual(answer["result"], {"kicked": True})
        self.assertEqual(admin.kicked[-1], ("p_7", "spam"))
        answer, status = await router.run(Command("c2", "kick", {"participant": "nobody"}))
        self.assertEqual((answer["error"]["code"], status), ("not_found", 404))


if __name__ == "__main__":
    unittest.main()

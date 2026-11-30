"""runtime brick: settings, token source, Bot lifecycle (alone with listeners, max duration),
health endpoint, command wiring, Beam action adapter."""

from __future__ import annotations

import _bot_kit_available  # noqa: F401  (first: skips on Python 3.10)

import asyncio
import base64
import json
import os
import tempfile
import unittest
from unittest import mock

import httpx
from media_bot_fakes import FakeParticipant

from beam_network_sdk.media.bot import runtime
from beam_network_sdk.media.bot.control import CommandRouter, sign_command
from beam_network_sdk.media.bot.runtime import (
    Bot,
    Settings,
    from_action_request,
    from_environment,
    participant_config,
    token_kind,
    token_source,
)
from beam_network_sdk.media.token import MediaTokenSigner, parse_token_unverified

SECRET = "whsec_" + base64.b64encode(b"c" * 32).decode()
SEED = bytes(range(32))
ENV = {
    "BEAM_MEDIA_DIRECTORY_URL": "https://directory.example",
    "BEAM_MEDIA_PROJECT_ID": "mprj_test",
    "BEAM_MEDIA_KEY_ID": "test-k1",
    "BEAM_MEDIA_SESSION_ID": "msn_test",
    "BEAM_MEDIA_SIGNING_KEY": SEED.hex(),
    "BEAM_BOT_IDENTITY": "dj",
    "BEAM_BOT_LISTEN": "ann,bob",
}


class SealKeySettingsTest(unittest.TestCase):
    def test_seal_key_picks_the_sealed_provider(self) -> None:
        from beam_network_sdk.media import CustomerKeyProvider, SealedKeyProvider

        env = {"BEAM_MEDIA_TOKEN": "bmt1.static", "BEAM_MEDIA_KEY_URL": "https://app.example/keys"}
        seal = {"BEAM_MEDIA_SEAL_KEY": base64.urlsafe_b64encode(SEED).rstrip(b"=").decode()}
        config = participant_config(from_environment({**ENV, **env, **seal}))
        self.assertIsInstance(config.key_provider, SealedKeyProvider)
        config = participant_config(from_environment({**ENV, **env}))
        self.assertIsInstance(config.key_provider, CustomerKeyProvider)
        # A secret: never from an action's config.
        action = from_action_request({"config": {"sealKey": seal["BEAM_MEDIA_SEAL_KEY"]}}, ENV)
        self.assertIsNone(action.secret("seal_key"))
        with self.assertRaisesRegex(ValueError, "BEAM_MEDIA_SEAL_KEY"):
            participant_config(from_environment({**ENV, **env, "BEAM_MEDIA_SEAL_KEY": "short"}))
        with self.assertRaisesRegex(ValueError, "needs BEAM_MEDIA_KEY_URL"):
            participant_config(from_environment({**ENV, "BEAM_MEDIA_TOKEN": "bmt1.static", **seal}))


class SettingsTest(unittest.IsolatedAsyncioTestCase):
    def test_environment_and_action_request(self) -> None:
        settings = from_environment(ENV)
        self.assertEqual(settings.listen, ["ann", "bob"])
        self.assertIn("signing_key", settings.secrets)
        self.assertNotIn("signing_key", settings.values)
        self.assertEqual(
            from_environment({"BEAM_BOT_DELIVERY_URL": "https://x"}).get("delivery_url"),
            "https://x",
        )
        request = {
            "config": {
                "listen": "all",
                "maxSeconds": 30,
                "signingKey": "ignored",
                "aloneSeconds": 5,
            },
            "secrets": {"BEAM_BOT_CONTROL_SECRET": f"{SECRET} {SECRET}"},
        }
        action = from_action_request(request, ENV)
        self.assertEqual(action.listen, "all")
        self.assertEqual(action.number("max_seconds", 0), 30)
        self.assertEqual(action.number("alone_seconds", 0), 5)
        self.assertEqual(action.secret_list("control_secret"), [SECRET, SECRET])
        with self.assertRaises(SystemExit):
            Settings().require("directory_url")

    async def test_minted_token_is_a_bot(self) -> None:
        token = await token_source(from_environment(ENV), tracks=["music"])()
        claims = parse_token_unverified(token)
        self.assertEqual((claims.kind, claims.identity, claims.tracks), ("bot", "dj", ("music",)))
        self.assertEqual(token_kind(token), "bot")
        self.assertEqual(token_kind("not a token"), "human")
        human = await token_source(from_environment({**ENV, "BEAM_BOT_KIND": "human"}))()
        self.assertIsNone(parse_token_unverified(human).kind)  # no claim: nodes before S63
        with self.assertRaises(SystemExit):
            await token_source(from_environment({**ENV, "BEAM_BOT_KIND": "robot"}))()
        static = await token_source(Settings({"token": "bmt1.static"}))()
        self.assertEqual(static, "bmt1.static")
        with self.assertRaises(SystemExit):
            token_source(Settings())


class BotTest(unittest.IsolatedAsyncioTestCase):
    async def start(self, settings: Settings, **kwargs) -> tuple[Bot, FakeParticipant, list]:  # noqa: ANN003
        participant = FakeParticipant()
        configs = []

        async def connect(config):  # noqa: ANN001, ANN202
            configs.append(config)
            return participant

        bot = Bot(settings, connect=connect, handle_signals=False, **kwargs)
        await bot.start()
        return bot, participant, configs

    async def test_slots_from_listen_and_token_kind(self) -> None:
        bot, _, configs = await self.start(from_environment(ENV))
        self.assertEqual((configs[0].audio_slots, configs[0].video_slots), (2, 0))
        await bot.close()
        bot, _, configs = await self.start(from_environment({**ENV, "BEAM_BOT_LISTEN": ""}))
        self.assertEqual((bot.kind, configs[0].audio_slots), ("bot", 32))  # minted: kind bot
        await bot.close()
        human = MediaTokenSigner(project_id="mprj_test", key_id="test-k1", private_key=SEED).mint(
            session="msn_test", role="publish", identity="dj"
        )
        bot, _, configs = await self.start(
            Settings({"directory_url": "https://d.example", "token": human.token})
        )
        self.assertEqual((bot.kind, configs[0].audio_slots), ("human", 32))
        await bot.close()
        bot, _, configs = await self.start(from_environment(ENV), receive_audio=False)
        self.assertEqual(configs[0].audio_slots, 0)
        await bot.close()

    async def test_video_slots_come_out_of_the_same_32(self) -> None:
        env = {**ENV, "BEAM_BOT_LISTEN": "all"}
        bot, _, configs = await self.start(from_environment(env), video_slots=3)
        self.assertEqual((configs[0].audio_slots, configs[0].video_slots), (29, 3))
        self.assertTrue(configs[0].decode_video)
        await bot.close()
        bot, _, configs = await self.start(from_environment(env))
        self.assertEqual((configs[0].audio_slots, configs[0].video_slots), (32, 0))
        self.assertFalse(configs[0].decode_video)
        await bot.close()

    async def test_leaves_when_alone_counting_listeners(self) -> None:
        now = [100.0]
        bot, participant, _ = await self.start(
            from_environment({**ENV, "BEAM_BOT_ALONE_SECONDS": "60"}), clock=lambda: now[0]
        )
        participant.members = [{"participant_id": "p_2", "identity": "ann"}]
        self.assertIsNone(bot.check())
        participant.members = [{"participant_id": "p_3", "identity": "other-bot", "kind": "bot"}]
        self.assertIsNone(bot.check())  # alone from now on (another bot does not count)
        now[0] += 59
        participant.emit("listener_count", 3)  # subscribe-only humans of a stage
        now[0] += 30
        self.assertIsNone(bot.check())
        participant.emit("listener_count", 0)
        self.assertIsNone(bot.check())
        now[0] += 61
        self.assertEqual(bot.check(), "alone")
        await bot.close()

    async def test_a_human_listener_bot_does_not_count_itself(self) -> None:
        human = MediaTokenSigner(project_id="mprj_test", key_id="test-k1", private_key=SEED).mint(
            session="msn_test", role="subscribe", identity="scribe"
        )
        bot, participant, _ = await self.start(
            Settings({"directory_url": "https://d.example", "token": human.token}), role="subscribe"
        )
        participant.me["role"] = "subscribe"
        participant.emit("listener_count", 1)
        self.assertEqual(bot.humans_present(), 0)
        bot.kind = "bot"  # a bot is always announced, never a listener
        self.assertEqual(bot.humans_present(), 1)
        await bot.close()

    async def test_max_duration(self) -> None:
        now = [0.0]
        bot, _, _ = await self.start(from_environment(ENV), max_seconds=10, clock=lambda: now[0])
        now[0] = 11
        self.assertEqual(bot.check(), "max_duration")
        await bot.close()

    async def test_stop_reason_and_cleanup_order(self) -> None:
        bot, participant, _ = await self.start(from_environment(ENV))
        order: list[str] = []
        bot.on_stop(lambda: order.append("first"))

        async def second() -> None:
            order.append("second")

        bot.on_stop(second)
        participant.emit("disconnected", RuntimeError("kicked"))
        self.assertEqual(await asyncio.wait_for(bot.wait(), 1), "disconnected")
        await bot.close()
        self.assertEqual(order, ["second", "first"])
        self.assertTrue(participant.closed)
        self.assertEqual(bot.state, "stopped")

    async def test_health_and_command_endpoint(self) -> None:
        settings = from_environment(
            {
                **ENV,
                "BEAM_BOT_HEALTH_ADDR": "127.0.0.1:0",
                "BEAM_BOT_CONTROL_ADDR": "127.0.0.1:0",
                "BEAM_BOT_CONTROL_SECRET": SECRET,
            }
        )
        bot, _, _ = await self.start(settings)
        router = CommandRouter()
        self.assertEqual(await bot.serve_commands(router), ["push"])
        self.assertIn("leave", router.names)
        self.assertIn("kick", router.names)
        assert bot.http is not None and bot.control_http is not None
        health_url = f"http://127.0.0.1:{bot.http.port}/healthz"
        async with httpx.AsyncClient() as client:
            health = await client.get(health_url)
            self.assertEqual(health.status_code, 200)
            self.assertEqual(
                set(health.json()), {"state", "uptime_ms", "participants"}
            )  # no session id
            headers, body = sign_command(SECRET, "leave")
            left = await client.post(
                f"http://127.0.0.1:{bot.control_http.port}/commands", content=body, headers=headers
            )
            self.assertEqual(left.json()["result"], {"leaving": True})
            self.assertEqual(await asyncio.wait_for(bot.wait(), 1), "command")
            stopping = (await client.get(health_url)).json()
            self.assertEqual((stopping["state"], stopping["reason"]), ("leaving", "command"))
        await bot.close()

    async def test_commands_need_a_secret(self) -> None:
        bot, _, _ = await self.start(
            from_environment({**ENV, "BEAM_BOT_CONTROL_ADDR": "127.0.0.1:0"})
        )
        with self.assertRaises(SystemExit):
            await bot.serve_commands(CommandRouter())
        await bot.close()


class ActionTest(unittest.TestCase):
    def test_action_mode_writes_outputs_and_result(self) -> None:
        with tempfile.TemporaryDirectory() as workspace:
            request = os.path.join(workspace, "request.json")
            result = os.path.join(workspace, "result.json")
            with open(request, "w") as handle:
                json.dump({"config": {"maxSeconds": 5}, "secrets": {}}, handle)

            async def main(settings: Settings):  # noqa: ANN202
                return {"transcript": b"hello\n"}, {"seconds": settings.number("max_seconds", 0)}

            env = {"BEAM_ACTION_REQUEST": request, "BEAM_ACTION_RESULT": result}
            with (
                mock.patch.dict(os.environ, env),
                mock.patch.object(runtime, "WORKSPACE", workspace),
                mock.patch.object(runtime, "configure_logging"),
            ):
                runtime.run(main)
            with open(result) as handle:
                self.assertEqual(json.load(handle), {"ok": True, "result": {"seconds": 5.0}})
            with open(os.path.join(workspace, "outputs", "transcript"), "rb") as handle:
                self.assertEqual(handle.read(), b"hello\n")


if __name__ == "__main__":
    unittest.main()

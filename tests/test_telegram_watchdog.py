"""Offline regression tests for Telegram watchdog and reconnect resilience."""

import asyncio
import importlib.util
import sys
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch


class _FakeClient:
    UPDATES_WATCHDOG_INTERVAL = 900

    def __init__(self):
        self.updates_watchdog_event = asyncio.Event()
        self.last_update_time = datetime.now() - timedelta(hours=1)
        self.skip_updates = False
        self.no_updates = False
        self.is_initialized = False
        self.connect_handler = None
        self.session = SimpleNamespace(dc_id=5, is_media=False, is_cdn=False, _must_stay_stopped=False)
        self.me = SimpleNamespace(username="test_bot", is_premium=False)
        self.invoke = AsyncMock(return_value="state")
        self.recover_gaps = AsyncMock()
        self.start = AsyncMock()
        self.stop = AsyncMock()

    async def updates_watchdog(self):
        raise AssertionError("original unguarded watchdog should have been replaced")


class TelegramWatchdogTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.config = SimpleNamespace(
            BOT_TOKEN="123:test-only",
            TELEGRAM_API=123,
            TELEGRAM_HASH="test-only",
            TG_PROXY={},
            USER_SESSION_STRING="test-only",
        )
        self.client = _FakeClient()
        self.client_factory = Mock(return_value=self.client)
        self.logger = Mock()
        self.get_state = Mock(return_value="GetState()")

        bot = ModuleType("bot")
        bot.LOGGER = self.logger
        config = ModuleType("bot.core.config_manager")
        config.Config = self.config
        pyrogram = ModuleType("pyrogram")
        pyrogram.Client = self.client_factory
        pyrogram.enums = SimpleNamespace(ParseMode=SimpleNamespace(HTML="html"))
        pyrogram.raw = SimpleNamespace(
            functions=SimpleNamespace(updates=SimpleNamespace(GetState=self.get_state))
        )
        types = ModuleType("pyrogram.types")
        types.LinkPreviewOptions = Mock()

        path = Path(__file__).resolve().parents[1] / "bot/core/telegram_manager.py"
        spec = importlib.util.spec_from_file_location("bot.core.telegram_manager", path)
        module = importlib.util.module_from_spec(spec)
        with patch.dict(
            sys.modules,
            {
                "bot": bot,
                "bot.core.config_manager": config,
                "pyrogram": pyrogram,
                "pyrogram.types": types,
            },
        ):
            spec.loader.exec_module(module)
        self.module = module
        self.manager = module.TgClient
        self.manager.WATCHDOG_INTERVAL = 0.01
        self.manager.WATCHDOG_MAX_FAILURES = 3
        self.manager.RECONNECT_WAKE_DELAY = 0.01
        self.manager.RESTART_RETRIES = 2
        self.manager.RESTART_RETRY_DELAY = 0.01
        self.module._get_state_query = self.get_state

    async def asyncTearDown(self):
        for task in list(self.manager._background_tasks):
            if not task.done():
                task.cancel()
        if self.manager._background_tasks:
            await asyncio.gather(*self.manager._background_tasks, return_exceptions=True)
        self.manager._background_tasks.clear()
        self.manager._reconnect_wake_tasks.clear()

    async def test_watchdog_survives_transient_timeout_and_recovers(self):
        calls = 0

        async def flaky_invoke(query):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TimeoutError("transient blip")
            return "ok"

        self.client.invoke = AsyncMock(side_effect=flaky_invoke)
        self.manager._install_resilience_guards(self.client, "bot", fatal_on_failure=True)

        task = asyncio.create_task(self.client.updates_watchdog())
        await asyncio.sleep(0.05)
        self.client.updates_watchdog_event.set()
        await asyncio.wait_for(task, timeout=1)

        self.assertGreaterEqual(self.client.invoke.await_count, 2)
        self.client.recover_gaps.assert_awaited()
        self.client.stop.assert_not_awaited()
        self.logger.warning.assert_called_once()

    async def test_watchdog_restarts_client_after_consecutive_failures(self):
        self.client.invoke = AsyncMock(side_effect=TimeoutError("still down"))
        self.manager._install_resilience_guards(self.client, "bot", fatal_on_failure=False)

        task = asyncio.create_task(self.client.updates_watchdog())
        await asyncio.wait_for(task, timeout=1)
        await asyncio.sleep(0.05)

        self.assertEqual(self.client.invoke.await_count, 3)
        self.client.stop.assert_awaited_once_with(clear_handlers=False)
        self.client.start.assert_awaited_once()

    async def test_watchdog_restarts_immediately_when_session_permanently_stopped(self):
        self.client.last_update_time = datetime.now()
        self.client.session._must_stay_stopped = True
        self.manager._install_resilience_guards(self.client, "bot", fatal_on_failure=False)

        task = asyncio.create_task(self.client.updates_watchdog())
        await asyncio.wait_for(task, timeout=1)
        await asyncio.sleep(0.05)

        self.client.stop.assert_awaited_once_with(clear_handlers=False)
        self.client.start.assert_awaited_once()

    async def test_bot_restart_exits_process_if_all_retries_fail(self):
        self.client.start = AsyncMock(side_effect=OSError("network unreachable"))
        with patch.object(self.module, "_exit") as mock_exit:
            recovered = await self.manager._restart_client(
                self.client, "bot", fatal_on_failure=True
            )
            self.assertFalse(recovered)
            self.assertEqual(self.client.start.await_count, 2)
            mock_exit.assert_called_once_with(1)

    async def test_reconnect_handler_refreshes_updates_only_for_initialized_main_session(self):
        self.manager._install_resilience_guards(self.client, "bot", fatal_on_failure=True)

        # Initial connect before initialize() must not trigger duplicate GetState
        await self.client.connect_handler(self.client, self.client.session)
        await asyncio.sleep(0.03)
        self.client.invoke.assert_not_awaited()

        # Media session reconnect must not trigger GetState
        self.client.is_initialized = True
        media_session = SimpleNamespace(dc_id=5, is_media=True, is_cdn=False)
        await self.client.connect_handler(self.client, media_session)
        await asyncio.sleep(0.03)
        self.client.invoke.assert_not_awaited()

        # Main session reconnect after initialize() must refresh updates stream
        await self.client.connect_handler(self.client, self.client.session)
        await asyncio.sleep(0.05)
        self.client.invoke.assert_awaited_once_with("GetState()")
        self.client.recover_gaps.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()

from asyncio import CancelledError, Lock, create_task, current_task, sleep, wait_for
from datetime import datetime, timedelta
from os import _exit
from types import MethodType

from pyrogram import Client, enums
from pyrogram.types import LinkPreviewOptions

from .. import LOGGER
from .config_manager import Config


def _get_state_query():
    from pyrogram import raw

    return raw.functions.updates.GetState()


class TgClient:
    _lock = Lock()
    _background_tasks = set()
    _reconnect_wake_tasks = {}
    WATCHDOG_INTERVAL = 300
    WATCHDOG_MAX_FAILURES = 3
    RECONNECT_WAKE_DELAY = 2
    RESTART_RETRIES = 3
    RESTART_RETRY_DELAY = 5
    bot = None
    user = None
    NAME = ""
    ID = 0
    IS_PREMIUM_USER = False
    MAX_SPLIT_SIZE = 2097152000

    @classmethod
    def _track_task(cls, task):
        cls._background_tasks.add(task)
        task.add_done_callback(cls._background_tasks.discard)
        return task

    @classmethod
    def _is_session_dead(cls, client):
        session = getattr(client, "session", None)
        return bool(
            session is not None and getattr(session, "_must_stay_stopped", False)
        )

    @classmethod
    async def _restart_client(cls, client, label, fatal_on_failure=False):
        async with cls._lock:
            try:
                await client.stop(clear_handlers=False)
            except ConnectionError:
                pass
            except Exception as err:
                LOGGER.warning(
                    f"[{label}] Error while stopping client before restart: {err}"
                )

            for attempt in range(1, cls.RESTART_RETRIES + 1):
                try:
                    await client.start()
                    LOGGER.info(
                        f"[{label}] Telegram client restarted successfully (attempt {attempt})"
                    )
                    return True
                except CancelledError:
                    raise
                except Exception as err:
                    LOGGER.error(
                        f"[{label}] Telegram client restart attempt {attempt}/{cls.RESTART_RETRIES} failed: {err}"
                    )
                    if attempt < cls.RESTART_RETRIES:
                        await sleep(cls.RESTART_RETRY_DELAY)

            if fatal_on_failure:
                LOGGER.critical(
                    f"[{label}] Telegram client failed to recover after {cls.RESTART_RETRIES} attempts; exiting for container restart"
                )
                _exit(1)
            return False

    @classmethod
    async def _wake_updates_after_reconnect(cls, client, label):
        try:
            await sleep(cls.RECONNECT_WAKE_DELAY)
            if not getattr(client, "is_initialized", False) or getattr(
                client, "no_updates", False
            ):
                return
            await client.invoke(_get_state_query())
            if not getattr(client, "skip_updates", False) and callable(
                getattr(client, "recover_gaps", None)
            ):
                await client.recover_gaps()
            LOGGER.info(f"[{label}] Updates stream refreshed after reconnect")
        except CancelledError:
            raise
        except Exception as err:
            LOGGER.warning(f"[{label}] Post-reconnect GetState failed: {err}")
        finally:
            if cls._reconnect_wake_tasks.get(label) is current_task():
                cls._reconnect_wake_tasks.pop(label, None)

    @classmethod
    def _install_resilience_guards(cls, client, label, fatal_on_failure=False):
        if not callable(getattr(client, "invoke", None)):
            return

        if hasattr(client, "updates_watchdog"):
            async def resilient_updates_watchdog(self):
                interval = min(
                    getattr(self, "UPDATES_WATCHDOG_INTERVAL", cls.WATCHDOG_INTERVAL),
                    cls.WATCHDOG_INTERVAL,
                )
                consecutive_failures = 0

                while True:
                    try:
                        await wait_for(self.updates_watchdog_event.wait(), interval)
                    except TimeoutError:
                        pass
                    else:
                        break

                    session_dead = cls._is_session_dead(self)
                    if not session_dead and datetime.now() - self.last_update_time <= timedelta(
                        seconds=interval
                    ):
                        consecutive_failures = 0
                        continue

                    try:
                        if session_dead:
                            raise ConnectionError("Telegram session permanently stopped")
                        await self.invoke(_get_state_query())
                        if not getattr(self, "skip_updates", False) and callable(
                            getattr(self, "recover_gaps", None)
                        ):
                            await self.recover_gaps()
                        consecutive_failures = 0
                    except CancelledError:
                        raise
                    except Exception as err:
                        consecutive_failures += 1
                        session_dead = session_dead or cls._is_session_dead(self)
                        LOGGER.warning(
                            f"[{label}] updates_watchdog failed ({consecutive_failures}/{cls.WATCHDOG_MAX_FAILURES}, session_dead={session_dead}): {err}"
                        )
                        if (
                            session_dead
                            or consecutive_failures >= cls.WATCHDOG_MAX_FAILURES
                        ):
                            LOGGER.error(
                                f"[{label}] Telegram session unhealthy; scheduling client restart"
                            )
                            cls._track_task(
                                create_task(
                                    cls._restart_client(
                                        self, label, fatal_on_failure=fatal_on_failure
                                    )
                                )
                            )
                            return

            client.updates_watchdog = MethodType(resilient_updates_watchdog, client)

        if hasattr(client, "connect_handler"):
            existing_connect_handler = client.connect_handler

            async def on_session_connect(connected_client, session):
                if callable(existing_connect_handler):
                    await existing_connect_handler(connected_client, session)

                if (
                    getattr(connected_client, "is_initialized", False)
                    and not getattr(connected_client, "no_updates", False)
                    and session is getattr(connected_client, "session", None)
                    and not getattr(session, "is_media", False)
                    and not getattr(session, "is_cdn", False)
                ):
                    dc_id = getattr(session, "dc_id", "?")
                    LOGGER.info(
                        f"[{label}] Main Telegram session reconnected (DC{dc_id}); refreshing updates stream"
                    )
                    pending = cls._reconnect_wake_tasks.get(label)
                    if pending is None or pending.done():
                        task = cls._track_task(
                            create_task(
                                cls._wake_updates_after_reconnect(
                                    connected_client, label
                                )
                            )
                        )
                        cls._reconnect_wake_tasks[label] = task

            client.connect_handler = on_session_connect

    @classmethod
    async def start_bot(cls):
        LOGGER.info("Creating client from BOT_TOKEN")
        cls.ID = Config.BOT_TOKEN.split(":", 1)[0]
        cls.bot = Client(
            cls.ID,
            Config.TELEGRAM_API,
            Config.TELEGRAM_HASH,
            proxy=Config.TG_PROXY or None,
            bot_token=Config.BOT_TOKEN,
            workdir="/app",
            parse_mode=enums.ParseMode.HTML,
            max_concurrent_transmissions=10,
            max_message_cache_size=15000,
            max_topic_cache_size=15000,
            sleep_threshold=0,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
        cls._install_resilience_guards(cls.bot, "bot", fatal_on_failure=True)
        await cls.bot.start()
        cls.NAME = cls.bot.me.username

    @classmethod
    async def start_user(cls):
        if Config.USER_SESSION_STRING:
            LOGGER.info("Creating client from USER_SESSION_STRING")
            try:
                cls.user = Client(
                    "user",
                    Config.TELEGRAM_API,
                    Config.TELEGRAM_HASH,
                    proxy=Config.TG_PROXY or None,
                    session_string=Config.USER_SESSION_STRING,
                    workdir="/app",
                    parse_mode=enums.ParseMode.HTML,
                    sleep_threshold=60,
                    max_concurrent_transmissions=10,
                    max_message_cache_size=15000,
                    max_topic_cache_size=15000,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
                cls._install_resilience_guards(cls.user, "user", fatal_on_failure=False)
                await cls.user.start()
                cls.IS_PREMIUM_USER = cls.user.me.is_premium
                if cls.IS_PREMIUM_USER:
                    cls.MAX_SPLIT_SIZE = 4194304000
            except Exception as e:
                LOGGER.error(f"Failed to start client from USER_SESSION_STRING. {e}")
                cls.IS_PREMIUM_USER = False
                cls.user = None

    @classmethod
    async def stop(cls):
        async with cls._lock:
            for task in list(cls._reconnect_wake_tasks.values()):
                if not task.done():
                    task.cancel()
            cls._reconnect_wake_tasks.clear()
            if cls.bot:
                await cls.bot.stop()
            if cls.user:
                await cls.user.stop()
            LOGGER.info("Client(s) stopped")

    @classmethod
    async def reload(cls):
        async with cls._lock:
            await cls.bot.restart()
            if cls.user:
                await cls.user.restart()
            LOGGER.info("Client(s) restarted")

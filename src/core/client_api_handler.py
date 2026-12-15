import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from telethon import TelegramClient, functions
from telethon.errors import RPCError
from telethon.sessions import StringSession

import src.core.utils as core_utils
import src.stats.utils as stats_utils
from src.config.paths import CHAT_AUDIO_DIR_PATH, CHAT_GIFS_DIR_PATH, CHAT_IMAGES_DIR_PATH, CHAT_VIDEO_NOTES_DIR_PATH, CHAT_VIDEOS_DIR_PATH
from src.config.settings import API_HASH, API_ID, BOT_ID, CHAT_ID, SESSION
from src.models.data.topics import GENERAL_THREAD_ID, extract_thread_id

log = logging.getLogger(__name__)


class ClientAPIHandler:
    def __init__(self, db):
        log.info("Initialize telethon client API")
        self.db = db
        self.client = TelegramClient(StringSession(SESSION), api_id=API_ID, api_hash=API_HASH)
        self.create_dirs()

    def create_dirs(self):
        paths = [CHAT_IMAGES_DIR_PATH, CHAT_VIDEOS_DIR_PATH, CHAT_VIDEO_NOTES_DIR_PATH, CHAT_GIFS_DIR_PATH, CHAT_AUDIO_DIR_PATH]
        for path in paths:
            core_utils.create_dir(path)

    def get_chat_history(self, days: int = 1) -> object:
        """
        days - number of past days of chat messages that will get updated
        :rtype: object
        """

        async def helper():
            chat_history = []
            message_types = []
            count = 0
            offset_dt = datetime.now(tz=UTC) - timedelta(days=days)
            offset_timestamp = offset_dt.timestamp()
            async with self.client:
                async for msg in self.client.iter_messages(CHAT_ID, offset_date=offset_timestamp, reverse=True):
                    # for msg in self.client.iter_messages(CHAT_ID, offset_date=date, reverse=True):
                    if msg is None:
                        break
                    if count % 10000 == 0:
                        if hasattr(msg.sender, "first_name") and hasattr(msg.sender, "last_name") and hasattr(msg.sender, "username"):
                            log.info(
                                f"{msg.date}, {msg.id}, ':', {msg.sender.first_name}, {msg.sender.last_name}, {msg.sender.username}, {msg.sender_id}, ':', {msg.text}"
                            )
                        else:
                            log.info(f"{msg.id}, {msg.text}")

                    message_type = core_utils.get_message_type(msg)
                    await core_utils.download_media(msg, message_type)

                    message_types.append(message_type)
                    chat_history.append(msg)
                    count += 1
            return chat_history, message_types

        with self.client:
            chat_history = self.client.loop.run_until_complete(helper())
            return chat_history

    def get_reactions(self, message_ids: list) -> dict:
        """Get all reactions from given message_ids. Used when a message has over 3 reactions, as recent reactions in the chat_history have only 3 last reactions.
        :param message_ids: a list of message ids
        :return:
        """

        async def helper():
            async with self.client:
                message_reactions = {}
                for message_id in message_ids:
                    message_reactions[message_id] = await self.client(
                        functions.messages.GetMessageReactionsListRequest(peer=CHAT_ID, id=message_id, limit=100)
                    )
                return message_reactions

        with self.client:
            return self.client.loop.run_until_complete(helper())

    def get_chat_users(self):
        with self.client:
            # channel = self.client(ResolveUsernameRequest('channel_name'))
            for _user in self.client.iter_participants(CHAT_ID):
                print(_user)

    def delete_messages(self, message_ids: list):
        """Be carefull here, you could delete someone's messages forever if you are not sure about the bot_id!"""

        if not stats_utils.check_bot_messages(message_ids, BOT_ID, self.db):
            log.info("Not all messages set for deletion belong to a bot, deletion stopped!")
            return
        log.info("All message ids correspond to bot messages. Proceeding with deletion.")

        async def helper():
            async with self.client:
                await self.client.delete_messages(entity=CHAT_ID, message_ids=message_ids)

        with self.client:
            return self.client.loop.run_until_complete(helper())

    def get_forum_topics(self) -> list[dict]:
        """Fetch all forum topics for CHAT_ID via Telegram's GetForumTopicsRequest."""

        async def helper():
            topics_by_id: dict[int, dict] = {}
            offset_date = None
            offset_id = 0
            offset_topic = 0

            async with self.client:
                while True:
                    try:
                        response = await self.client(
                            functions.messages.GetForumTopicsRequest(
                                peer=CHAT_ID,
                                offset_date=offset_date,
                                offset_id=offset_id,
                                offset_topic=offset_topic,
                                limit=100,
                            )
                        )
                    except RPCError as exc:
                        log.warning(f"Failed to fetch forum topics for chat {CHAT_ID}: {exc}")
                        return []

                    batch = getattr(response, "topics", None) or []
                    if not batch:
                        break

                    for topic in batch:
                        title = getattr(topic, "title", None)
                        topic_id = getattr(topic, "id", None)
                        if topic_id is None or title is None:
                            continue
                        tid = int(topic_id)
                        topics_by_id[tid] = {
                            "thread_id": tid,
                            "title": str(title),
                            "created_at": getattr(topic, "date", None),
                            "is_general": tid == GENERAL_THREAD_ID,
                        }

                    if len(batch) < 100:
                        break

                    last = batch[-1]
                    next_date = getattr(last, "date", None)
                    next_id = getattr(last, "top_message", 0) or 0
                    next_topic = int(getattr(last, "id", 0) or 0)
                    if (next_date, next_id, next_topic) == (offset_date, offset_id, offset_topic):
                        break
                    offset_date, offset_id, offset_topic = next_date, next_id, next_topic

            return list(topics_by_id.values())

        with self.client:
            return self.client.loop.run_until_complete(helper())

    def get_message_thread_ids(
        self,
        days: int | None = None,
        *,
        since: datetime | None = None,
        batch_size: int = 1000,
        on_batch: Callable[[list[tuple[int | None, int]]], None] | None = None,
    ) -> list[tuple[int | None, int]]:
        """Scan messages without media/reaction downloads and return or stream (thread_id, message_id) tuples."""
        effective_batch_size = max(1, int(batch_size))

        async def helper():
            updates: list[tuple[int | None, int]] = []
            batch: list[tuple[int | None, int]] = []
            kwargs: dict = {"reverse": True}

            if days is not None:
                offset_dt = datetime.now(tz=UTC) - timedelta(days=days)
                kwargs["offset_date"] = offset_dt.timestamp()
            elif since is not None:
                offset_dt = since.astimezone(UTC) if since.tzinfo is not None else since.replace(tzinfo=UTC)
                kwargs["offset_date"] = offset_dt.timestamp()

            scanned = 0
            async with self.client:
                async for msg in self.client.iter_messages(CHAT_ID, **kwargs):
                    if msg is None:
                        continue
                    scanned += 1
                    if scanned % 10000 == 0:
                        log.info(f"Topic backfill scanned {scanned} messages (latest id={msg.id}, date={msg.date}).")

                    item = (extract_thread_id(msg), int(msg.id))
                    if on_batch is not None:
                        batch.append(item)
                        if len(batch) >= effective_batch_size:
                            on_batch(batch)
                            batch = []
                    else:
                        updates.append(item)

            if on_batch is not None and batch:
                on_batch(batch)
            return updates

        with self.client:
            return self.client.loop.run_until_complete(helper())

import logging
import os
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

import src.core.utils as core_utils
import src.stats.utils as stats_utils
from src.config.constants import BACKFILL_TOPICS_BUFFER_DAYS, BOT_MESSAGE_RETENION_IN_MINUTES, EXCLUDED_USER_IDS, TIMEZONE
from src.config.enums import DBSaveMode, MessageType, OCRStatus, Table
from src.config.paths import TEMP_DIR, USERS_PATH
from src.config.settings import BOT_ID
from src.core.client_api_handler import ClientAPIHandler
from src.models.data.schemas import (
    ChatMessageRow,
    chat_history_schema,
    cleaned_chat_history_schema,
    commands_usage_schema,
    reactions_schema,
    topics_schema,
    users_schema,
)
from src.models.data.topics import extract_thread_id, get_topics_cutoff_timestamp
from src.models.db.db import DB
from src.stats.ocr import OCR, init_ocr_worker, ocr_message_worker

pd.set_option("display.max_columns", None)
pd.set_option("display.max_rows", None)
pd.set_option("display.width", 1000)
pd.options.mode.chained_assignment = None

log = logging.getLogger(__name__)


class ChatETL:
    """Core chat downloader and data processor."""

    def __init__(self):
        self.db = DB()
        self.client_api_handler = ClientAPIHandler(self.db)

    def update(
        self,
        days: int,
        bulk_ocr: bool = False,
        ocr_workers: int = 2,
        ocr_batch_size: int = 100,
        ocr_limit: int | None = None,
        retry_statuses: tuple[str, ...] = (),
    ):
        log.info(f"Running chat ETL for the past: {days} days")

        # ETL
        self.sync_topics()
        latest_chat_history = self.download_chat_history(days)
        self.extract_users()
        cleaned_chat_history_df = self.clean_chat_history(latest_chat_history)
        self.generate_reactions_df(cleaned_chat_history_df)

        if bulk_ocr:
            self.perform_bulk_ocr(
                batch_size=ocr_batch_size,
                workers=ocr_workers,
                limit=ocr_limit,
                retry_statuses=retry_statuses,
            )

        # Validate
        self.validate_data()

        # Cleanup
        # self.delete_bot_messages() # with the introduction of topici, this is not needed
        self.cleanup_temp_dir()

    def sync_topics(self) -> pd.DataFrame:
        """Fetch Telegram forum topics and refresh the topics table."""
        topics_list = self.client_api_handler.get_forum_topics()
        if not topics_list:
            log.info("No forum topics fetched; keeping existing topics table intact.")
            return pd.DataFrame()

        topics_df = pd.DataFrame(topics_list)
        topics_df["created_at"] = (
            pd.to_datetime(topics_df["created_at"], utc=True).dt.tz_convert(TIMEZONE).astype(f"datetime64[ns, {TIMEZONE}]")
        )
        topics_df["is_general"] = topics_df["is_general"].fillna(False).astype(bool)
        stats_utils.validate_schema(topics_df, topics_schema)

        self.db.save_dataframe(topics_df, Table.TOPICS, mode=DBSaveMode.REPLACE)
        log.info(f"Synced {len(topics_df)} forum topics.")
        return topics_df

    @staticmethod
    def _resolve_backfill_since(
        topics_df: pd.DataFrame | None,
        days: int | None,
        full_history: bool,
    ) -> datetime | None:
        """Compute the earliest UTC timestamp to scan when auto-bounding topic backfill."""
        if days is not None or full_history:
            return None
        earliest_topic_ts = get_topics_cutoff_timestamp(None, topics_df)
        if earliest_topic_ts is None:
            return None
        return (earliest_topic_ts - timedelta(days=BACKFILL_TOPICS_BUFFER_DAYS)).tz_convert(UTC).to_pydatetime()

    def backfill_topics(self, days: int | None = None, batch_size: int = 1000, full_history: bool = False) -> int:
        """Sync forum topics and backfill changed thread_ids on existing messages."""
        topics_df = self.sync_topics()
        since = self._resolve_backfill_since(topics_df, days, full_history)
        if days is not None:
            log.info(f"Starting topic backfill for the past {days} days.")
        elif since is not None:
            log.info(f"Starting topic backfill from {since.isoformat()} (earliest topic minus {BACKFILL_TOPICS_BUFFER_DAYS}d).")
        else:
            log.info("Starting full-history topic backfill.")

        scanned_count = 0
        threaded_count = 0
        updated_count = 0
        streamed = False

        def _handle_batch(batch: list[tuple[int | None, int]]) -> None:
            nonlocal scanned_count, threaded_count, updated_count, streamed
            streamed = True
            scanned_count += len(batch)
            threaded_count += sum(1 for tid, _ in batch if tid is not None)
            updated_count += self.db.update_thread_ids(batch)

        returned_updates = self.client_api_handler.get_message_thread_ids(
            days=days,
            since=since,
            batch_size=batch_size,
            on_batch=_handle_batch,
        )
        if not streamed and returned_updates:
            effective_batch_size = max(1, int(batch_size))
            for start in range(0, len(returned_updates), effective_batch_size):
                _handle_batch(returned_updates[start : start + effective_batch_size])

        if scanned_count == 0:
            log.info("No messages found during topic backfill.")
            return 0

        log.info(
            f"Topic backfill scanned {scanned_count} messages ({threaded_count} with thread_id) "
            f"and updated {updated_count} changed rows."
        )
        return updated_count

    def download_chat_history(self, days):
        latest_messages, message_types = self.client_api_handler.get_chat_history(days)
        data = []

        malformed_count = 0
        ocr_count = 0
        message_ids_for_reaction_api_update = [message.id for message in latest_messages if self.count_reactions(message) > 3]
        message_reactions = (
            self.client_api_handler.get_reactions(message_ids_for_reaction_api_update) if message_ids_for_reaction_api_update else {}
        )
        log.info(f"Additional {len(message_ids_for_reaction_api_update)} messages pulled with more detailed reactions.")

        image_msg_ids = [
            int(msg.id)
            for msg, msg_type in zip(latest_messages, message_types, strict=False)
            if msg is not None and msg.sender is not None and msg_type == MessageType.IMAGE
        ]
        existing_ocr_statuses = self.db.get_ocr_statuses_for_ids(image_msg_ids) if image_msg_ids else {}

        for message, message_type in zip(latest_messages, message_types, strict=False):
            reaction_emojis, reaction_user_ids = [], []
            if message is None or message.sender is None:
                continue

            if message.reactions is not None:
                reactions_count = self.count_reactions(message)
                if reactions_count > 3 and message_reactions and message.id in message_reactions:
                    reaction_emojis, reaction_user_ids, malformed_count, _ = self.parse_reactions(
                        message, message_reactions[message.id].reactions, malformed_count, True
                    )
                elif message.reactions.recent_reactions is not None:
                    reaction_emojis, reaction_user_ids, malformed_count, _ = self.parse_reactions(
                        message, message.reactions.recent_reactions, malformed_count, True
                    )

            image_text = ""
            ocr_status = None
            if message_type == MessageType.IMAGE:
                existing_status = existing_ocr_statuses.get(int(message.id))
                path = core_utils.message_id_to_path(message.id, MessageType.IMAGE)
                should_ocr = existing_status in (None, OCRStatus.PENDING.value) or (
                    existing_status == OCRStatus.MISSING.value and path is not None and os.path.exists(path)
                )
                if should_ocr:
                    image_text, status_enum = OCR.extract_text_with_status(path)
                    ocr_status = status_enum.value
                    ocr_count += 1
                else:
                    ocr_status = existing_status

            row = ChatMessageRow(
                message_id=int(message.id),
                timestamp=message.date,
                user_id=int(message.sender_id),
                first_name=message.sender.first_name,
                last_name=message.sender.last_name,
                username=message.sender.username,
                text=message.text,
                image_text=image_text,
                ocr_status=ocr_status,
                reaction_emojis=reaction_emojis,
                reaction_user_ids=reaction_user_ids,
                message_type=message_type.value,
                thread_id=extract_thread_id(message),
            )
            data.append(row.model_dump())

        if not data:
            return pd.DataFrame()

        latest_chat_df = pd.DataFrame(data)
        data_pull_start_dt = (datetime.now(tz=ZoneInfo(TIMEZONE)) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
        latest_chat_df["timestamp"] = (
            pd.to_datetime(latest_chat_df["timestamp"], utc=True).dt.tz_convert(TIMEZONE).astype(f"datetime64[ns, {TIMEZONE}]")
        )
        latest_chat_df["thread_id"] = pd.to_numeric(latest_chat_df["thread_id"], errors="coerce").astype("Int64")
        log.info(
            f"Since {data_pull_start_dt}: {len(latest_chat_df)} messages were pulled with {malformed_count} malformed records and {ocr_count} ocr performed on images."
        )

        latest_chat_df = latest_chat_df.sort_values(by="timestamp").reset_index(drop=True)
        stats_utils.validate_schema(latest_chat_df, chat_history_schema)

        self.db.save_dataframe(latest_chat_df, Table.CHAT_HISTORY, mode=DBSaveMode.UPSERT)
        return latest_chat_df

    def perform_bulk_ocr(
        self,
        batch_size: int = 100,
        workers: int = 2,
        limit: int | None = None,
        retry_statuses: tuple[str, ...] = (),
    ):
        """Run OCR in checkpointed batches for image messages not yet marked done."""
        image_ids = self.db.get_image_ids_for_ocr(retry_statuses=retry_statuses, limit=limit)
        if not image_ids:
            log.info("No pending images for bulk OCR.")
            return

        total = len(image_ids)
        batch_size = max(1, batch_size)
        workers = max(1, workers)
        log.info(f"Starting bulk OCR for {total} images (workers={workers}, batch_size={batch_size}).")

        start_time = time.time()
        processed = 0
        detected = 0
        missing = 0
        errors = 0

        tasks = [(mid, core_utils.message_id_to_path(mid, MessageType.IMAGE)) for mid in image_ids]
        for batch_start in range(0, total, batch_size):
            batch = tasks[batch_start : batch_start + batch_size]
            batch_results = self._process_ocr_batch(batch, workers)
            self.db.update_ocr_results(batch_results)

            processed += len(batch_results)
            for text, status, _ in batch_results:
                if status == OCRStatus.DONE.value and text != "":
                    detected += 1
                elif status == OCRStatus.MISSING.value:
                    missing += 1
                elif status == OCRStatus.ERROR.value:
                    errors += 1

            elapsed = round(time.time() - start_time, 2)
            log.info(
                f"Bulk OCR progress: {processed}/{total} processed ({detected} with text, {missing} missing, {errors} errors) in {elapsed}s."
            )

    @staticmethod
    def _process_ocr_batch(batch: list[tuple[int, str]], workers: int) -> list[tuple[str, str, int]]:
        if workers <= 1 or len(batch) <= 1:
            return [ocr_message_worker(task) for task in batch]
        with ProcessPoolExecutor(max_workers=workers, initializer=init_ocr_worker) as executor:
            return list(executor.map(ocr_message_worker, batch, chunksize=8))

    def parse_reactions(self, msg, message_reactions, malformed_count, success):
        reaction_emojis, reaction_user_ids = [], []

        for reaction in message_reactions:
            reaction_obj = getattr(reaction, "reaction", None)
            if reaction_obj is None:
                malformed_count += 1
                log.warning(f"Issue with reading message reaction on message: {msg}.")
                continue

            emoticon = getattr(reaction_obj, "emoticon", None) or "⭐"
            user_id = getattr(getattr(reaction, "peer_id", None), "user_id", None)
            reaction_emojis.append(emoticon)
            reaction_user_ids.append(user_id)

        return reaction_emojis, reaction_user_ids, malformed_count, success

    def count_reactions(self, message):
        return sum(reaction_count.count for reaction_count in message.reactions.results) if message.reactions is not None else 0

    def clean_chat_history(self, latest_chat_df):
        if latest_chat_df.empty:
            log.info("No chat history, no cleaning to perform.")
            return
        log.info("Cleaning chat history...")

        users_df = stats_utils.read_users()
        filtered_df = latest_chat_df[~latest_chat_df["user_id"].isin(EXCLUDED_USER_IDS)]
        cleaned_chat_df = filtered_df.drop(["first_name", "last_name", "username"], axis=1)
        cleaned_chat_df = cleaned_chat_df.merge(users_df, on="user_id")
        cleaned_chat_df = cleaned_chat_df[
            [
                "message_id",
                "timestamp",
                "user_id",
                "final_username",
                "text",
                "image_text",
                "ocr_status",
                "reaction_emojis",
                "reaction_user_ids",
                "message_type",
                "thread_id",
            ]
        ]
        cleaned_chat_df["timestamp"] = cleaned_chat_df["timestamp"].dt.tz_convert(TIMEZONE)
        cleaned_chat_df["reaction_user_ids"] = cleaned_chat_df["reaction_user_ids"].tolist()
        cleaned_chat_df["thread_id"] = pd.to_numeric(cleaned_chat_df["thread_id"], errors="coerce").astype("Int64")
        stats_utils.validate_schema(cleaned_chat_df, cleaned_chat_history_schema)

        log.info(f"Cleaned chat history df, from: {len(latest_chat_df)} to: {len(cleaned_chat_df)}")
        self.db.save_dataframe(cleaned_chat_df, Table.CLEANED_CHAT_HISTORY, mode=DBSaveMode.UPSERT)
        self.db.record_updated_message_ids(cleaned_chat_df["message_id"])
        return cleaned_chat_df

    def extract_users(self):
        """Extract users from the chat history"""

        if self.db.count_rows(Table.USERS) > 0:
            log.info(f"Users already extracted, {USERS_PATH} exists.")
            users_df = self.db.load_table(Table.USERS)
            stats_utils.validate_schema(users_df, users_schema)
            return

        log.info("Extracting users...")

        chat_df = self.db.load_table(Table.CHAT_HISTORY)
        unique_chat_df = chat_df.drop_duplicates("user_id")
        users_df = unique_chat_df[["user_id", "first_name", "last_name", "username"]]
        filtered_users_df = users_df[~users_df["user_id"].isin(EXCLUDED_USER_IDS)]
        filtered_users_df["final_username"] = filtered_users_df.apply(self.create_final_username, axis=1)
        filtered_users_df["nicknames"] = [[] for _ in range(len(filtered_users_df))]
        filtered_users_df = filtered_users_df.set_index("user_id")

        stats_utils.validate_schema(filtered_users_df, users_schema)
        self.db.save_dataframe(filtered_users_df, Table.USERS, mode=DBSaveMode.APPEND)

    def create_final_username(self, row):
        final_username = row["username"]
        if final_username is None:
            final_username = f"{row['first_name']} {row['last_name']}" if row["last_name"] is not None else row["first_name"]
        return final_username

    def generate_reactions_df(self, cleaned_chat_df):
        """Include all reactions and fill the missing user_ids with None"""
        if cleaned_chat_df is None or cleaned_chat_df.empty:
            log.info("No cleaned chat history, skipping reactions generation.")
            return
        log.info("Generating reactions df...")

        users_df = self.db.load_table(Table.USERS)
        cleaned_chat_df["len_reactions"] = cleaned_chat_df["reaction_emojis"].apply(lambda x: len(x))
        cleaned_chat_df["len_reaction_users"] = cleaned_chat_df["reaction_user_ids"].apply(lambda x: len(x))
        filtered_clean_df = cleaned_chat_df[cleaned_chat_df["len_reactions"] > 0]
        reactions_df = filtered_clean_df.explode(["reaction_emojis", "reaction_user_ids"])

        reactions_df = reactions_df.merge(users_df, left_on="reaction_user_ids", right_on="user_id", how="left")
        reactions_df = reactions_df[["message_id", "timestamp", "final_username_x", "final_username_y", "text", "reaction_emojis"]]
        reactions_df.columns = ["message_id", "timestamp", "reacted_to_username", "reacting_username", "text", "emoji"]
        reactions_df = reactions_df.dropna(subset=["message_id", "timestamp", "reacted_to_username", "reacting_username", "emoji"])

        stats_utils.validate_schema(reactions_df, reactions_schema)
        refreshed_message_ids = cleaned_chat_df["message_id"].tolist()
        self.db.replace_reactions_for_messages(reactions_df, refreshed_message_ids)
        self.db.record_updated_message_ids(refreshed_message_ids)

    def delete_bot_messages(self):
        """Be carefull here, you could delete someone's messages forever if you are not sure about the bot_id!"""
        chat_df = self.db.load_table(Table.CLEANED_CHAT_HISTORY)
        if chat_df is None or chat_df.empty:
            log.info("No chat history, no bot messages to delete.")
            return

        filter_dt = datetime.now(UTC) - timedelta(minutes=BOT_MESSAGE_RETENION_IN_MINUTES)

        bot_messages_df = chat_df[chat_df["user_id"] == int(BOT_ID)]
        old_bot_messages_df = bot_messages_df[bot_messages_df["timestamp"] < filter_dt]
        not_liked_old_bot_messages_df = old_bot_messages_df[old_bot_messages_df["reaction_emojis"].apply(lambda x: len(x) == 0)]

        log.info(
            f"Deleting {len(old_bot_messages_df)} bot messages older than {BOT_MESSAGE_RETENION_IN_MINUTES} minutes and without reactions."
        )
        message_ids = not_liked_old_bot_messages_df["message_id"].tolist()

        self.client_api_handler.delete_messages(message_ids)

    def cleanup_temp_dir(self):
        core_utils.create_dir(TEMP_DIR)
        files_num = len(os.listdir(TEMP_DIR))
        if os.path.exists(TEMP_DIR):
            log.info(f"Removing {files_num} files from temp dir...")
            shutil.rmtree(TEMP_DIR)

    def move_video_notes(self):
        chat_df = self.db.load_table(Table.CLEANED_CHAT_HISTORY)
        if chat_df is None:
            log.info("No chat history, no video notes to move.")
            return

        video_notes_df = chat_df[chat_df["message_type"] == MessageType.VIDEO_NOTE.value]
        ids = video_notes_df["message_id"].tolist()
        for message_id in ids:
            src_path = core_utils.message_id_to_path(message_id, MessageType.VIDEO)
            dst_path = core_utils.message_id_to_path(message_id, MessageType.VIDEO_NOTE)
            shutil.move(src_path, dst_path)

    def validate_data(self):
        commands_usage_df = self.db.load_table(Table.COMMANDS_USAGE)
        stats_utils.validate_schema(commands_usage_df, commands_usage_schema)

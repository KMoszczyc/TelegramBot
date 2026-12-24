import asyncio
import contextlib
import logging

import pandas as pd
import telegram
from telegram import Update
from telegram.ext import ContextTypes

import src.commands.helpers.chat_summary as chat_summary
import src.core.utils as core_utils
import src.models.data.recap as recap
import src.models.data.topics as topics
import src.stats.metrics as stats_metrics
import src.stats.utils as stats_utils
from src.config.assets import Assets
from src.config.constants import (
    INCREMENTAL_RELOAD_THRESHOLD,
    MAX_CWEL_USAGE_DAILY,
    MAX_NICKNAMES_NUM,
    MAX_USERNAME_LENGTH,
    TIMEZONE,
)
from src.config.enums import ArgType, EmojiType, ErrorMessage, MessageType, MetricKind, PeriodFilterMode, Table
from src.config.paths import CHAT_VIDEO_NOTES_DIR_PATH, USERS_PATH
from src.core.client_api_handler import BOT_ID
from src.core.command_logger import CommandLogger, canonicalize_command_name
from src.core.job_persistance import JobPersistance
from src.models.core.bot_state import BotState
from src.models.data.command_args import CommandArgs
from src.models.db.db import DB
from src.models.media.youtube_download import YoutubeDownload
from src.stats import charts
from src.stats.word_stats import WordStats

pd.options.mode.chained_assignment = None
pd.set_option("display.max_columns", None)
pd.set_option("display.max_rows", None)
pd.set_option("display.width", 1000)
log = logging.getLogger(__name__)


class ChatCommands:
    def __init__(self, command_logger: CommandLogger, job_persistance: JobPersistance, bot_state: BotState, db: DB, assets: Assets):
        self.db = db
        self.assets = assets
        self.users_df = self.db.load_table(Table.USERS)
        self.users_map = stats_utils.get_users_map(self.users_df)
        self.chat_df = self.db.load_table(Table.CLEANED_CHAT_HISTORY)
        self.reactions_df = self.db.load_table(Table.REACTIONS)
        self.cwel_stats_df = self.db.load_table(Table.CWEL)
        self.topics_df = self.db.load_table(Table.TOPICS)

        self.word_stats = WordStats(self.db, self.assets, read_only=True)
        self.command_logger = command_logger
        self.bot_state = bot_state
        self.job_persistance = job_persistance
        self.ytdl = YoutubeDownload()
        self._update_lock = asyncio.Lock()

        core_utils.release_memory()
        self.run_update_job()

    def run_update_job(self):
        async def _run_update(_context):
            await self.update()

        self.job_persistance.job_queue.run_repeating(callback=_run_update, interval=60, name="Chat commands update job")

    def _load_refresh_snapshot(self):
        """Read pending IDs and load either a full snapshot or incremental rows sequentially."""
        message_ids = self.db.get_updated_message_ids()
        if not message_ids:
            topics_df = self.db.load_table(Table.TOPICS)
            return [], False, None, None, None, topics_df

        if len(message_ids) >= INCREMENTAL_RELOAD_THRESHOLD:
            chat_df = self.db.load_table(Table.CLEANED_CHAT_HISTORY)
            reactions_df = self.db.load_table(Table.REACTIONS)
        else:
            chat_df = self.db.load_rows_by_message_ids(Table.CLEANED_CHAT_HISTORY, message_ids)
            reactions_df = self.db.load_rows_by_message_ids(Table.REACTIONS, message_ids)

        users_df = self.db.load_table(Table.USERS)
        topics_df = self.db.load_table(Table.TOPICS)
        return message_ids, len(message_ids) >= INCREMENTAL_RELOAD_THRESHOLD, chat_df, reactions_df, users_df, topics_df

    async def update(self):
        """Refresh in-memory DataFrames from DB changes recorded since the last successful tick."""
        if self._update_lock.locked():
            log.debug("Skipping chat update job because a previous refresh is still running.")
            return

        async with self._update_lock:
            try:
                message_ids, is_full_reload, chat_data, reactions_data, users_df, topics_df = await asyncio.to_thread(
                    self._load_refresh_snapshot
                )
                if not message_ids:
                    self.topics_df = topics_df
                    await asyncio.to_thread(self.word_stats.reload_if_changed)
                    return

                if is_full_reload:
                    log.info(
                        f"Full reload triggered for {len(message_ids)} changed message IDs (threshold={INCREMENTAL_RELOAD_THRESHOLD})."
                    )
                    self.chat_df = chat_data
                    self.reactions_df = reactions_data
                else:
                    log.info(f"Incremental update: {len(message_ids)} changed message IDs.")
                    id_set = set(message_ids)
                    remaining_chat = self.chat_df[~self.chat_df["message_id"].isin(id_set)]
                    remaining_reactions = self.reactions_df[~self.reactions_df["message_id"].isin(id_set)]
                    self.chat_df = (
                        pd.concat([remaining_chat, chat_data], ignore_index=True)
                        if not chat_data.empty
                        else remaining_chat.reset_index(drop=True)
                    )
                    self.reactions_df = (
                        pd.concat([remaining_reactions, reactions_data], ignore_index=True)
                        if not reactions_data.empty
                        else remaining_reactions.reset_index(drop=True)
                    )

                self.users_df = users_df
                self.topics_df = topics_df

                await asyncio.to_thread(self.db.clear_updated_message_ids, message_ids)
                await asyncio.to_thread(self.word_stats.reload_if_changed)
                core_utils.release_memory()

                log.info("Database refresh finished.")
            except Exception:
                log.exception("Failed to refresh chat data from DB.")

    @staticmethod
    def _current_thread_id(update: Update | None) -> int | None:
        """Return the integer Telegram forum thread_id from update if present."""
        if update is None:
            return None
        for attr in ("message", "effective_message"):
            msg = getattr(update, attr, None)
            if msg is not None:
                tid = getattr(msg, "message_thread_id", None)
                if isinstance(tid, int) and not isinstance(tid, bool):
                    return tid
        return None

    def _apply_topic_and_cmd_filters(
        self,
        chat_df: pd.DataFrame,
        reactions_df: pd.DataFrame,
        command_args: CommandArgs,
        *,
        current_thread_id: int | None = None,
        group_by_topic_capable: bool = False,
        force_group_by_topic: bool = False,
        resolve_selection: bool = True,
    ) -> tuple[pd.DataFrame, pd.DataFrame, CommandArgs]:
        """Apply --nocmd and --topici filtering (and optional topic resolution) to chat and reactions DataFrames."""
        exclude_commands = getattr(command_args, "exclude_commands", False) is True
        if exclude_commands or "nocmd" in command_args.named_args:
            command_args.exclude_commands = True
            exclude_commands = True
            chat_df = topics.filter_out_bot_commands(chat_df)

        has_topici = "topici" in command_args.named_args or "topic" in command_args.named_args
        cutoff_ts = None
        if resolve_selection and (has_topici or force_group_by_topic):
            cutoff_ts = topics.get_topics_cutoff_timestamp(self.chat_df, self.topics_df)
            raw_topici = (
                command_args.named_args["topici"] if "topici" in command_args.named_args else command_args.named_args.get("topic", "")
            )
            sel = topics.resolve_topic_selection(
                raw_topici,
                self.topics_df,
                self.chat_df,
                current_thread_id,
                bare_means_group=group_by_topic_capable,
                force_group_by_topic=force_group_by_topic,
                cutoff_ts=cutoff_ts,
            )
            if sel.error:
                command_args.error = sel.error
                return chat_df, reactions_df, command_args
            command_args.topics = sel.selected_topics
            command_args.group_by_topic = sel.group_by_topic

        raw_topics = getattr(command_args, "topics", None)
        selected_topics = raw_topics if isinstance(raw_topics, list) else []
        group_by_topic = getattr(command_args, "group_by_topic", False) is True

        if selected_topics or group_by_topic:
            if cutoff_ts is None:
                cutoff_ts = topics.get_topics_cutoff_timestamp(self.chat_df, self.topics_df)
            chat_df = topics.attach_topic_names(chat_df, self.topics_df, cutoff_ts=cutoff_ts)
            if selected_topics:
                chat_df = chat_df[chat_df["topic_name"].isin(selected_topics)]

        if exclude_commands or selected_topics:
            reactions_df = reactions_df[reactions_df["message_id"].isin(chat_df["message_id"])]

        if group_by_topic:
            reactions_df = topics.attach_topic_names_to_reactions(reactions_df, chat_df)

        return chat_df, reactions_df, command_args

    def preprocess_input(
        self,
        command_args,
        emoji_type: EmojiType = EmojiType.ALL,
        default_period_mode: PeriodFilterMode | None = None,
        *,
        current_thread_id: int | None = None,
        group_by_topic_capable: bool = False,
        force_group_by_topic: bool = False,
    ):
        # self.update()
        raw_args_lower = {arg.lower() for arg in (command_args.args or [])}
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            return self.chat_df, self.reactions_df, command_args

        if (
            default_period_mode is not None
            and command_args.period_mode == PeriodFilterMode.TOTAL
            and PeriodFilterMode.TOTAL.value not in raw_args_lower
        ):
            command_args.period_mode = default_period_mode

        filtered_chat_df = stats_utils.filter_by_time_df(self.chat_df, command_args)
        filtered_reactions_df = stats_utils.filter_by_time_df(self.reactions_df, command_args)

        filtered_chat_df = stats_utils.filter_emojis_by_emoji_type(filtered_chat_df, emoji_type, "reaction_emojis")

        filtered_chat_df, filtered_reactions_df, command_args = self._apply_topic_and_cmd_filters(
            filtered_chat_df,
            filtered_reactions_df,
            command_args,
            current_thread_id=current_thread_id,
            group_by_topic_capable=group_by_topic_capable,
            force_group_by_topic=force_group_by_topic,
            resolve_selection=True,
        )
        if command_args.error != "":
            return filtered_chat_df, filtered_reactions_df, command_args

        filtered_chat_df["reactions_num"] = filtered_chat_df["reaction_emojis"].apply(lambda x: len(x))
        filtered_chat_df = filtered_chat_df.sort_values(["reactions_num", "timestamp"], ascending=[False, False])
        filtered_chat_df["timestamp"] = filtered_chat_df["timestamp"].dt.tz_convert(TIMEZONE)

        selected_users = core_utils.get_selected_users(command_args)
        if selected_users:
            filtered_chat_df = filtered_chat_df[filtered_chat_df["final_username"].isin(selected_users)]

        log.info("Last message:")
        print(filtered_chat_df.tail(1))

        return filtered_chat_df, filtered_reactions_df, command_args

    async def cmd_summary(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chat_command_args(
            context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"num": ArgType.POSITIVE_INT},
            extra_aliases={"n": "num"},
        )
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args, EmojiType.ALL, current_thread_id=self._current_thread_id(update)
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        display_count = command_args.named_args.get("num", 3)

        shifted_chat_df = stats_utils.filter_by_shifted_time_df(self.chat_df, command_args)
        shifted_reactions_df = stats_utils.filter_by_shifted_time_df(self.reactions_df, command_args)
        shifted_chat_df, shifted_reactions_df, _ = self._apply_topic_and_cmd_filters(
            shifted_chat_df, shifted_reactions_df, command_args, resolve_selection=False
        )

        send_msg, path = chat_summary.generate_chat_summary(
            chat_df, reactions_df, shifted_chat_df, shifted_reactions_df, command_args, display_count
        )
        await core_utils.send_message(update, context, MessageType.IMAGE, text=send_msg, path=path)

    async def cmd_messages_by_reactions(self, update: Update, context: ContextTypes.DEFAULT_TYPE, emoji_type: EmojiType = EmojiType.ALL):
        """Top or worst 5 messages from selected time period by number of reactions"""
        command_args = self._build_chat_command_args(
            context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"text": ArgType.STRING},
            extra_aliases={"t": "text"},
            max_string_length=50,
        )
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args, emoji_type, current_thread_id=self._current_thread_id(update)
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        chat_df = chat_df[(chat_df["text"] != "") & (chat_df["text"].notna())]

        if "text" in command_args.named_args:
            filter_phrase = command_args.named_args["text"].lower()
            chat_df = chat_df[chat_df["text"].str.lower().str.contains(filter_phrase)]

        label = stats_utils.emoji_sentiment_to_label(emoji_type)
        text = core_utils.generate_response_headline(command_args, label=f"{label} Cinco messages")

        for i, (_, row) in enumerate(chat_df.head(5).iterrows()):
            if row["reactions_num"] == 0:
                break
            text += f"\n{i + 1}. {row['final_username']}" if command_args.user is None else f"\n{i + 1}."
            text += f" [{stats_utils.dt_to_str(row['timestamp'])}]:"
            text += f" {row['text']} [{''.join(row['reaction_emojis'])}]"

        await core_utils.send_message(update, context, MessageType.TEXT, text)

    async def cmd_media_by_reactions(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE, message_type: MessageType, emoji_type: EmojiType = EmojiType.ALL
    ):
        """Top or sad 5 media (images, videos, video notes, audio, gifs) from selected time period by number of reactions. Videos and video notes are merged into one."""
        command_args = self._build_chat_command_args(
            context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"text": ArgType.STRING},
            extra_aliases={"t": "text"},
            max_string_length=50,
        )
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args, emoji_type, current_thread_id=self._current_thread_id(update)
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        label = stats_utils.emoji_sentiment_to_label(emoji_type)
        text = core_utils.generate_response_headline(command_args, label=f"{label} Cinco {message_type.value}")
        await core_utils.send_message(update, context, MessageType.TEXT, text)

        if message_type == MessageType.VIDEO:
            chat_df = chat_df[chat_df["message_type"].isin([MessageType.VIDEO.value, MessageType.VIDEO_NOTE.value])]
        else:
            chat_df = chat_df[chat_df["message_type"] == message_type.value]

        if "text" in command_args.named_args and message_type == MessageType.IMAGE:
            filter_text_lower = command_args.named_args["text"].lower()
            chat_df = chat_df[chat_df["image_text"].str.lower().str.contains(filter_text_lower, na=False, regex=False)]

        chat_df = chat_df.sort_values(["reactions_num", "timestamp"], ascending=[False, False])

        for i, (_, row) in enumerate(chat_df.head(5).iterrows()):
            if row["reactions_num"] == 0:
                break
            text = f"\n{i + 1}. {row['final_username']}" if command_args.user is None else f"\n{i + 1}."
            text += f" [{stats_utils.dt_to_str(row['timestamp'])}]:"
            text += f" {row['text']} [{''.join(row['reaction_emojis'])}]"

            current_message_type = MessageType(row["message_type"])
            path = core_utils.message_id_to_path(str(row["message_id"]), current_message_type)
            await core_utils.send_message(update, context, current_message_type, text, path)

    async def cmd_recap(self, update: Update, context: ContextTypes.DEFAULT_TYPE, emoji_type: EmojiType = EmojiType.ALL):
        """Show the most-reacted message/media per sub-period with interactive filters and media browsing."""
        command_args = self._build_chat_command_args(
            context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"text": ArgType.STRING, "by": ArgType.STRING},
            extra_aliases={"t": "text", "b": "by"},
            max_string_length=50,
        )
        chat_df, _, command_args = self.preprocess_input(
            command_args,
            emoji_type,
            default_period_mode=PeriodFilterMode.YEAR,
            current_thread_id=self._current_thread_id(update),
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        by_override = None
        if "by" in command_args.named_args:
            by_override = recap.parse_recap_granularity(command_args.named_args["by"])
            if by_override is None:
                await core_utils.send_message(
                    update,
                    context,
                    MessageType.TEXT,
                    f"Invalid --by value '{command_args.named_args['by']}'. Use one of: hour, day, week, month, year.",
                )
                return

        label = stats_utils.emoji_sentiment_to_label(emoji_type)
        headline = core_utils.generate_response_headline(command_args, label=f"{label} Recap").rstrip(":")
        granularity = recap.resolve_recap_granularity(command_args, chat_df, by_override)
        text_filter = command_args.named_args.get("text")
        chat = update.effective_chat
        session = recap.build_recap_session(
            filtered_df=chat_df,
            headline=headline,
            emoji_type=emoji_type,
            granularity=granularity,
            text_filter=text_filter,
            show_username=command_args.user is None,
            chat_id=chat.id if chat else None,
            chat_username=chat.username if chat else None,
        )
        self.bot_state.save_recap_session(session)

        html_text, page, total_pages = recap.render_recap_page(session, page=0)
        keyboard = recap.build_recap_list_keyboard(session, page, total_pages)
        await core_utils.send_message(
            update,
            context,
            MessageType.TEXT,
            html_text,
            reply_markup=keyboard,
            parse_mode=telegram.constants.ParseMode.HTML,
        )

    async def _replace_recap_with_text(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        query,
        session: recap.RecapSession,
        html_text: str,
        keyboard,
    ) -> None:
        """Send a text recap message and remove the previous message."""
        await core_utils.send_message(
            update,
            context,
            MessageType.TEXT,
            html_text,
            reply_markup=keyboard,
            parse_mode=telegram.constants.ParseMode.HTML,
        )
        if query.message:
            with contextlib.suppress(telegram.error.TelegramError):
                await query.message.delete()
        session.is_media_message = False

    async def _replace_recap_with_media(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        query,
        session: recap.RecapSession,
        item: recap.RecapItem,
        caption: str,
        keyboard,
    ) -> None:
        """Send a media recap message and remove the previous message."""
        send_type = MessageType.VIDEO if item.message_type == MessageType.VIDEO_NOTE else item.message_type
        await core_utils.send_message(
            update,
            context,
            send_type,
            caption,
            path=item.media_path or "",
            reply_markup=keyboard,
            parse_mode=telegram.constants.ParseMode.HTML,
        )
        if query.message:
            with contextlib.suppress(telegram.error.TelegramError):
                await query.message.delete()
        session.is_media_message = True

    async def _render_recap_text_view(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        query,
        session: recap.RecapSession,
        page: int = 0,
    ) -> None:
        """Render the text recap list in-place or by replacing an active media recap message."""
        html_text, clamped_page, total_pages = recap.render_recap_page(session, page=page)
        keyboard = recap.build_recap_list_keyboard(session, clamped_page, total_pages)
        if session.is_media_message:
            await self._replace_recap_with_text(update, context, query, session, html_text, keyboard)
            return

        try:
            await query.edit_message_text(
                text=html_text,
                parse_mode=telegram.constants.ParseMode.HTML,
                reply_markup=keyboard,
            )
        except telegram.error.BadRequest as e:
            if "message is not modified" not in str(e).lower():
                raise

    async def _render_recap_media_view(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        query,
        session: recap.RecapSession,
        raw_index: int = 0,
    ) -> str | None:
        """Render the single-message media view in-place or by replacing the recap message."""
        media_items = recap.get_media_items(session)
        if not media_items:
            await self._render_recap_text_view(update, context, query, session, page=0)
            return None

        index = raw_index % len(media_items)
        item = media_items[index]
        caption = recap.build_recap_media_caption(item, index, len(media_items), session)
        keyboard = recap.build_recap_media_keyboard(session, item, index, len(media_items))

        if not session.is_media_message:
            await self._replace_recap_with_media(update, context, query, session, item, caption, keyboard)
            return None

        try:
            input_media = recap.build_input_media(item, caption)
        except (FileNotFoundError, ValueError):
            return "Media file is no longer available on disk."

        try:
            await query.edit_message_media(media=input_media, reply_markup=keyboard)
        except telegram.error.BadRequest as e:
            if "message is not modified" not in str(e).lower():
                await self._replace_recap_with_media(update, context, query, session, item, caption, keyboard)
        return None

    async def btn_recap_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle inline tab, sort, pagination, and media-navigation callbacks for /recap."""
        query = update.callback_query
        if not query:
            return

        parsed = recap.parse_recap_callback_data(query.data)
        if not parsed:
            await query.answer()
            return

        session_id, action, value = parsed
        session = self.bot_state.get_recap_session(session_id)
        if session is None:
            await query.answer("This recap has expired. Run /recap again.")
            return

        notice: str | None = None
        try:
            if action in {"tab", "sort"}:
                if action == "tab":
                    session.active_tab = recap.RecapTab(value)
                else:
                    session.sort_order = recap.RecapSortOrder(value)
                if recap.should_render_media_view(session):
                    notice = await self._render_recap_media_view(update, context, query, session, raw_index=0)
                else:
                    await self._render_recap_text_view(update, context, query, session, page=0)
            elif action == "page":
                await self._render_recap_text_view(update, context, query, session, page=int(value))
            elif action == "media":
                notice = await self._render_recap_media_view(update, context, query, session, raw_index=int(value))
        except ValueError:
            await query.answer()
            return

        await query.answer(notice) if notice else await query.answer()

    async def cmd_last_messages(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Display last n messages from chat history"""
        command_args = self._build_chat_command_args(
            context.args,
            expected_args=[ArgType.USER, ArgType.POSITIVE_INT],
            max_number=100,
        )
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args, EmojiType.ALL, current_thread_id=self._current_thread_id(update)
        )
        chat_df = chat_df.sort_values(by="timestamp", ascending=False)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        text = f"Last {command_args.number} messages"
        text += f" by {command_args.user}" if command_args.user is not None else ":"

        for i, (_, row) in enumerate(chat_df.head(command_args.number).iterrows()):
            text += f"\n{i + 1}. {row['final_username']}" if command_args.user is None else f"\n{i + 1}."
            text += f" [{stats_utils.dt_to_str(row['timestamp'])}]:"
            text += f" {row['text']} [{''.join(row['reaction_emojis'])}]"

        if len(text) > 4096:
            text = ErrorMessage.TOO_MUCH_TEXT

        await core_utils.send_message(update, context, MessageType.TEXT, text)

    async def cmd_display_users(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Display all users in chat"""

        text = "All ye who dost partake in this discourse:"
        for _, row in self.users_df.iterrows():
            nicknames = ", ".join(row["nicknames"])
            text += f"\n- *{row['final_username']}*: [{nicknames}]"

        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_add_nickname(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Set username for all users in chat"""
        command_args = CommandArgs(
            args=context.args, expected_args=[ArgType.STRING], is_text_arg=True, min_string_length=3, max_string_length=20, label="Nickname"
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        current_nicknames = self.users_df.at[user_id, "nicknames"]
        current_username = self.users_df.at[user_id, "final_username"]
        new_nickname = command_args.string

        if len(current_nicknames) >= MAX_NICKNAMES_NUM:
            error = stats_utils.escape_special_characters(
                f"Nickname *{new_nickname}* not added for *{current_username}*. Nicknames limit is {MAX_NICKNAMES_NUM}."
            )
            await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, error)
            return

        self.users_df.at[user_id, "nicknames"] = [new_nickname] if len(current_nicknames) == 0 else current_nicknames + [new_nickname]
        core_utils.save_df(self.users_df, USERS_PATH)

        current_nicknames = self.users_df.at[user_id, "nicknames"]
        text = f"Nickname *{new_nickname}* added for *{current_username}*. Resulting in the following nicknames: *{', '.join(current_nicknames)}*. It will get updated in a few minutes."
        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_set_username(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Set username for all users in chat"""
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.STRING],
            is_text_arg=True,
            min_string_length=3,
            max_string_length=MAX_USERNAME_LENGTH,
            label="Username",
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        text = "Due to missuse of *set_username* command through various means, it has been *indefinitely disabled*, until decided otherwise by the Ozjasz Team. You can unlock this feature after subscribing to Ozjasz premium, for *5$ monthly*. \n\nRegards, *Ozjasz Team*."
        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

        # user_id = update.effective_user.id
        # current_username = self.users_df.at[user_id, 'final_username']
        # new_username = command_args.string
        # is_valid, error = stats_utils.check_new_username(self.users_df, new_username)
        #
        # if not is_valid:
        #     error = stats_utils.escape_special_characters(error)
        #     await context.bot.send_message(chat_id=update.effective_chat.id, text=error, message_thread_id=update.message.message_thread_id, parse_mode=telegram.constants.ParseMode.MARKDOWN_V2, message_thread_id=update.message.message_thread_id)
        #     return
        #
        # self.users_df.at[user_id, 'final_username'] = new_username
        # core_utils.save_df(self.users_df, USERS_PATH)
        # text = f'Username changed from: *{current_username}* to *{new_username}*. It will get updated in a few minutes.'
        # text = stats_utils.escape_special_characters(text)
        # await context.bot.send_message(chat_id=update.effective_chat.id, text=text, parse_mode=telegram.constants.ParseMode.MARKDOWN_V2, message_thread_id=update.message.message_thread_id)

    async def cmd_fun(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chat_command_args(context.args, expected_args=[ArgType.PERIOD], optional=[True])
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args,
            EmojiType.ALL,
            current_thread_id=self._current_thread_id(update),
            group_by_topic_capable=True,
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        grouping_col = "topic_name" if command_args.group_by_topic else "final_username"
        reactions_group_col = "topic_name" if command_args.group_by_topic else "reacted_to_username"
        fun_ratios = self.calculate_fun_metric(chat_df, reactions_df, group_col=grouping_col, reactions_group_col=reactions_group_col)
        text = core_utils.generate_response_headline(command_args, label="``` Funmeter")
        label_width = (
            max(MAX_USERNAME_LENGTH, int(fun_ratios[grouping_col].astype(str).str.len().max())) + 5
            if command_args.group_by_topic and not fun_ratios.empty
            else MAX_USERNAME_LENGTH + 5
        )

        for i, (_, row) in enumerate(fun_ratios.iterrows()):
            text += (
                f"\n{i + 1}.".ljust(4) + f" {row[grouping_col]}:".ljust(label_width) + f"{row['ratio']}"
                if command_args.user is None or command_args.group_by_topic
                else f"\n{i + 1}."
            )

        text += "```"
        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_wholesome(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chat_command_args(context.args, expected_args=[ArgType.PERIOD], optional=[True])
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args, EmojiType.ALL, current_thread_id=self._current_thread_id(update)
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        wholesome_ratios = self.calculate_wholesome_metric(reactions_df)

        text = core_utils.generate_response_headline(command_args, label="``` Wholesome meter")

        for i, (_, row) in enumerate(wholesome_ratios.iterrows()):
            text += (
                f"\n{i + 1}.".ljust(4) + f" {row['reacting_username']}:".ljust(MAX_USERNAME_LENGTH + 5) + f"{row['ratio']}"
                if command_args.user is None
                else f"\n{i + 1}."
            )

        text += "```"
        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def _send_chart_or_no_data(self, update: Update, context: ContextTypes.DEFAULT_TYPE, text: str, path: str | None) -> None:
        """Send a rendered chart image or a no-data notice when no points matched the period."""
        if path is None:
            await core_utils.send_message(update, context, MessageType.TEXT, ErrorMessage.NO_DATA_FOR_PERIOD)
            return
        await core_utils.send_message(update, context, MessageType.IMAGE, text, path)

    @staticmethod
    def _build_chat_command_args(
        args,
        *,
        expected_args: list[ArgType] | None = None,
        optional: list[bool] | None = None,
        extra_named_args: dict[str, ArgType] | None = None,
        extra_aliases: dict[str, str] | None = None,
        **kwargs,
    ) -> CommandArgs:
        named_args = {
            "topici": ArgType.OPTIONAL_STRING,
            "topic": ArgType.OPTIONAL_STRING,
            "nocmd": ArgType.NONE,
            **(extra_named_args or {}),
        }
        aliases = {
            "nc": "nocmd",
            **(extra_aliases or {}),
        }
        return CommandArgs(
            args=args,
            expected_args=expected_args or [],
            optional=optional or [],
            available_named_args=named_args,
            available_named_args_aliases=aliases,
            **kwargs,
        )

    @staticmethod
    def _build_chart_command_args(
        args,
        *,
        expected_args: list[ArgType] | None = None,
        optional: list[bool] | None = None,
        extra_named_args: dict[str, ArgType] | None = None,
        extra_aliases: dict[str, str] | None = None,
    ) -> CommandArgs:
        named_args = {"view": ArgType.STRING, "top": ArgType.POSITIVE_INT, "all": ArgType.NONE, **(extra_named_args or {})}
        aliases = {"v": "view", "t": "top", **(extra_aliases or {})}
        return ChatCommands._build_chat_command_args(
            args,
            expected_args=expected_args,
            optional=optional,
            extra_named_args=named_args,
            extra_aliases=aliases,
        )

    def _resolve_chart_users(self, command_args: CommandArgs) -> tuple[list, bool]:
        """Return explicit user selection (and flag) or fall back to all users."""
        selected = core_utils.get_selected_users(command_args)
        if selected:
            return selected, True
        return self.users_df["final_username"].unique(), False

    def _resolve_chart_grouping(
        self,
        command_args: CommandArgs,
        df: pd.DataFrame,
        *,
        user_grouping_col: str = "final_username",
    ) -> tuple[str, list, bool]:
        """Return (grouping_col, selected_groups, explicit_selection) for chart commands."""
        if command_args.group_by_topic:
            selected = (
                list(command_args.topics)
                if command_args.topics
                else (df["topic_name"].dropna().unique().tolist() if "topic_name" in df.columns else [])
            )
            return "topic_name", selected, bool(command_args.topics)
        users, explicit_users = self._resolve_chart_users(command_args)
        return user_grouping_col, users, explicit_users

    async def _send_generated_chart(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        *,
        df: pd.DataFrame,
        selected_for_grouping,
        grouping_col: str,
        x_col: str,
        y_col: str,
        title: str,
        y_label: str,
        metric_kind: MetricKind,
        chart_options: charts.ChartOptions,
        numerator_col: str | None = None,
        denominator_col: str | None = None,
        filter_note: str | None = None,
        explicit_users: bool = False,
    ) -> None:
        path = charts.generate_plot(
            df,
            selected_for_grouping,
            grouping_col,
            x_col,
            y_col,
            title,
            x_label="time",
            y_label=y_label,
            metric_kind=metric_kind,
            view=chart_options.view,
            top_n=chart_options.top_n,
            show_all=chart_options.show_all,
            explicit_top=chart_options.explicit_top,
            numerator_col=numerator_col,
            denominator_col=denominator_col,
            filter_note=filter_note,
            explicit_users=explicit_users,
        )
        await self._send_chart_or_no_data(update, context, title, path)

    async def cmd_funchart(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chart_command_args(
            context.args,
            expected_args=[ArgType.USERS, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"acc": ArgType.NONE},
            extra_aliases={"a": "acc"},
        )
        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args,
            EmojiType.ALL,
            current_thread_id=self._current_thread_id(update),
            group_by_topic_capable=True,
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        chart_options, opt_error = charts.parse_chart_options(command_args.named_args)
        if opt_error or chart_options is None:
            await core_utils.send_message(update, context, MessageType.TEXT, opt_error)
            return

        text = core_utils.generate_response_headline(command_args, label="Funmeter chart")
        if command_args.group_by_topic:
            selected_users = core_utils.get_selected_users(command_args)
            if selected_users:
                reactions_df = reactions_df[reactions_df["reacted_to_username"].isin(selected_users)]

        grouping_col, selected_groups, explicit_selection = self._resolve_chart_grouping(command_args, chat_df)
        reactions_group_col = "topic_name" if command_args.group_by_topic else "reacted_to_username"

        if chat_df.empty or reactions_df.empty:
            await self._send_chart_or_no_data(update, context, text, None)
            return

        fun_ratios = self.calculate_fun_metric_periodized(
            chat_df,
            reactions_df,
            frequency="D",
            group_col=grouping_col,
            reactions_group_col=reactions_group_col,
        )
        filter_note = None
        if not explicit_selection and not chart_options.show_all:
            fun_ratios, min_msg_threshold = stats_metrics.filter_active_users_by_messages(fun_ratios, grouping_col=grouping_col)
            if min_msg_threshold > 0:
                filter_note = f"≥ {min_msg_threshold} msgs"

        await self._send_generated_chart(
            update,
            context,
            df=fun_ratios,
            selected_for_grouping=selected_groups,
            grouping_col=grouping_col,
            x_col="period",
            y_col="ratio",
            title=text,
            y_label="funratio",
            metric_kind=MetricKind.RATIO,
            chart_options=chart_options,
            numerator_col="reaction_count",
            denominator_col="message_count",
            filter_note=filter_note,
            explicit_users=explicit_selection,
        )

    async def _send_spamchart(self, update: Update, context: ContextTypes.DEFAULT_TYPE, *, force_group_by_topic: bool) -> None:
        """Shared implementation for /spamchart and /topicispamchart."""
        command_args = self._build_chart_command_args(
            context.args,
            expected_args=[ArgType.USERS, ArgType.PERIOD],
            optional=[True, True],
            extra_aliases={"a": "all"},
        )
        chat_df, _, command_args = self.preprocess_input(
            command_args,
            EmojiType.ALL,
            current_thread_id=self._current_thread_id(update),
            group_by_topic_capable=not force_group_by_topic,
            force_group_by_topic=force_group_by_topic,
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        chart_options, opt_error = charts.parse_chart_options(command_args.named_args)
        if opt_error or chart_options is None:
            await core_utils.send_message(update, context, MessageType.TEXT, opt_error)
            return

        label = "Topic spamchart" if force_group_by_topic else "Spamchart"
        text = core_utils.generate_response_headline(command_args, label=label)
        grouping_col, selected_groups, explicit_selection = self._resolve_chart_grouping(command_args, chat_df)

        message_counts = charts.aggregate_daily_counts(chat_df, grouping_col, "message_count")
        await self._send_generated_chart(
            update,
            context,
            df=message_counts,
            selected_for_grouping=selected_groups,
            grouping_col=grouping_col,
            x_col="period",
            y_col="message_count",
            title=text,
            y_label="messages daily",
            metric_kind=MetricKind.COUNT,
            chart_options=chart_options,
            explicit_users=explicit_selection,
        )

    async def cmd_spamchart(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._send_spamchart(update, context, force_group_by_topic=False)

    async def cmd_topicispamchart(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._send_spamchart(update, context, force_group_by_topic=True)

    async def cmd_monologuechart(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chart_command_args(
            context.args,
            expected_args=[ArgType.USERS, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"acc": ArgType.NONE},
            extra_aliases={"a": "acc"},
        )
        _, _, command_args = self.preprocess_input(
            command_args,
            EmojiType.ALL,
            current_thread_id=self._current_thread_id(update),
            group_by_topic_capable=True,
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        chart_options, opt_error = charts.parse_chart_options(command_args.named_args)
        if opt_error or chart_options is None:
            await core_utils.send_message(update, context, MessageType.TEXT, opt_error)
            return

        is_acc = "acc" in command_args.named_args
        label = "Monologue index chart accumulated" if is_acc else "Monologue index chart"
        text = core_utils.generate_response_headline(command_args, label=label)

        base_chat_df, _, _ = self._apply_topic_and_cmd_filters(
            self.chat_df,
            self.reactions_df.iloc[0:0],
            command_args,
            resolve_selection=False,
        )
        if command_args.group_by_topic:
            selected_users = core_utils.get_selected_users(command_args)
            if selected_users:
                base_chat_df = base_chat_df[base_chat_df["final_username"].isin(selected_users)]

        if base_chat_df.empty:
            await self._send_chart_or_no_data(update, context, text, None)
            return

        grouping_col, selected_groups, explicit_selection = self._resolve_chart_grouping(command_args, base_chat_df)
        metric_col = "monologue_index_acc" if is_acc else "monologue_index_periodized"

        # First calculate the metrics and only then filter by time (accumulated metrics need the entire chat history)
        total_monologue_stats_df = self.calculate_monologue_index_metric_periodized(base_chat_df, frequency="D", group_col=grouping_col)
        filtered_monologue_stats_df = stats_utils.filter_by_time_df(total_monologue_stats_df, command_args, time_column="period").copy()
        if filtered_monologue_stats_df.empty:
            await self._send_chart_or_no_data(update, context, text, None)
            return

        filter_note = None
        if not explicit_selection and not chart_options.show_all:
            filtered_monologue_stats_df, min_msg_threshold = stats_metrics.filter_active_users_by_messages(
                filtered_monologue_stats_df, grouping_col=grouping_col
            )
            if min_msg_threshold > 0:
                filter_note = f"≥ {min_msg_threshold} msgs"

        period_series = filtered_monologue_stats_df["period"]
        if getattr(period_series.dt, "tz", None) is not None:
            period_series = period_series.dt.tz_localize(None)
        filtered_monologue_stats_df["period"] = period_series.dt.to_period("D")
        await self._send_generated_chart(
            update,
            context,
            df=filtered_monologue_stats_df,
            selected_for_grouping=selected_groups,
            grouping_col=grouping_col,
            x_col="period",
            y_col=metric_col,
            title=text,
            y_label="monologue index",
            metric_kind=MetricKind.RATIO,
            chart_options=chart_options,
            numerator_col=None if is_acc else "word_count",
            denominator_col=None if is_acc else "message_count",
            filter_note=filter_note,
            explicit_users=explicit_selection,
        )

    async def cmd_likechart(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chart_command_args(
            context.args,
            expected_args=[ArgType.USERS, ArgType.PERIOD],
            optional=[True, True],
            extra_aliases={"a": "all"},
        )

        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args,
            EmojiType.ALL,
            current_thread_id=self._current_thread_id(update),
            group_by_topic_capable=True,
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        chart_options, opt_error = charts.parse_chart_options(command_args.named_args)
        if opt_error or chart_options is None:
            await core_utils.send_message(update, context, MessageType.TEXT, opt_error)
            return

        text = core_utils.generate_response_headline(command_args, label="Likechart")
        if command_args.group_by_topic:
            selected_users = core_utils.get_selected_users(command_args)
            if selected_users:
                reactions_df = reactions_df[reactions_df["reacted_to_username"].isin(selected_users)]

        grouping_col, selected_groups, explicit_selection = self._resolve_chart_grouping(
            command_args, reactions_df, user_grouping_col="reacted_to_username"
        )

        reaction_counts = charts.aggregate_daily_counts(reactions_df, grouping_col, "reaction_count")
        await self._send_generated_chart(
            update,
            context,
            df=reaction_counts,
            selected_for_grouping=selected_groups,
            grouping_col=grouping_col,
            x_col="period",
            y_col="reaction_count",
            title=text,
            y_label="likes received daily",
            metric_kind=MetricKind.COUNT,
            chart_options=chart_options,
            explicit_users=explicit_selection,
        )

    async def cmd_command_usage(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(args=context.args, expected_args=[ArgType.USERS, ArgType.PERIOD], optional=[True, True])
        command_args = core_utils.parse_args(self.users_df, command_args)

        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        command_usage_df = self.command_logger.preprocess_data(self.users_df, command_args)
        command_counts_df = command_usage_df.groupby("command_name").size().reset_index(name="count").sort_values("count", ascending=False)

        text = core_utils.generate_response_headline(command_args, label="``` Command usage")
        for _, row in command_counts_df.iterrows():
            text += f"\n {row['command_name']}:".ljust(20) + f"{row['count']}"

        text += "```"
        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_command_usage_chart(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chart_command_args(
            context.args,
            expected_args=[ArgType.USERS, ArgType.PERIOD],
            optional=[True, True],
            extra_named_args={"command": ArgType.STRING},
            extra_aliases={"c": "command", "a": "all"},
        )
        command_args = core_utils.parse_args(self.users_df, command_args)

        raw_command = command_args.named_args.get("command", "")
        command = canonicalize_command_name(raw_command) if raw_command != "" else ""
        if command != "":
            command_args.named_args["command"] = command
            if command not in self.command_logger.get_commands():
                command_args.error += f'Command "{raw_command}" does not exist.'

        has_topici = "topici" in command_args.named_args or "topic" in command_args.named_args
        cutoff_ts = None
        if command_args.error == "" and has_topici:
            cutoff_ts = topics.get_topics_cutoff_timestamp(self.chat_df, self.topics_df)
            raw_topici = (
                command_args.named_args["topici"] if "topici" in command_args.named_args else command_args.named_args.get("topic", "")
            )
            sel = topics.resolve_topic_selection(
                raw_topici,
                self.topics_df,
                self.chat_df,
                self._current_thread_id(update),
                bare_means_group=True,
                force_group_by_topic=False,
                cutoff_ts=cutoff_ts,
            )
            if sel.error:
                command_args.error = sel.error
            else:
                command_args.topics = sel.selected_topics
                command_args.group_by_topic = sel.group_by_topic

        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        chart_options, opt_error = charts.parse_chart_options(command_args.named_args)
        if opt_error or chart_options is None:
            await core_utils.send_message(update, context, MessageType.TEXT, opt_error)
            return

        text = core_utils.generate_response_headline(command_args, label="Command usage chart")
        command_usage_df = self.command_logger.preprocess_data(self.users_df, command_args)

        if command_args.topics or command_args.group_by_topic:
            if cutoff_ts is None:
                cutoff_ts = topics.get_topics_cutoff_timestamp(self.chat_df, self.topics_df)
            command_usage_df = topics.attach_topic_names(command_usage_df, self.topics_df, cutoff_ts=cutoff_ts)
            if command_args.topics:
                command_usage_df = command_usage_df[command_usage_df["topic_name"].isin(command_args.topics)]

        if command_args.group_by_topic:
            grouping_col = "topic_name"
            selected_for_grouping = (
                list(command_args.topics)
                if command_args.topics
                else (command_usage_df["topic_name"].dropna().unique().tolist() if "topic_name" in command_usage_df.columns else [])
            )
            explicit_users = bool(command_args.topics)
        elif command != "":
            users, has_selected_users = self._resolve_chart_users(command_args)
            grouping_col = "username"
            selected_for_grouping = users
            explicit_users = has_selected_users
        else:
            grouping_col = "command_name"
            selected_for_grouping = command_usage_df["command_name"].unique()
            explicit_users = False

        command_usage_counts = charts.aggregate_daily_counts(command_usage_df, grouping_col, "command_count")
        await self._send_generated_chart(
            update,
            context,
            df=command_usage_counts,
            selected_for_grouping=selected_for_grouping,
            grouping_col=grouping_col,
            x_col="period",
            y_col="command_count",
            title=text,
            y_label="command usage daily",
            metric_kind=MetricKind.COUNT,
            chart_options=chart_options,
            explicit_users=explicit_users,
        )

    async def cmd_relationship_graph(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = self._build_chat_command_args(context.args, expected_args=[ArgType.USER, ArgType.PERIOD], optional=[True, True])

        chat_df, reactions_df, command_args = self.preprocess_input(
            command_args, EmojiType.ALL, current_thread_id=self._current_thread_id(update)
        )
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        if reactions_df.empty:
            await core_utils.send_message(update, context, MessageType.TEXT, ErrorMessage.NO_DATA_FOR_PERIOD)
            return

        text = core_utils.generate_response_headline(command_args, label="Relationship Graph")
        path = charts.create_bidirectional_relationship_graph(
            reactions_df, "reacting_username", "reacted_to_username", "Relationship Network"
        )
        current_message_type = MessageType.IMAGE
        await core_utils.send_message(update, context, current_message_type, text, path)

    async def cmd_remind(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.PERIOD, ArgType.USER, ArgType.TEXT_MULTISPACED],
            optional=[False, False, False],
            min_string_length=1,
            max_string_length=1000,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        dt, dt_error = core_utils.period_offset_to_dt(command_args)
        message_id, message_id_error = stats_utils.get_last_message_id_of_a_user(self.chat_df, command_args.user_id)
        error = dt_error + message_id_error
        if error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, error)
            return

        self.job_persistance.save_job(
            job_queue=context.job_queue,
            dt=dt,
            func=core_utils.send_response_message,
            args=[update.effective_chat.id, message_id, command_args.string],
        )
        message = f"{command_args.user} is gonna get pinged at {core_utils.dt_to_pretty_str(dt)}."
        await core_utils.send_message(update, context, MessageType.TEXT, message)

    async def cmd_cwel(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args, expected_args=[ArgType.POSITIVE_INT], optional=[True], max_number=MAX_CWEL_USAGE_DAILY
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        error = "" if update.message.reply_to_message else ErrorMessage.CWEL_NO_REPLY
        error += ErrorMessage.CWEL_BOT if update.message.reply_to_message and update.message.reply_to_message.from_user.id == BOT_ID else ""
        if error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, error)
            return

        source_message = update.message.reply_to_message
        receiver_username = self.users_map[source_message.from_user.id]
        message_id = source_message.message_id
        giver_id = update.message.from_user.id
        giver_username = self.users_map[giver_id]
        if receiver_username == giver_username:
            await core_utils.send_message(update, context, MessageType.TEXT, ErrorMessage.CWEL_SELF)
            return

        self.cwel_stats_df = stats_utils.update_cwel_stats(
            self.db, self.cwel_stats_df, source_message.date, receiver_username, giver_username, message_id, 1
        )
        cwel_count = self.cwel_stats_df[self.cwel_stats_df["receiver_username"] == receiver_username]["value"].sum()
        processed_cwel_stats_df = self.cwel_stats_df.groupby("receiver_username")["value"].sum().sort_values(ascending=False).reset_index()
        cwel_place = processed_cwel_stats_df[processed_cwel_stats_df["receiver_username"] == receiver_username].index[0] + 1

        message = f"*{giver_username}* cwel'd *{receiver_username}*, now *{receiver_username}* is cwel *#{cwel_place}*, lvl *{cwel_count}*"
        message = stats_utils.escape_special_characters(message)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_topcwel(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(args=context.args, expected_args=[ArgType.PERIOD], optional=[True])
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        filtered_df = stats_utils.filter_by_time_df(self.cwel_stats_df, command_args)
        processed_cwel_stats_df = filtered_df.groupby("receiver_username")["value"].sum().sort_values(ascending=False).reset_index()
        text = core_utils.generate_response_headline(command_args, label="``` Top Cwel")

        for i, (_, row) in enumerate(processed_cwel_stats_df.iterrows()):
            text += (
                f"\n{i + 1}.".ljust(4) + f" {row['receiver_username']}:".ljust(MAX_USERNAME_LENGTH + 5) + f"{row['value']}"
                if command_args.user is None
                else f"\n{i + 1}."
            )

        text += "```"
        message = stats_utils.escape_special_characters(text)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_wordstats(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        # TODO: -u - group by user, but with partial filter_text match
        # -d - make diacritical marks irrevelant like: ą, ę etc..
        # -a (adjusted) - divide number of ngram_counts by number of all words said by user
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            available_named_args={
                "ngram": ArgType.POSITIVE_INT,
                "text": ArgType.TEXT,
                "exact_match": ArgType.NONE,
                "diacritical": ArgType.NONE,
                "adjusted": ArgType.NONE,
                "user": ArgType.NONE,
            },
            min_number=1,
            max_number=6,
            max_string_length=1000,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        filtered_ngram_dfs = self.word_stats.filter_ngrams(command_args)

        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        text_filter = command_args.named_args.get("text")
        ngram_num = len(command_args.named_args["text"].split()) if "text" in command_args.named_args else -1
        if "text" in command_args.named_args and ngram_num not in self.word_stats.ngram_range:
            message = f'Text must be within the ngram range of {self.word_stats.ngram_range} and "{command_args.named_args["text"]}" is {ngram_num}-gram.'
            await core_utils.send_message(update, context, MessageType.TEXT, message)
        if "diacritical" in command_args.named_args:
            self.word_stats.decode_diacritic_accents(filtered_ngram_dfs)
        if "diacritical" in command_args.named_args and "text" in command_args.named_args:
            text_filter = stats_utils.remove_diactric_accents(text_filter)

        if "ngram" in command_args.named_args:
            n = command_args.named_args["ngram"]
            filtered_ngram_dfs = {n: filtered_ngram_dfs[command_args.named_args["ngram"]]}

        text = self.word_stats.wordstats_cmd_handler(filtered_ngram_dfs, command_args, text_filter)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, text)

    def calculate_fun_metric(
        self,
        chat_df,
        reactions_df,
        group_col: str = "final_username",
        reactions_group_col: str = "reacted_to_username",
    ):
        return stats_metrics.calculate_fun_metric(chat_df, reactions_df, group_col=group_col, reactions_group_col=reactions_group_col)

    def calculate_monologue_index_metric_periodized(self, chat_df, frequency="D", group_col: str = "final_username"):
        return stats_metrics.calculate_monologue_index_metric_periodized(chat_df, frequency=frequency, group_col=group_col)

    def calculate_wholesome_metric(self, reactions_df):
        return stats_metrics.calculate_wholesome_metric(reactions_df)

    def calculate_fun_metric_periodized(
        self,
        chat_df,
        reactions_df,
        frequency="D",
        group_col: str = "final_username",
        reactions_group_col: str = "reacted_to_username",
    ):
        return stats_metrics.calculate_fun_metric_periodized(
            chat_df,
            reactions_df,
            frequency=frequency,
            group_col=group_col,
            reactions_group_col=reactions_group_col,
        )

    async def cmd_play(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.STRING],
            available_named_args={"full": ArgType.NONE, "start_time": ArgType.POSITIVE_INT, "duration": ArgType.POSITIVE_INT},
            optional=[False],
            max_string_length=1000,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        start_time = command_args.named_args.get("start_time", 0)
        duration = command_args.named_args.get("duration", 1000000)

        audio_path, error = self.ytdl.download(command_args.string)
        if error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, error)
            return

        if "full" in command_args.named_args:
            await core_utils.send_message(update, context, MessageType.VOICE, "", audio_path)
            return

        reply_message_id = update.message.reply_to_message.message_id if update.message.reply_to_message is not None else None
        reply_message_type = self.get_reply_message_type(reply_message_id)
        if reply_message_type is not None and reply_message_type in [MessageType.VIDEO, MessageType.VIDEO_NOTE, MessageType.GIF]:
            video_path = core_utils.message_id_to_path(reply_message_id, reply_message_type)
            message_type = MessageType.VIDEO if reply_message_type in [MessageType.VIDEO, MessageType.GIF] else MessageType.VIDEO_NOTE
        else:
            video_path = stats_utils.get_random_media_path(CHAT_VIDEO_NOTES_DIR_PATH)
            message_type = MessageType.VIDEO_NOTE
        output_path = self.ytdl.swap_video_audio(video_path, audio_path, start_time=start_time, duration=duration)

        await core_utils.send_message(update, context, message_type, "", output_path)

    def get_reply_message_type(self, reply_message_id):
        reply_message = self.chat_df[self.chat_df["message_id"] == reply_message_id]
        if reply_message.empty:
            return None
        return MessageType(reply_message.iloc[0]["message_type"])

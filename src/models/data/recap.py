import html
import os
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path
from uuid import uuid4

import pandas as pd
import telegram
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputMediaAnimation, InputMediaAudio, InputMediaPhoto, InputMediaVideo

import src.core.utils as core_utils
from src.config.constants import RECAP_CALLBACK_PREFIX, TELEGRAM_CAPTION_MAX_LENGTH, TIMEZONE
from src.config.enums import EmojiType, MessageType, PeriodFilterMode
from src.models.data.command_args import CommandArgs

MAX_RECAP_PAGE_CHARS = 3400
MAX_RECAP_PAGE_ITEMS = 8
MAX_SNIPPET_LENGTH = 280
MAX_DISTINCT_EMOJIS = 5
MAX_CAPTION_TEXT_LENGTH = 700

_MARKDOWN_MENTION_RE = re.compile(r"\[([^\]]+)\]\(tg://user\?id=\d+\)")


class RecapGranularity(Enum):
    HOUR = "hour"
    DAY = "day"
    WEEK = "week"
    MONTH = "month"
    YEAR = "year"


class RecapTab(Enum):
    ALL = "all"
    TEXT = "text"
    MEMES = "memes"
    VIDEOS = "videos"
    GIFS = "gifs"
    AUDIO = "audio"


class RecapSortOrder(Enum):
    CHRONOLOGICAL = "chrono"
    TOP_REACTIONS = "top"


GRANULARITY_LABELS: dict[RecapGranularity, str] = {
    RecapGranularity.HOUR: "hourly",
    RecapGranularity.DAY: "daily",
    RecapGranularity.WEEK: "weekly",
    RecapGranularity.MONTH: "monthly",
    RecapGranularity.YEAR: "yearly",
}

TAB_LABELS: dict[RecapTab, str] = {
    RecapTab.ALL: "⭐ All",
    RecapTab.TEXT: "💬 Messages",
    RecapTab.MEMES: "🖼 Memes",
    RecapTab.VIDEOS: "🎬 Videos",
    RecapTab.GIFS: "🎞 GIFs",
    RecapTab.AUDIO: "🎵 Audio",
}

TYPE_BADGES: dict[MessageType, str] = {
    MessageType.IMAGE: "🖼",
    MessageType.VIDEO: "🎬",
    MessageType.VIDEO_NOTE: "⭕",
    MessageType.GIF: "🎞",
    MessageType.AUDIO: "🎵",
    MessageType.VOICE: "🎙",
}

MEDIA_RECAP_TABS = {
    RecapTab.MEMES,
    RecapTab.VIDEOS,
    RecapTab.GIFS,
    RecapTab.AUDIO,
}

MEDIA_MESSAGE_TYPES = {
    MessageType.IMAGE,
    MessageType.VIDEO,
    MessageType.VIDEO_NOTE,
    MessageType.GIF,
    MessageType.AUDIO,
    MessageType.VOICE,
}

_PERIOD_FREQ_MAP: dict[RecapGranularity, str] = {
    RecapGranularity.HOUR: "h",
    RecapGranularity.DAY: "D",
    RecapGranularity.WEEK: "W-SUN",
    RecapGranularity.MONTH: "M",
    RecapGranularity.YEAR: "Y",
}

_MONTH_NAMES = ("", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_WEEKDAY_NAMES = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


@dataclass(frozen=True)
class RecapItem:
    """Single bucket winner shown in a recap list or media viewer."""

    bucket_key: str
    bucket_label: str
    bucket_start: pd.Timestamp
    message_id: int
    message_type: MessageType
    final_username: str
    timestamp: datetime
    text: str
    reactions_num: int
    reaction_emojis: list[str]
    media_path: str | None = None


@dataclass
class RecapSession:
    """Interactive state for one /recap invocation."""

    session_id: str
    headline: str
    emoji_type: EmojiType
    granularity: RecapGranularity
    items_by_tab: dict[RecapTab, list[RecapItem]] = field(default_factory=dict)
    active_tab: RecapTab = RecapTab.ALL
    sort_order: RecapSortOrder = RecapSortOrder.CHRONOLOGICAL
    show_username: bool = True
    chat_id: int | None = None
    chat_username: str | None = None
    is_media_message: bool = False


def parse_recap_granularity(value: str) -> RecapGranularity | None:
    """Parse --by granularity flag value (accepts singular or plural forms)."""
    normalized = value.strip().lower()
    aliases = {
        "h": RecapGranularity.HOUR,
        "hr": RecapGranularity.HOUR,
        "hour": RecapGranularity.HOUR,
        "hours": RecapGranularity.HOUR,
        "hourly": RecapGranularity.HOUR,
        "d": RecapGranularity.DAY,
        "day": RecapGranularity.DAY,
        "days": RecapGranularity.DAY,
        "daily": RecapGranularity.DAY,
        "w": RecapGranularity.WEEK,
        "week": RecapGranularity.WEEK,
        "weeks": RecapGranularity.WEEK,
        "weekly": RecapGranularity.WEEK,
        "m": RecapGranularity.MONTH,
        "mo": RecapGranularity.MONTH,
        "month": RecapGranularity.MONTH,
        "months": RecapGranularity.MONTH,
        "monthly": RecapGranularity.MONTH,
        "y": RecapGranularity.YEAR,
        "yr": RecapGranularity.YEAR,
        "year": RecapGranularity.YEAR,
        "years": RecapGranularity.YEAR,
        "yearly": RecapGranularity.YEAR,
    }
    return aliases.get(normalized)


def _estimate_span_days(command_args: CommandArgs, df: pd.DataFrame) -> float:
    """Estimate the covered time span in days for auto-selecting recap granularity."""
    multiplier = command_args.period_time if command_args.period_time > 0 else 1
    match command_args.period_mode:
        case PeriodFilterMode.SECOND:
            return multiplier / 86400
        case PeriodFilterMode.MINUTE:
            return multiplier / 1440
        case PeriodFilterMode.HOUR:
            return multiplier / 24
        case PeriodFilterMode.TODAY | PeriodFilterMode.YESTERDAY | PeriodFilterMode.DATE:
            return 1.0
        case PeriodFilterMode.DAY:
            return float(multiplier)
        case PeriodFilterMode.WEEK:
            return float(7 * multiplier)
        case PeriodFilterMode.MONTH:
            return float(30 * multiplier)
        case PeriodFilterMode.YEAR:
            return float(365 * multiplier)
        case PeriodFilterMode.DATE_RANGE:
            if command_args.start_dt and command_args.end_dt:
                return max(1.0, (command_args.end_dt - command_args.start_dt).total_seconds() / 86400)
            return 30.0
        case PeriodFilterMode.TOTAL:
            if df.empty:
                return 365.0
            ts_min = df["timestamp"].min()
            ts_max = df["timestamp"].max()
            return max(1.0, (ts_max - ts_min).total_seconds() / 86400)
        case _:
            return 365.0


def resolve_recap_granularity(
    command_args: CommandArgs,
    df: pd.DataFrame,
    override: RecapGranularity | None = None,
) -> RecapGranularity:
    """Pick sub-period bucket granularity from --by override or filtered span."""
    if override is not None:
        return override

    match command_args.period_mode:
        case PeriodFilterMode.TODAY | PeriodFilterMode.YESTERDAY | PeriodFilterMode.HOUR | PeriodFilterMode.DATE:
            return RecapGranularity.HOUR
        case PeriodFilterMode.WEEK if command_args.period_time <= 1:
            return RecapGranularity.DAY
        case PeriodFilterMode.MONTH if command_args.period_time <= 1:
            return RecapGranularity.WEEK
        case PeriodFilterMode.YEAR if command_args.period_time <= 1:
            return RecapGranularity.MONTH

    span_days = _estimate_span_days(command_args, df)
    if span_days <= 2:
        return RecapGranularity.HOUR
    if span_days <= 14:
        return RecapGranularity.DAY
    if span_days <= 90:
        return RecapGranularity.WEEK
    if span_days <= 550:
        return RecapGranularity.MONTH
    return RecapGranularity.YEAR


def filter_df_for_tab(df: pd.DataFrame, tab: RecapTab, text_filter: str | None = None) -> pd.DataFrame:
    """Filter a preprocessed chat DataFrame by content tab and optional text/OCR query."""
    if df.empty:
        return df.copy()

    filtered = df[df["reactions_num"] > 0].copy()
    if filtered.empty:
        return filtered

    text_series = filtered["text"].fillna("").astype(str)
    has_text = text_series.str.strip() != ""
    match tab:
        case RecapTab.TEXT:
            filtered = filtered[(filtered["message_type"] == MessageType.TEXT.value) & has_text]
        case RecapTab.MEMES:
            filtered = filtered[filtered["message_type"] == MessageType.IMAGE.value]
        case RecapTab.VIDEOS:
            filtered = filtered[filtered["message_type"].isin([MessageType.VIDEO.value, MessageType.VIDEO_NOTE.value])]
        case RecapTab.GIFS:
            filtered = filtered[filtered["message_type"] == MessageType.GIF.value]
        case RecapTab.AUDIO:
            filtered = filtered[filtered["message_type"].isin([MessageType.AUDIO.value, MessageType.VOICE.value])]
        case RecapTab.ALL:
            allowed_media = {mt.value for mt in MEDIA_MESSAGE_TYPES}
            filtered = filtered[
                ((filtered["message_type"] == MessageType.TEXT.value) & has_text) | filtered["message_type"].isin(allowed_media)
            ]

    if text_filter and not filtered.empty:
        needle = text_filter.lower()
        text_match = filtered["text"].fillna("").astype(str).str.lower().str.contains(needle, na=False, regex=False)
        if "image_text" in filtered.columns:
            ocr_match = filtered["image_text"].fillna("").astype(str).str.lower().str.contains(needle, na=False, regex=False)
        else:
            ocr_match = pd.Series(False, index=filtered.index)
        filtered = filtered[text_match | ocr_match]

    return filtered


def _format_bucket_label(period: pd.Period, granularity: RecapGranularity) -> str:
    """Format a pandas Period into a locale-independent, human-readable bucket label."""
    start = period.start_time
    end = period.end_time
    month = _MONTH_NAMES[start.month]
    match granularity:
        case RecapGranularity.HOUR:
            return f"{start.day:02d} {month} {start.hour:02d}:00"
        case RecapGranularity.DAY:
            return f"{_WEEKDAY_NAMES[start.weekday()]} {start.day:02d} {month}"
        case RecapGranularity.WEEK:
            week_num = start.isocalendar().week
            if start.month == end.month:
                return f"W{week_num:02d} ({month} {start.day}–{end.day})"
            return f"W{week_num:02d} ({month} {start.day}–{_MONTH_NAMES[end.month]} {end.day})"
        case RecapGranularity.MONTH:
            return f"{month} {start.year}"
        case RecapGranularity.YEAR:
            return str(start.year)


def _to_local_naive_series(ts_series: pd.Series) -> pd.Series:
    """Convert timestamp series to local timezone and strip tzinfo for Period bucketing."""
    if getattr(ts_series.dt, "tz", None) is not None:
        return ts_series.dt.tz_convert(TIMEZONE).dt.tz_localize(None)
    return ts_series


def build_recap_items(df: pd.DataFrame, granularity: RecapGranularity) -> list[RecapItem]:
    """Select the most-reacted item per calendar bucket (tie-broken by newest timestamp)."""
    if df.empty:
        return []

    positive_df = df[df["reactions_num"] > 0].copy()
    if positive_df.empty:
        return []

    local_ts = _to_local_naive_series(positive_df["timestamp"])
    freq = _PERIOD_FREQ_MAP[granularity]
    positive_df["_period"] = local_ts.dt.to_period(freq)

    # Sort best reactions first, then newest timestamp, so groupby.first() picks the exact winner.
    ranked = positive_df.sort_values(["reactions_num", "timestamp"], ascending=[False, False])
    winners = ranked.groupby("_period", sort=True, as_index=False).first()

    items: list[RecapItem] = []
    for _, row in winners.iterrows():
        period = row["_period"]
        msg_type = MessageType(row["message_type"])
        raw_text = "" if pd.isna(row["text"]) else str(row["text"])
        raw_emojis = row["reaction_emojis"] if isinstance(row["reaction_emojis"], list) else list(row["reaction_emojis"])
        media_path = core_utils.message_id_to_path(str(row["message_id"]), msg_type)
        items.append(
            RecapItem(
                bucket_key=str(period),
                bucket_label=_format_bucket_label(period, granularity),
                bucket_start=period.start_time,
                message_id=int(row["message_id"]),
                message_type=msg_type,
                final_username=str(row["final_username"]),
                timestamp=row["timestamp"].to_pydatetime() if hasattr(row["timestamp"], "to_pydatetime") else row["timestamp"],
                text=raw_text,
                reactions_num=int(row["reactions_num"]),
                reaction_emojis=[str(e) for e in raw_emojis],
                media_path=media_path,
            )
        )

    items.sort(key=lambda item: item.bucket_start)
    return items


def build_recap_session(
    filtered_df: pd.DataFrame,
    headline: str,
    emoji_type: EmojiType,
    granularity: RecapGranularity,
    text_filter: str | None = None,
    show_username: bool = True,
    chat_id: int | None = None,
    chat_username: str | None = None,
) -> RecapSession:
    """Build a RecapSession with precomputed winners across all content tabs."""
    items_by_tab = {tab: build_recap_items(filter_df_for_tab(filtered_df, tab, text_filter), granularity) for tab in RecapTab}
    return RecapSession(
        session_id=uuid4().hex[:8],
        headline=headline,
        emoji_type=emoji_type,
        granularity=granularity,
        items_by_tab=items_by_tab,
        active_tab=RecapTab.ALL,
        sort_order=RecapSortOrder.CHRONOLOGICAL,
        show_username=show_username,
        chat_id=chat_id,
        chat_username=chat_username,
    )


def sort_recap_items(items: list[RecapItem], sort_order: RecapSortOrder) -> list[RecapItem]:
    """Return recap items ordered chronologically or by reaction count descending."""
    if sort_order == RecapSortOrder.TOP_REACTIONS:
        return sorted(items, key=lambda item: (item.reactions_num, item.timestamp), reverse=True)
    return sorted(items, key=lambda item: item.bucket_start)


def _format_reaction_summary(reactions_num: int, reaction_emojis: list[str]) -> str:
    """Format count plus up to 5 most frequent distinct reaction emojis."""
    if not reaction_emojis:
        return str(reactions_num)
    top_emojis = "".join(emoji for emoji, _ in Counter(reaction_emojis).most_common(MAX_DISTINCT_EMOJIS))
    return f"{reactions_num} {top_emojis}"


def _clean_markdown_mentions(text: str) -> str:
    """Replace raw Telegram markdown user mentions with plain display names."""
    return _MARKDOWN_MENTION_RE.sub(r"\1", text)


def _truncate_text(text: str, max_len: int) -> str:
    """Truncate text to at most max_len characters, preferring a word boundary."""
    if max_len <= 0:
        return ""
    if len(text) <= max_len:
        return text
    if max_len == 1:
        return "…"
    candidate = text[: max_len - 1]
    if not text[max_len - 1].isspace():
        last_space = candidate.rfind(" ")
        if last_space >= max_len // 2:
            candidate = candidate[:last_space]
    return candidate.rstrip() + "…"


def _render_recap_header(session: RecapSession) -> str:
    """Render the shared HTML title and active filter subtitle for recap views."""
    sort_label = "Timeline" if session.sort_order == RecapSortOrder.CHRONOLOGICAL else "Top first"
    tab_label = TAB_LABELS[session.active_tab]
    granularity_label = GRANULARITY_LABELS[session.granularity]
    return f"<b>{html.escape(session.headline)}</b>\n<i>{html.escape(tab_label)} · by {granularity_label} · {sort_label}</i>"


def _format_snippet(item: RecapItem) -> str:
    """Build a cleaned, HTML-safe text snippet or empty string when no text is present."""
    collapsed = " ".join(_clean_markdown_mentions(item.text).split())
    if not collapsed:
        return ""
    return html.escape(_truncate_text(collapsed, MAX_SNIPPET_LENGTH))


def _format_recap_row(item: RecapItem, session: RecapSession) -> str:
    """Format a single recap item as a 2-line HTML card with blockquote content."""
    media_prefix = f"{TYPE_BADGES[item.message_type]} " if item.message_type in TYPE_BADGES else ""
    bucket = html.escape(item.bucket_label)
    reactions = html.escape(_format_reaction_summary(item.reactions_num, item.reaction_emojis))
    link = core_utils.build_telegram_message_link(session.chat_id, session.chat_username, item.message_id)
    link_html = f'  <a href="{html.escape(link, quote=True)}">↗</a>' if link else ""
    user_part = f" · {html.escape(item.final_username)}" if session.show_username else ""
    header_line = f"{media_prefix}<b>{bucket}</b>{user_part} · {reactions}{link_html}"
    snippet = _format_snippet(item)
    if not snippet:
        return header_line
    return f"{header_line}\n<blockquote>{snippet}</blockquote>"


def _paginate_rows(rows: list[str], header: str) -> list[list[str]]:
    """Split formatted rows into Telegram-safe pages under MAX_RECAP_PAGE_CHARS and MAX_RECAP_PAGE_ITEMS."""
    if not rows:
        return [[]]

    pages: list[list[str]] = []
    current_page: list[str] = []
    current_len = len(header) + 2

    for row in rows:
        separator_len = 2 if current_page else 0
        row_len = len(row) + separator_len
        would_exceed_chars = current_page and (current_len + row_len > MAX_RECAP_PAGE_CHARS)
        would_exceed_count = len(current_page) >= MAX_RECAP_PAGE_ITEMS
        if would_exceed_chars or would_exceed_count:
            pages.append(current_page)
            current_page = [row]
            current_len = len(header) + 2 + len(row)
        else:
            current_page.append(row)
            current_len += row_len

    if current_page:
        pages.append(current_page)
    return pages


def render_recap_page(session: RecapSession, page: int = 0) -> tuple[str, int, int]:
    """Render an HTML recap message page; returns (html_text, clamped_page, total_pages)."""
    items = sort_recap_items(session.items_by_tab.get(session.active_tab, []), session.sort_order)
    header = _render_recap_header(session)

    if not items:
        return f"{header}\n\nNo reacted items found for this filter.", 0, 1

    rows = [_format_recap_row(item, session) for item in items]
    pages = _paginate_rows(rows, header)
    total_pages = len(pages)
    clamped_page = max(0, min(page, total_pages - 1))
    page_footer = f"\n\n<i>Page {clamped_page + 1}/{total_pages}</i>" if total_pages > 1 else ""
    body = "\n\n".join(pages[clamped_page])
    return f"{header}\n\n{body}{page_footer}", clamped_page, total_pages


def _cb(session_id: str, action: str, value: str | int) -> str:
    return f"{RECAP_CALLBACK_PREFIX}{session_id}:{action}:{value}"


def _build_tab_rows(session: RecapSession) -> list[list[InlineKeyboardButton]]:
    """Build the two-row tab switcher inline keyboard section."""
    tab_buttons = [
        InlineKeyboardButton(
            f"[{TAB_LABELS[tab]}]" if tab == session.active_tab else TAB_LABELS[tab],
            callback_data=_cb(session.session_id, "tab", tab.value),
        )
        for tab in RecapTab
    ]
    return [tab_buttons[:3], tab_buttons[3:]]


def _build_sort_button(session: RecapSession) -> InlineKeyboardButton:
    """Build the inline button that toggles chronological vs top-reactions sorting."""
    next_sort = RecapSortOrder.TOP_REACTIONS if session.sort_order == RecapSortOrder.CHRONOLOGICAL else RecapSortOrder.CHRONOLOGICAL
    sort_btn_label = "🔥 Top First" if next_sort == RecapSortOrder.TOP_REACTIONS else "📅 Timeline"
    return InlineKeyboardButton(sort_btn_label, callback_data=_cb(session.session_id, "sort", next_sort.value))


def build_recap_list_keyboard(session: RecapSession, page: int, total_pages: int) -> InlineKeyboardMarkup:
    """Build inline buttons for tab switching, sorting, and list pagination."""
    rows = [*_build_tab_rows(session), [_build_sort_button(session)]]

    if total_pages > 1:
        prev_page = (page - 1) % total_pages
        next_page = (page + 1) % total_pages
        rows.append(
            [
                InlineKeyboardButton("◀ Prev", callback_data=_cb(session.session_id, "page", prev_page)),
                InlineKeyboardButton(f"{page + 1}/{total_pages}", callback_data=_cb(session.session_id, "page", page)),
                InlineKeyboardButton("Next ▶", callback_data=_cb(session.session_id, "page", next_page)),
            ]
        )

    return InlineKeyboardMarkup(rows)


def get_media_items(session: RecapSession) -> list[RecapItem]:
    """Return sorted active-tab items that have an existing local media file."""
    items = sort_recap_items(session.items_by_tab.get(session.active_tab, []), session.sort_order)
    return [item for item in items if item.message_type in MEDIA_MESSAGE_TYPES and item.media_path and os.path.exists(item.media_path)]


def should_render_media_view(session: RecapSession) -> bool:
    """Return True when the active tab is a media tab with at least one playable local media file."""
    return session.active_tab in MEDIA_RECAP_TABS and bool(get_media_items(session))


def build_recap_media_caption(item: RecapItem, index: int, total: int, session: RecapSession) -> str:
    """Build HTML caption for an item in the single-message recap media view."""
    reactions = html.escape(_format_reaction_summary(item.reactions_num, item.reaction_emojis))
    date_str = item.timestamp.strftime("%d-%m-%Y %H:%M")
    user_part = f" · {html.escape(item.final_username)}" if session.show_username else ""
    meta = f"<b>{index + 1}/{total} · {html.escape(item.bucket_label)}</b>{user_part} · {reactions}\n<i>{date_str}</i>"
    base = f"{_render_recap_header(session)}\n\n{meta}"

    collapsed_caption = " ".join(_clean_markdown_mentions(item.text).split())
    if not collapsed_caption:
        return base

    available = min(MAX_CAPTION_TEXT_LENGTH, TELEGRAM_CAPTION_MAX_LENGTH - len(base) - len("\n\n<blockquote></blockquote>"))
    if available <= 1:
        return base
    truncated = _truncate_text(collapsed_caption, available)
    return f"{base}\n\n<blockquote>{html.escape(truncated)}</blockquote>"


def build_recap_media_keyboard(session: RecapSession, item: RecapItem, index: int, total: int) -> InlineKeyboardMarkup:
    """Build inline keyboard for the single-message recap media view."""
    rows = _build_tab_rows(session)

    action_row = [_build_sort_button(session)]
    link = core_utils.build_telegram_message_link(session.chat_id, session.chat_username, item.message_id)
    if link:
        action_row.append(InlineKeyboardButton("🔗 Jump to message", url=link))
    rows.append(action_row)

    if total > 1:
        prev_idx = (index - 1) % total
        next_idx = (index + 1) % total
        rows.append(
            [
                InlineKeyboardButton("◀ Prev", callback_data=_cb(session.session_id, "media", prev_idx)),
                InlineKeyboardButton(f"{index + 1}/{total}", callback_data=_cb(session.session_id, "media", index)),
                InlineKeyboardButton("Next ▶", callback_data=_cb(session.session_id, "media", next_idx)),
            ]
        )

    return InlineKeyboardMarkup(rows)


def build_input_media(
    item: RecapItem,
    caption: str,
) -> InputMediaPhoto | InputMediaVideo | InputMediaAnimation | InputMediaAudio:
    """Construct the matching Telegram InputMedia object for edit_message_media."""
    if not item.media_path or not os.path.exists(item.media_path):
        raise FileNotFoundError(f"Media file not found for message {item.message_id}: {item.media_path}")

    data = Path(item.media_path).read_bytes()
    filename = os.path.basename(item.media_path)
    parse_mode = telegram.constants.ParseMode.HTML

    match item.message_type:
        case MessageType.IMAGE:
            return InputMediaPhoto(media=data, filename=filename, caption=caption, parse_mode=parse_mode)
        case MessageType.VIDEO | MessageType.VIDEO_NOTE:
            return InputMediaVideo(media=data, filename=filename, caption=caption, parse_mode=parse_mode)
        case MessageType.GIF:
            return InputMediaAnimation(media=data, filename=filename, caption=caption, parse_mode=parse_mode)
        case MessageType.AUDIO | MessageType.VOICE:
            return InputMediaAudio(media=data, filename=filename, caption=caption, parse_mode=parse_mode)
        case _:
            raise ValueError(f"Unsupported recap media message type: {item.message_type}")


def parse_recap_callback_data(data: str | None) -> tuple[str, str, str] | None:
    """Parse 'recap:<session_id>:<action>:<value>' callback data."""
    if not data or not data.startswith(RECAP_CALLBACK_PREFIX):
        return None
    parts = data[len(RECAP_CALLBACK_PREFIX) :].split(":", 2)
    if len(parts) != 3 or not all(parts):
        return None
    return parts[0], parts[1], parts[2]

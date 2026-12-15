import re
import unicodedata
from dataclasses import dataclass

import pandas as pd

from src.config.constants import TIMEZONE

PRE_TOPICS_LABEL = "Pre-topics"
DEFAULT_GENERAL_LABEL = "General"
GENERAL_THREAD_ID = 1


@dataclass
class TopicSelectionResult:
    """Resolved topic selection and grouping behavior for a command."""

    selected_topics: list[str]
    group_by_topic: bool
    error: str = ""


def extract_thread_id(msg) -> int | None:
    """Extract the Telegram forum topic thread_id from a Telethon message."""
    if msg is None:
        return None

    reply_to = getattr(msg, "reply_to", None)
    if reply_to is not None and getattr(reply_to, "forum_topic", False):
        top_id = getattr(reply_to, "reply_to_top_id", None)
        msg_id = getattr(reply_to, "reply_to_msg_id", None)
        if top_id is not None:
            return int(top_id)
        if msg_id is not None:
            return int(msg_id)

    action = getattr(msg, "action", None)
    if action is not None and type(action).__name__ == "MessageActionTopicCreate":
        msg_id = getattr(msg, "id", None)
        if msg_id is not None:
            return int(msg_id)

    return None


def _to_utc_timestamp(value) -> pd.Timestamp | None:
    """Normalize a datetime-like scalar to UTC pandas Timestamp, or None if null."""
    if value is None or pd.isna(value):
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        return ts.tz_localize(TIMEZONE).tz_convert("UTC")
    return ts.tz_convert("UTC")


def get_general_topic_title(topics_df: pd.DataFrame | None) -> str:
    """Return the configured title for the General forum topic, defaulting to 'General'."""
    if topics_df is None or topics_df.empty:
        return DEFAULT_GENERAL_LABEL

    mask = pd.Series(False, index=topics_df.index)
    if "is_general" in topics_df.columns:
        mask = mask | topics_df["is_general"].fillna(False).astype(bool)
    if "thread_id" in topics_df.columns:
        mask = mask | (pd.to_numeric(topics_df["thread_id"], errors="coerce") == GENERAL_THREAD_ID)

    matches = topics_df.loc[mask]
    if matches.empty:
        return DEFAULT_GENERAL_LABEL

    title = str(matches.iloc[0]["title"]).strip()
    return title if title else DEFAULT_GENERAL_LABEL


def get_topics_cutoff_timestamp(
    chat_df: pd.DataFrame | None,
    topics_df: pd.DataFrame | None,
) -> pd.Timestamp | None:
    """Return the earliest timestamp when non-General forum topics started."""
    candidates: list[pd.Timestamp] = []

    if topics_df is not None and not topics_df.empty and "created_at" in topics_df.columns:
        non_general = topics_df.copy()
        if "is_general" in non_general.columns:
            non_general = non_general[~non_general["is_general"].fillna(False).astype(bool)]
        if "thread_id" in non_general.columns:
            non_general = non_general[pd.to_numeric(non_general["thread_id"], errors="coerce") != GENERAL_THREAD_ID]
        for raw_ts in non_general["created_at"].dropna():
            ts = _to_utc_timestamp(raw_ts)
            if ts is not None:
                candidates.append(ts)

    if chat_df is not None and not chat_df.empty and "thread_id" in chat_df.columns and "timestamp" in chat_df.columns:
        threaded = chat_df.loc[chat_df["thread_id"].notna(), "timestamp"].dropna()
        if not threaded.empty:
            ts = _to_utc_timestamp(threaded.min())
            if ts is not None:
                candidates.append(ts)

    if not candidates:
        return None
    return min(candidates).tz_convert(TIMEZONE)


def _build_thread_title_map(topics_df: pd.DataFrame | None) -> dict[int, str]:
    """Build {thread_id: title} map from topics_df."""
    if topics_df is None or topics_df.empty:
        return {}
    mapping: dict[int, str] = {}
    for _, row in topics_df.iterrows():
        tid = row.get("thread_id")
        if tid is None or pd.isna(tid):
            continue
        title = str(row.get("title", "")).strip()
        if title:
            mapping[int(tid)] = title
    return mapping


def _utc_series(ts_series: pd.Series) -> pd.Series:
    """Convert a timestamp Series to UTC for tz-safe comparisons."""
    if ts_series.empty:
        return ts_series
    dt_series = pd.to_datetime(ts_series, errors="coerce")
    if getattr(dt_series.dt, "tz", None) is None:
        return dt_series.dt.tz_localize(TIMEZONE).dt.tz_convert("UTC")
    return dt_series.dt.tz_convert("UTC")


def attach_topic_names(
    chat_df: pd.DataFrame,
    topics_df: pd.DataFrame | None,
    cutoff_ts: pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Return a copy of chat_df with a resolved transient 'topic_name' column."""
    df = chat_df.copy()
    if df.empty:
        df["topic_name"] = pd.Series(dtype=object)
        return df

    tid_to_title = _build_thread_title_map(topics_df)
    general_title = get_general_topic_title(topics_df)
    effective_cutoff = cutoff_ts if cutoff_ts is not None else get_topics_cutoff_timestamp(df, topics_df)
    cutoff_utc = _to_utc_timestamp(effective_cutoff) if effective_cutoff is not None else None

    if "thread_id" in df.columns:
        numeric_tid = pd.to_numeric(df["thread_id"], errors="coerce")
        has_tid = numeric_tid.notna()
    else:
        numeric_tid = pd.Series(pd.NA, index=df.index, dtype="Int64")
        has_tid = pd.Series(False, index=df.index)

    topic_names = pd.Series(general_title, index=df.index, dtype=object)
    if cutoff_utc is not None and "timestamp" in df.columns:
        ts_utc = _utc_series(df["timestamp"])
        pre_topics_mask = (~has_tid) & ts_utc.notna() & (ts_utc < cutoff_utc)
        topic_names.loc[pre_topics_mask] = PRE_TOPICS_LABEL

    if has_tid.any():
        topic_names.loc[has_tid] = numeric_tid.loc[has_tid].astype(int).map(lambda tid: tid_to_title.get(tid, f"Topic #{tid}"))

    df["topic_name"] = topic_names
    return df


def attach_topic_names_to_reactions(
    reactions_df: pd.DataFrame,
    chat_df_with_topics: pd.DataFrame,
) -> pd.DataFrame:
    """Map message_id -> topic_name from chat_df_with_topics onto a copy of reactions_df."""
    df = reactions_df.copy()
    if df.empty or chat_df_with_topics.empty or "topic_name" not in chat_df_with_topics.columns:
        df["topic_name"] = pd.Series(dtype=object)
        return df.iloc[0:0] if df.empty else df.dropna(subset=["topic_name"])

    msg_topic_map = chat_df_with_topics[["message_id", "topic_name"]].drop_duplicates("message_id").set_index("message_id")["topic_name"]
    df["topic_name"] = df["message_id"].map(msg_topic_map)
    return df.dropna(subset=["topic_name"])


def filter_out_bot_commands(chat_df: pd.DataFrame) -> pd.DataFrame:
    """Exclude messages whose text starts with '/' (user bot commands)."""
    if chat_df.empty or "text" not in chat_df.columns:
        return chat_df
    is_command = chat_df["text"].fillna("").astype(str).str.lstrip().str.startswith("/")
    return chat_df[~is_command]


def strip_emojis_and_normalize(text: str) -> str:
    """Strip emoji symbols, variation selectors, and normalize whitespace/case for fuzzy topic matching."""
    normalized = unicodedata.normalize("NFKC", text)
    cleaned = "".join(ch for ch in normalized if unicodedata.category(ch) not in ("So", "Cf") and ch not in ("\ufe0e", "\ufe0f", "\u20e3"))
    return re.sub(r"\s+", " ", cleaned).strip().lower()


def get_available_topic_names(
    chat_df: pd.DataFrame | None,
    topics_df: pd.DataFrame | None,
    cutoff_ts: pd.Timestamp | None = None,
) -> tuple[list[str], dict[int, str]]:
    """Return ordered unique topic names and {thread_id: name} mapping."""
    id_to_name = _build_thread_title_map(topics_df)
    general_title = get_general_topic_title(topics_df)
    id_to_name.setdefault(GENERAL_THREAD_ID, general_title)

    names: list[str] = []
    seen: set[str] = set()

    def _add(name: str) -> None:
        if name and name not in seen:
            seen.add(name)
            names.append(name)

    if topics_df is not None and not topics_df.empty:
        for _, row in topics_df.iterrows():
            tid = row.get("thread_id")
            if tid is not None and not pd.isna(tid) and int(tid) in id_to_name:
                _add(id_to_name[int(tid)])
    _add(general_title)

    if chat_df is not None and not chat_df.empty:
        if "thread_id" in chat_df.columns:
            numeric_tid = pd.to_numeric(chat_df["thread_id"], errors="coerce")
            for tid in numeric_tid.dropna().astype(int).unique():
                name = id_to_name.setdefault(int(tid), f"Topic #{int(tid)}")
                _add(name)
            has_null_tid = numeric_tid.isna()
        else:
            has_null_tid = pd.Series(True, index=chat_df.index)

        effective_cutoff = cutoff_ts if cutoff_ts is not None else get_topics_cutoff_timestamp(chat_df, topics_df)
        if effective_cutoff is not None and "timestamp" in chat_df.columns and has_null_tid.any():
            cutoff_utc = _to_utc_timestamp(effective_cutoff)
            ts_utc = _utc_series(chat_df.loc[has_null_tid, "timestamp"])
            if cutoff_utc is not None and (ts_utc.notna() & (ts_utc < cutoff_utc)).any():
                _add(PRE_TOPICS_LABEL)

    return names, id_to_name


def _match_single_topic_token(
    token: str,
    available_names: list[str],
    id_to_name: dict[int, str],
    general_title: str,
) -> tuple[str | None, str]:
    """Match a single topic token against available topics. Returns (matched_name, error_reason)."""
    stripped = token.strip()
    if stripped == "":
        return None, "empty"

    if stripped.isdigit():
        tid = int(stripped)
        if tid in id_to_name:
            return id_to_name[tid], ""
        return None, "unknown"

    lowered = stripped.lower()
    if lowered == "general":
        return general_title, ""
    if lowered in ("pre-topics", "pretopics") and PRE_TOPICS_LABEL in available_names:
        return PRE_TOPICS_LABEL, ""

    exact_matches = [name for name in available_names if name.lower() == lowered]
    if len(exact_matches) == 1:
        return exact_matches[0], ""

    norm_token = strip_emojis_and_normalize(stripped)
    if norm_token:
        norm_exact = [name for name in available_names if strip_emojis_and_normalize(name) == norm_token]
        if len(norm_exact) == 1:
            return norm_exact[0], ""
        if len(norm_exact) > 1:
            return None, f"Ambiguous topic '{stripped}', matches: {', '.join(norm_exact)}"

        substr_matches = [name for name in available_names if norm_token in strip_emojis_and_normalize(name)]
        if len(substr_matches) == 1:
            return substr_matches[0], ""
        if len(substr_matches) > 1:
            return None, f"Ambiguous topic '{stripped}', matches: {', '.join(substr_matches)}"

    return None, "unknown"


def resolve_topic_selection(
    raw_value: str | None,
    topics_df: pd.DataFrame | None,
    chat_df: pd.DataFrame | None,
    current_thread_id: int | None,
    *,
    bare_means_group: bool,
    force_group_by_topic: bool = False,
    cutoff_ts: pd.Timestamp | None = None,
) -> TopicSelectionResult:
    """Resolve --topici raw argument into selected topic names, grouping flag, or validation error."""
    available_names, id_to_name = get_available_topic_names(chat_df, topics_df, cutoff_ts=cutoff_ts)
    general_title = get_general_topic_title(topics_df)

    raw = "" if raw_value is None else str(raw_value).strip()
    if raw == "":
        if force_group_by_topic or bare_means_group:
            return TopicSelectionResult(selected_topics=[], group_by_topic=True)

        if current_thread_id is None or int(current_thread_id) == GENERAL_THREAD_ID:
            return TopicSelectionResult(selected_topics=[general_title], group_by_topic=False)

        tid = int(current_thread_id)
        topic_name = id_to_name.get(tid, f"Topic #{tid}")
        return TopicSelectionResult(selected_topics=[topic_name], group_by_topic=False)

    raw_tokens = [tok.strip() for tok in raw.split(",")]
    if any(tok == "" for tok in raw_tokens):
        return TopicSelectionResult(selected_topics=[], group_by_topic=False, error="Topic list contains an empty entry.")

    resolved: list[str] = []
    seen: set[str] = set()
    unknown_tokens: list[str] = []

    for token in raw_tokens:
        matched, err_reason = _match_single_topic_token(token, available_names, id_to_name, general_title)
        if err_reason == "unknown":
            unknown_tokens.append(token)
            continue
        if err_reason:
            return TopicSelectionResult(selected_topics=[], group_by_topic=False, error=err_reason)
        if matched is not None and matched not in seen:
            seen.add(matched)
            resolved.append(matched)

    if unknown_tokens:
        avail_str = ", ".join(available_names) if available_names else "none"
        return TopicSelectionResult(
            selected_topics=[],
            group_by_topic=False,
            error=f"Unknown topic(s): {', '.join(unknown_tokens)}. Available topics: {avail_str}",
        )

    group_by_topic = True if force_group_by_topic else (len(resolved) >= 2 if bare_means_group else False)
    return TopicSelectionResult(selected_topics=resolved, group_by_topic=group_by_topic)

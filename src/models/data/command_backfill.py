"""Backfill and repair helpers for commands_usage from cleaned_chat_history."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

import pandas as pd

from src.config.constants import COMMAND_ALIAS_MAP, TIMEZONE
from src.config.enums import DBSaveMode, Table
from src.core.command_logger import COMMANDS_USAGE_COLUMNS, canonicalize_command_name, serialize_command_params
from src.models.db.db import DB

log = logging.getLogger(__name__)

COMMAND_PATTERN = re.compile(r"^/([A-Za-z0-9_]+)(?:@([A-Za-z0-9_]+))?(?:\s+(.*))?$", re.DOTALL)
DEFAULT_BOT_USERNAMES: frozenset[str] = frozenset({"ozajaszbot", "ozjaszbot"})
SHIFT_OFFSETS_SECONDS: tuple[int, ...] = (3600, 7200)

REGISTERED_COMMANDS: frozenset[str] = frozenset(
    {
        "all",
        "ozjasz",
        "europejskafirma",
        "boczek",
        "bartosiak",
        "tvp",
        "tvp_latest",
        "tusk",
        "walesa",
        "starababa",
        "help",
        "bible",
        "koran",
        "handlowa",
        "biblestats",
        "remindme",
        "remind",
        "commands",
        "summary",
        "kiepscy",
        "kiepscyurl",
        "getcredits",
        "gift",
        "creditleaderboard",
        "betleaderboard",
        "betstats",
        "stealleaderboard",
        "bet",
        "steal",
        "stealgraph",
        "quiz",
        "guesscity",
        "guessperson",
        "guessflag",
        "guesscapital",
        "guesstopcountries",
        "guesstopcities",
        "wordle",
        "tournament",
        "poker",
        "topmessages",
        "sadmessages",
        "topmemes",
        "sadmemes",
        "topvideos",
        "topgifs",
        "topaudio",
        "recap",
        "sadrecap",
        "lastmessages",
        "displayusers",
        "setusername",
        "addnickname",
        "fun",
        "wholesome",
        "funchart",
        "spamchart",
        "topicispamchart",
        "likechart",
        "commandschart",
        "monologuechart",
        "relgraph",
        "cwel",
        "topcwel",
        "wordstats",
        "play",
    }
)


@dataclass
class BackfillSummary:
    """Summary counters produced by a backfill run."""

    chat_commands_found: int = 0
    skipped_unknown: int = 0
    skipped_other_bot: int = 0
    skipped_duplicates: int = 0
    shifted_rows_found: int = 0
    shifted_rows_fixed: int = 0
    alias_rows_found: int = 0
    alias_rows_normalized: int = 0
    existing_rows_to_enrich: int = 0
    existing_rows_enriched: int = 0
    rows_to_insert: int = 0
    rows_inserted: int = 0


def parse_chat_command(
    text: str | None,
    known_commands: set[str] | frozenset[str],
    bot_usernames: set[str] | frozenset[str] | None = None,
) -> tuple[str, list[str], str] | None:
    """Parse a chat message into (canonical_command, args_tokens, status).

    Returns a tuple (canonical_name, args_list, "ok") for valid bot commands,
    or ("", [], "other_bot" | "unknown") for non-matching slash messages,
    or None if the text is not a slash command.
    """
    if not text or not isinstance(text, str):
        return None
    stripped = text.strip()
    if not stripped.startswith("/"):
        return None

    match = COMMAND_PATTERN.match(stripped)
    if not match:
        return None

    raw_cmd, mention, raw_args = match.groups()
    if mention and bot_usernames:
        allowed = {u.lower() for u in bot_usernames}
        if mention.lower() not in allowed:
            return "", [], "other_bot"

    canonical_known = {canonicalize_command_name(c) for c in known_commands}
    canonical = canonicalize_command_name(raw_cmd)
    if canonical not in canonical_known:
        return "", [], "unknown"

    args = raw_args.split() if raw_args else []
    return canonical, args, "ok"


def _to_utc_ns(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, format="ISO8601", utc=True)


def extract_chat_commands(
    chat_df: pd.DataFrame,
    known_commands: set[str] | frozenset[str],
    bot_usernames: set[str] | frozenset[str] | None = DEFAULT_BOT_USERNAMES,
) -> tuple[pd.DataFrame, int, int]:
    """Extract candidate command rows from cleaned_chat_history.

    Returns (candidates_df, skipped_unknown, skipped_other_bot).
    """
    if chat_df is None or chat_df.empty:
        empty = pd.DataFrame(columns=COMMANDS_USAGE_COLUMNS)
        empty["timestamp"] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
        empty["thread_id"] = pd.Series(dtype="Int64")
        return empty, 0, 0

    rows: list[dict] = []
    skipped_unknown = 0
    skipped_other_bot = 0

    texts = chat_df["text"].tolist()
    timestamps = chat_df["timestamp"].tolist()
    user_ids = chat_df["user_id"].tolist()
    thread_ids = chat_df["thread_id"].tolist() if "thread_id" in chat_df.columns else [None] * len(chat_df)

    for text, ts, user_id, thread_id in zip(texts, timestamps, user_ids, thread_ids, strict=False):
        parsed = parse_chat_command(text, known_commands, bot_usernames=bot_usernames)
        if parsed is None:
            continue
        canonical, args, status = parsed
        if status == "other_bot":
            skipped_other_bot += 1
            continue
        if status == "unknown":
            skipped_unknown += 1
            continue
        rows.append(
            {
                "timestamp": ts,
                "user_id": int(user_id),
                "command_name": canonical,
                "params": serialize_command_params(canonical, args),
                "thread_id": None if pd.isna(thread_id) else int(thread_id),
            }
        )

    if not rows:
        empty = pd.DataFrame(columns=COMMANDS_USAGE_COLUMNS)
        empty["timestamp"] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
        empty["thread_id"] = pd.Series(dtype="Int64")
        return empty, skipped_unknown, skipped_other_bot

    result = pd.DataFrame(rows, columns=COMMANDS_USAGE_COLUMNS)
    result["timestamp"] = pd.to_datetime(result["timestamp"], format="ISO8601", utc=True).dt.tz_convert(TIMEZONE)
    result["thread_id"] = pd.to_numeric(result["thread_id"], errors="coerce").astype("Int64")
    return result, skipped_unknown, skipped_other_bot


def _build_group_index(df: pd.DataFrame) -> dict[tuple[int, str], list[tuple[int, pd.Timestamp]]]:
    groups: dict[tuple[int, str], list[tuple[int, pd.Timestamp]]] = {}
    if df is None or df.empty:
        return groups
    ts_utc = _to_utc_ns(df["timestamp"])
    for idx, user_id, cmd_name, ts in zip(df.index, df["user_id"], df["command_name"], ts_utc, strict=False):
        key = (int(user_id), canonicalize_command_name(str(cmd_name)))
        groups.setdefault(key, []).append((int(idx), ts))
    for key in groups:
        groups[key].sort(key=lambda item: item[1])
    return groups


def _find_best_match(
    target_ts: pd.Timestamp,
    candidates: list[tuple[int, pd.Timestamp]],
    used_ids: set[int],
    offsets: tuple[int, ...],
    tolerance_seconds: int,
) -> tuple[int, pd.Timestamp, float] | None:
    best: tuple[int, pd.Timestamp, float] | None = None
    for cand_id, cand_ts in candidates:
        if cand_id in used_ids:
            continue
        diff = (target_ts - cand_ts).total_seconds()
        for offset in offsets:
            err = abs(diff - offset)
            if err <= tolerance_seconds and (best is None or err < best[2]):
                best = (cand_id, cand_ts, err)
    return best


def detect_shifted_timestamps(
    existing_df: pd.DataFrame,
    chat_cmds_df: pd.DataFrame,
    tolerance_seconds: int = 10,
) -> list[tuple[int, pd.Timestamp, pd.Timestamp]]:
    """Detect existing commands_usage rows shifted forward by +1h/+2h due to naive datetime.now() UTC bug.

    Returns a list of (row_id, old_timestamp, corrected_timestamp) tuples.
    """
    if existing_df is None or existing_df.empty or chat_cmds_df is None or chat_cmds_df.empty:
        return []

    chat_groups = _build_group_index(chat_cmds_df)
    used_exact_chat_idx: set[int] = set()
    used_shifted_chat_idx: set[int] = set()

    existing_ts_utc = _to_utc_ns(existing_df["timestamp"])
    unmatched: list[tuple[int, int, str, pd.Timestamp, pd.Timestamp]] = []

    id_col = existing_df["id"].tolist() if "id" in existing_df.columns else list(existing_df.index)
    for row_id, user_id, cmd_name, raw_ts, ts_utc in zip(
        id_col, existing_df["user_id"], existing_df["command_name"], existing_df["timestamp"], existing_ts_utc, strict=False
    ):
        key = (int(user_id), canonicalize_command_name(str(cmd_name)))
        cands = chat_groups.get(key)
        if not cands:
            continue
        exact = _find_best_match(ts_utc, cands, used_exact_chat_idx, (0,), tolerance_seconds)
        if exact is not None:
            used_exact_chat_idx.add(exact[0])
            continue
        unmatched.append((int(row_id), key[0], key[1], raw_ts, ts_utc))

    used_shifted_chat_idx.update(used_exact_chat_idx)
    fixes: list[tuple[int, pd.Timestamp, pd.Timestamp]] = []
    for row_id, user_id, canonical_cmd, old_ts, ts_utc in unmatched:
        cands = chat_groups.get((user_id, canonical_cmd), [])
        shifted = _find_best_match(ts_utc, cands, used_shifted_chat_idx, SHIFT_OFFSETS_SECONDS, tolerance_seconds)
        if shifted is not None:
            cand_idx, cand_ts, _ = shifted
            used_shifted_chat_idx.add(cand_idx)
            fixes.append((row_id, old_ts, cand_ts.tz_convert(TIMEZONE)))

    return fixes


def find_missing_command_rows(
    chat_cmds_df: pd.DataFrame,
    existing_df: pd.DataFrame,
    *,
    tolerance_seconds: int = 10,
    check_shifted_windows: bool = True,
) -> pd.DataFrame:
    """Return candidate rows from chat_cmds_df that have no 1-to-1 match in existing_df."""
    if chat_cmds_df is None or chat_cmds_df.empty:
        empty = pd.DataFrame(columns=COMMANDS_USAGE_COLUMNS)
        empty["timestamp"] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
        empty["thread_id"] = pd.Series(dtype="Int64")
        return empty

    if existing_df is None or existing_df.empty:
        return chat_cmds_df[COMMANDS_USAGE_COLUMNS].copy().reset_index(drop=True)

    existing_groups = _build_group_index(existing_df)
    used_existing_idx: set[int] = set()
    missing_indices: list[int] = []

    offsets: tuple[int, ...] = (0, *SHIFT_OFFSETS_SECONDS) if check_shifted_windows else (0,)
    chat_ts_utc = _to_utc_ns(chat_cmds_df["timestamp"])

    for idx, user_id, cmd_name, ts_utc in zip(
        chat_cmds_df.index, chat_cmds_df["user_id"], chat_cmds_df["command_name"], chat_ts_utc, strict=False
    ):
        key = (int(user_id), canonicalize_command_name(str(cmd_name)))
        cands = existing_groups.get(key)
        if not cands:
            missing_indices.append(int(idx))
            continue

        # Match existing_ts - chat_ts in offsets, so pass negated diff check by searching existing_ts against chat_ts
        best: tuple[int, float] | None = None
        for ex_idx, ex_ts in cands:
            if ex_idx in used_existing_idx:
                continue
            diff = (ex_ts - ts_utc).total_seconds()
            for offset in offsets:
                err = abs(diff - offset)
                if err <= tolerance_seconds and (best is None or err < best[1]):
                    best = (ex_idx, err)
        if best is not None:
            used_existing_idx.add(best[0])
        else:
            missing_indices.append(int(idx))

    if not missing_indices:
        empty = pd.DataFrame(columns=COMMANDS_USAGE_COLUMNS)
        empty["timestamp"] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
        empty["thread_id"] = pd.Series(dtype="Int64")
        return empty

    return chat_cmds_df.loc[missing_indices, COMMANDS_USAGE_COLUMNS].copy().reset_index(drop=True)


def _apply_shifted_timestamp_fixes(db: DB, fixes: list[tuple[int, pd.Timestamp, pd.Timestamp]]) -> int:
    fixed = 0
    for row_id, _old_ts, new_ts in fixes:
        iso_ts = new_ts.isoformat()
        cur = db.conn.execute(
            "UPDATE OR IGNORE commands_usage SET [timestamp] = ? WHERE id = ?",
            (iso_ts, row_id),
        )
        if cur.rowcount > 0:
            fixed += 1
    db.conn.commit()
    return fixed


def _find_alias_rows(existing_df: pd.DataFrame) -> list[tuple[int, str, str]]:
    if existing_df is None or existing_df.empty:
        return []
    id_col = existing_df["id"].tolist() if "id" in existing_df.columns else list(existing_df.index)
    aliases: list[tuple[int, str, str]] = []
    for row_id, cmd_name in zip(id_col, existing_df["command_name"], strict=False):
        raw = str(cmd_name)
        canonical = canonicalize_command_name(raw)
        if raw in COMMAND_ALIAS_MAP or raw != canonical:
            aliases.append((int(row_id), raw, canonical))
    return aliases


def _apply_alias_normalization(db: DB, alias_rows: list[tuple[int, str, str]]) -> int:
    normalized = 0
    for row_id, _old_name, canonical in alias_rows:
        cur = db.conn.execute(
            "UPDATE OR IGNORE commands_usage SET command_name = ? WHERE id = ?",
            (canonical, row_id),
        )
        if cur.rowcount > 0:
            normalized += 1
    db.conn.commit()
    return normalized


def find_existing_rows_to_enrich(
    existing_df: pd.DataFrame,
    chat_cmds_df: pd.DataFrame,
    *,
    tolerance_seconds: int = 10,
    check_shifted_windows: bool = True,
) -> list[tuple[int, str | None, int | None]]:
    """Find matched existing commands_usage rows with NULL params or thread_id that can be filled from chat history."""
    if existing_df is None or existing_df.empty or chat_cmds_df is None or chat_cmds_df.empty:
        return []

    chat_groups = _build_group_index(chat_cmds_df)
    used_chat_idx: set[int] = set()
    offsets: tuple[int, ...] = (0, *SHIFT_OFFSETS_SECONDS) if check_shifted_windows else (0,)

    existing_ts_utc = _to_utc_ns(existing_df["timestamp"])
    id_col = existing_df["id"].tolist() if "id" in existing_df.columns else list(existing_df.index)
    ex_params_col = existing_df["params"].tolist() if "params" in existing_df.columns else [None] * len(existing_df)
    ex_thread_col = existing_df["thread_id"].tolist() if "thread_id" in existing_df.columns else [None] * len(existing_df)

    chat_params_map = chat_cmds_df["params"].to_dict() if "params" in chat_cmds_df.columns else {}
    chat_thread_map = chat_cmds_df["thread_id"].to_dict() if "thread_id" in chat_cmds_df.columns else {}

    enrichments: list[tuple[int, str | None, int | None]] = []
    for row_id, user_id, cmd_name, ts_utc, ex_params, ex_thread in zip(
        id_col, existing_df["user_id"], existing_df["command_name"], existing_ts_utc, ex_params_col, ex_thread_col, strict=False
    ):
        key = (int(user_id), canonicalize_command_name(str(cmd_name)))
        cands = chat_groups.get(key)
        if not cands:
            continue
        match = _find_best_match(ts_utc, cands, used_chat_idx, offsets, tolerance_seconds)
        if match is None:
            continue
        cand_idx, _cand_ts, _err = match
        used_chat_idx.add(cand_idx)

        chat_params = chat_params_map.get(cand_idx)
        chat_thread = chat_thread_map.get(cand_idx)

        new_params = str(chat_params) if (pd.isna(ex_params) and pd.notna(chat_params)) else None
        new_thread = int(chat_thread) if (pd.isna(ex_thread) and pd.notna(chat_thread)) else None
        if new_params is not None or new_thread is not None:
            enrichments.append((int(row_id), new_params, new_thread))

    return enrichments


def _apply_existing_enrichment(db: DB, enrichments: list[tuple[int, str | None, int | None]]) -> int:
    updated = 0
    for row_id, new_params, new_thread in enrichments:
        cur = db.conn.execute(
            "UPDATE commands_usage SET params = COALESCE(params, ?), thread_id = COALESCE(thread_id, ?) WHERE id = ?",
            (new_params, new_thread, row_id),
        )
        if cur.rowcount > 0:
            updated += 1
    db.conn.commit()
    return updated


def backfill_commands_usage(
    db: DB,
    known_commands: set[str] | frozenset[str] = REGISTERED_COMMANDS,
    *,
    dry_run: bool = True,
    fix_shifted_timestamps: bool = False,
    normalize_aliases: bool = False,
    enrich_existing: bool = True,
    tolerance_seconds: int = 10,
    bot_usernames: set[str] | frozenset[str] | None = DEFAULT_BOT_USERNAMES,
) -> BackfillSummary:
    """Backfill missing commands_usage rows from cleaned_chat_history and optionally repair legacy rows."""
    summary = BackfillSummary()

    chat_df = db.load_table(Table.CLEANED_CHAT_HISTORY)
    existing_df = db.load_table(Table.COMMANDS_USAGE)

    chat_cmds_df, skipped_unknown, skipped_other_bot = extract_chat_commands(chat_df, known_commands, bot_usernames=bot_usernames)
    summary.chat_commands_found = len(chat_cmds_df)
    summary.skipped_unknown = skipped_unknown
    summary.skipped_other_bot = skipped_other_bot

    shifted_fixes = detect_shifted_timestamps(existing_df, chat_cmds_df, tolerance_seconds=tolerance_seconds)
    summary.shifted_rows_found = len(shifted_fixes)
    if fix_shifted_timestamps and not dry_run and shifted_fixes:
        summary.shifted_rows_fixed = _apply_shifted_timestamp_fixes(db, shifted_fixes)
        existing_df = db.load_table(Table.COMMANDS_USAGE)

    alias_rows = _find_alias_rows(existing_df)
    summary.alias_rows_found = len(alias_rows)
    if normalize_aliases and not dry_run and alias_rows:
        summary.alias_rows_normalized = _apply_alias_normalization(db, alias_rows)
        existing_df = db.load_table(Table.COMMANDS_USAGE)

    check_shifted = not (fix_shifted_timestamps and not dry_run)
    if enrich_existing:
        enrichments = find_existing_rows_to_enrich(
            existing_df,
            chat_cmds_df,
            tolerance_seconds=tolerance_seconds,
            check_shifted_windows=check_shifted,
        )
        summary.existing_rows_to_enrich = len(enrichments)
        if not dry_run and enrichments:
            summary.existing_rows_enriched = _apply_existing_enrichment(db, enrichments)

    missing_df = find_missing_command_rows(
        chat_cmds_df,
        existing_df,
        tolerance_seconds=tolerance_seconds,
        check_shifted_windows=check_shifted,
    )
    summary.rows_to_insert = len(missing_df)
    summary.skipped_duplicates = summary.chat_commands_found - summary.rows_to_insert

    if not dry_run and not missing_df.empty:
        before = db.count_rows(Table.COMMANDS_USAGE)
        db.save_dataframe(missing_df, Table.COMMANDS_USAGE, DBSaveMode.APPEND)
        after = db.count_rows(Table.COMMANDS_USAGE)
        summary.rows_inserted = after - before

    return summary

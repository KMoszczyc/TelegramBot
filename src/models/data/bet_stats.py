import html
import json
import uuid
from bisect import bisect_left
from collections import Counter, defaultdict
from dataclasses import dataclass
from enum import Enum
from fractions import Fraction

import pandas as pd
from telegram import InlineKeyboardButton, InlineKeyboardMarkup

import src.stats.utils as stats_utils
from src.config.constants import BETSTATS_CALLBACK_PREFIX, ROULETTE_COLORS, ROULETTE_NUMBERS, TIMEZONE
from src.config.enums import CreditActionType
from src.core.command_logger import canonicalize_command_name
from src.core.credit_amount import CreditAmount
from src.models.data.command_args import CommandArgs
from src.models.games.roulette import placement_from_metadata_dict

PLAYABLE_BET_TYPES: frozenset[str] = frozenset(
    {"red", "black", "green", "odd", "even", "high", "low", "single_number", "dozen", "column", "multi"}
)
STANDARD_BET_TYPES: frozenset[str] = frozenset({"red", "black", "green", "odd", "even", "high", "low"})
EVEN_MONEY_BET_TYPES: frozenset[str] = frozenset({"red", "black", "odd", "even", "high", "low"})
HIGH_PAYOUT_BET_TYPES: frozenset[str] = frozenset({"green", "single_number"})
BET_TYPE_BADGES: dict[str, str] = {
    "green": "🟢 green",
    "red": "🔴 red",
    "black": "⚫ black",
    "even": "⚪ even",
    "odd": "🟣 odd",
    "high": "🔼 high",
    "low": "🔽 low",
    "single_number": "🎯 num",
    "dozen": "🔢 dozen",
    "column": "📊 col",
    "multi": "🎲 multi",
}
SHIFT_OFFSETS_SECONDS: tuple[int, ...] = (3600, -3600, 7200, -7200)
NORMALIZED_BET_COLUMNS: list[str] = [
    "timestamp",
    "user_id",
    "bet_type",
    "bet_size",
    "base_change",
    "critical_change",
    "profit",
    "won",
    "has_critical",
    "critical_event",
    "all_in",
    "rolled_number",
    "rolled_result",
    "pure_win_prob",
    "pure_expected_profit",
]
COMPACT_SUFFIXES: tuple[tuple[int, str], ...] = (
    (12, "T"),
    (9, "B"),
    (6, "M"),
    (3, "k"),
)
MAX_CAPTION_LENGTH = 1024
TABLE_WIDTH = 43


class BetStatsView(Enum):
    """Supported interactive views for /betstats."""

    STATS = "stats"
    CHART = "chart"


@dataclass(frozen=True)
class BetTypeRow:
    """Aggregated statistics for a single roulette bet type."""

    bet_type: str
    bets: int
    share_pct: float
    wins: int
    win_rate_pct: float
    expected_win_rate_pct: float
    bet_sum: int
    profit: int
    profit_pct: float
    expected_profit: Fraction


@dataclass(frozen=True)
class StreakAndExtremes:
    """Per-user 1:1 streak records, green drought, and single-spin extremes."""

    has_even_money_bets: bool
    longest_win_streak: int
    longest_win_user_id: int | None
    longest_loss_streak: int
    longest_loss_user_id: int | None
    max_green_drought: int
    max_green_drought_user_id: int | None
    max_win: int
    max_win_user_id: int | None
    max_loss: int
    max_loss_user_id: int | None
    max_bet: int
    max_bet_user_id: int | None


@dataclass(frozen=True)
class AllInSummary:
    """Aggregate and top-user statistics for all-in bets."""

    count: int
    share_pct: float
    wins: int
    win_rate_pct: float
    profit: int
    top_users: list[tuple[int, int, float]]


@dataclass(frozen=True)
class WheelRollInsights:
    """Color frequencies and hottest rolled numbers from forward-looking metadata."""

    tracked_rolls: int
    total_spins: int
    red_pct: float
    black_pct: float
    green_pct: float
    hot_numbers: list[tuple[int, int]]


@dataclass(frozen=True)
class BetStatsSpinPoint:
    """Chronological per-spin point used for cumulative chart plotting."""

    spin_index: int
    timestamp: pd.Timestamp
    user_id: int
    bet_type: str
    bet_size: int
    profit: int
    expected_profit: Fraction
    won: bool


@dataclass(frozen=True)
class BetStatsReport:
    """Complete computed report backing /betstats text and chart views."""

    total_bets: int
    total_wins: int
    win_rate_pct: float
    expected_win_rate_pct: float
    total_bet_sum: int
    total_profit: int
    expected_profit: Fraction
    luck_delta: Fraction
    overall_profit_pct: float
    critical_count: int
    critical_net: int
    rows: list[BetTypeRow]
    streaks: StreakAndExtremes
    all_in: AllInSummary
    wheel_rolls: WheelRollInsights | None
    spins: list[BetStatsSpinPoint]


@dataclass
class BetStatsSession:
    """Interactive session state cached in BotState for /betstats view toggling."""

    session_id: str
    headline: str
    show_usernames: bool
    users_map: dict[int, str]
    report: BetStatsReport
    active_view: BetStatsView = BetStatsView.STATS
    chart_path: str | None = None
    is_media_message: bool = False


def get_pure_wheel_win_prob(bet_type: str) -> Fraction:
    """Return the exact pure-wheel win probability for a bet type using bot constants."""
    total_slots = len(ROULETTE_NUMBERS)
    if total_slots == 0:
        return Fraction(0, 1)

    normalized = bet_type.strip().lower()
    match normalized:
        case "red" | "black" | "green":
            wins = sum(1 for n in ROULETTE_NUMBERS if ROULETTE_COLORS[n] == normalized)
        case "odd":
            wins = sum(1 for n in ROULETTE_NUMBERS if n != 0 and n % 2 == 1)
        case "even":
            wins = sum(1 for n in ROULETTE_NUMBERS if n != 0 and n % 2 == 0)
        case "high":
            wins = sum(1 for n in ROULETTE_NUMBERS if n > 18)
        case "low":
            wins = sum(1 for n in ROULETTE_NUMBERS if 1 <= n <= 18)
        case "dozen" | "column":
            wins = 12
        case "single_number":
            wins = 1
        case _:
            return Fraction(0, 1)
    return Fraction(wins, total_slots)


def get_pure_wheel_payout_multiplier(bet_type: str) -> int:
    """Return the pure-wheel profit multiplier (excluding critical events) for a bet type."""
    normalized = bet_type.strip().lower()
    if normalized in {"green", "single_number"}:
        return 35
    if normalized in {"dozen", "column"}:
        return 2
    return 1


def compute_pure_expected_profit(bet_type: str, bet_size: int) -> Fraction:
    """Return exact expected profit for a bet using pure bot wheel odds."""
    win_prob = get_pure_wheel_win_prob(bet_type)
    multiplier = get_pure_wheel_payout_multiplier(bet_type)
    return int(bet_size) * (win_prob * multiplier - (1 - win_prob))


def compute_spin_pure_wheel_metrics(
    bet_type: str,
    bet_size: int,
    metadata: dict | None = None,
) -> tuple[Fraction, Fraction]:
    """Compute exact (win_prob, expected_profit) for a single spin across all 37 wheel slots."""
    raw_bets = metadata.get("bets") if isinstance(metadata, dict) else None
    if isinstance(raw_bets, list) and raw_bets:
        parsed_bets = [placement_from_metadata_dict(entry) for entry in raw_bets]
        if all(placement is not None and stake > 0 for placement, stake in parsed_bets):
            total_slots = len(ROULETTE_NUMBERS)
            if total_slots > 0:
                nets = [
                    sum(stake * placement.evaluate(n)[1] for placement, stake in parsed_bets if placement is not None)
                    for n in ROULETTE_NUMBERS
                ]
                win_prob = Fraction(sum(1 for net_n in nets if net_n > 0), total_slots)
                expected_profit = Fraction(sum(nets), total_slots)
                return win_prob, expected_profit

    normalized = bet_type.strip().lower()
    if normalized == "multi":
        return Fraction(18, 37), Fraction(-int(bet_size), 37)
    return get_pure_wheel_win_prob(normalized), compute_pure_expected_profit(normalized, bet_size)


def parse_bet_metadata(raw_metadata: object) -> dict:
    """Safely parse a credit_history metadata cell (dict or JSON string) into a dict."""
    if raw_metadata is None:
        return {}
    if isinstance(raw_metadata, dict):
        return dict(raw_metadata)
    if not isinstance(raw_metadata, str):
        try:
            if pd.isna(raw_metadata):
                return {}
        except (TypeError, ValueError):
            pass
        return {}

    text = raw_metadata.strip()
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except (json.JSONDecodeError, TypeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def derive_bet_size(bet_type: str, base_change: int, won: bool, metadata: dict) -> int:
    """Return the wagered amount from metadata when present, else derive from base_change."""
    if "bet_size" in metadata and metadata["bet_size"] is not None:
        try:
            return abs(int(metadata["bet_size"]))
        except (TypeError, ValueError):
            pass

    base_int = int(base_change)
    normalized = bet_type.strip().lower()
    if won and base_int > 0:
        if normalized in {"green", "single_number"}:
            return base_int // 35
        if normalized in {"dozen", "column"}:
            return base_int // 2
    return abs(base_int)


def parse_bet_command_all_in(params_raw: object) -> str | None:
    """Extract normalized bet_type if commands_usage params represent an all-in /bet command."""
    parsed = parse_bet_metadata(params_raw)
    args = parsed.get("args")
    if not isinstance(args, list):
        return None

    pos_tokens = [str(token).strip().lower() for token in args if isinstance(token, str) and not str(token).strip().startswith("-")]
    if len(pos_tokens) < 2:
        return None

    first, second = pos_tokens[0], pos_tokens[1]
    if first == "all" and second in STANDARD_BET_TYPES:
        return second
    if second == "all" and first in STANDARD_BET_TYPES:
        return first
    return None


def _is_missing_bet_type(value: object) -> bool:
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    text = str(value).strip().lower()
    return text in {"", "none"}


def _to_utc_ns(ts: pd.Timestamp) -> int:
    ts = ts.tz_localize(TIMEZONE) if ts.tzinfo is None else ts.tz_convert("UTC")
    return int(ts.value)


def _find_nearest_unused(
    target_ns: int,
    candidates: list[tuple[int, int]],
    used_indices: set[int],
    tolerance_ns: int,
) -> tuple[int, int] | None:
    """Return (candidate_idx, abs_delta_ns) for closest unused candidate within tolerance."""
    if not candidates:
        return None
    pos = bisect_left(candidates, (target_ns, -1))
    best: tuple[int, int] | None = None
    for step_dir in (-1, 1):
        idx = pos - 1 if step_dir == -1 else pos
        while 0 <= idx < len(candidates):
            cand_ns, cand_id = candidates[idx]
            delta = abs(cand_ns - target_ns)
            if delta > tolerance_ns:
                break
            if cand_id not in used_indices and (best is None or delta < best[1]):
                best = (cand_id, delta)
            idx += step_dir
    return best


def match_historical_all_ins(
    spins: list[dict],
    commands_usage_df: pd.DataFrame | None,
    tolerance_seconds: float = 20.0,
) -> list[bool]:
    """Resolve all_in flags using metadata when present, else 1-to-1 commands_usage matching."""
    results = [False] * len(spins)
    unmatched_indices: list[int] = []

    for idx, spin in enumerate(spins):
        meta = spin.get("metadata") or {}
        if "all_in" in meta and meta["all_in"] is not None:
            results[idx] = bool(meta["all_in"])
        else:
            unmatched_indices.append(idx)

    if not unmatched_indices or commands_usage_df is None or commands_usage_df.empty:
        return results

    required_cols = {"timestamp", "user_id", "command_name", "params"}
    if not required_cols.issubset(commands_usage_df.columns):
        return results

    cmd_groups: dict[tuple[int, str], list[tuple[int, int]]] = defaultdict(list)
    cmd_timestamps = pd.to_datetime(commands_usage_df["timestamp"], format="ISO8601", utc=True, errors="coerce")
    for cand_idx, (user_id, cmd_name, params, cmd_ts) in enumerate(
        zip(
            commands_usage_df["user_id"],
            commands_usage_df["command_name"],
            commands_usage_df["params"],
            cmd_timestamps,
            strict=False,
        )
    ):
        if pd.isna(cmd_ts) or canonicalize_command_name(str(cmd_name)) != "bet":
            continue
        bet_type = parse_bet_command_all_in(params)
        if bet_type is None:
            continue
        cmd_groups[(int(user_id), bet_type)].append((int(cmd_ts.value), cand_idx))

    if not cmd_groups:
        return results

    for cand_list in cmd_groups.values():
        cand_list.sort()

    tolerance_ns = int(tolerance_seconds * 1_000_000_000)
    used_cand_ids: set[int] = set()
    still_unmatched: list[int] = []

    for idx in unmatched_indices:
        spin = spins[idx]
        key = (int(spin["user_id"]), spin["bet_type"])
        match = _find_nearest_unused(_to_utc_ns(spin["timestamp"]), cmd_groups.get(key, []), used_cand_ids, tolerance_ns)
        if match is not None:
            used_cand_ids.add(match[0])
            results[idx] = True
        else:
            still_unmatched.append(idx)

    for idx in still_unmatched:
        spin = spins[idx]
        key = (int(spin["user_id"]), spin["bet_type"])
        candidates = cmd_groups.get(key, [])
        if not candidates:
            continue
        base_ns = _to_utc_ns(spin["timestamp"])
        best_match: tuple[int, int] | None = None
        for offset_sec in SHIFT_OFFSETS_SECONDS:
            target_ns = base_ns - offset_sec * 1_000_000_000
            cand = _find_nearest_unused(target_ns, candidates, used_cand_ids, tolerance_ns)
            if cand is not None and (best_match is None or cand[1] < best_match[1]):
                best_match = cand
        if best_match is not None:
            used_cand_ids.add(best_match[0])
            results[idx] = True

    return results


def _empty_normalized_df() -> pd.DataFrame:
    return pd.DataFrame(columns=NORMALIZED_BET_COLUMNS)


def normalize_bet_history(
    credit_history_df: pd.DataFrame | None,
    commands_usage_df: pd.DataFrame | None = None,
    pair_window_seconds: float = 5.0,
) -> pd.DataFrame:
    """Normalize credit_history bet rows by merging legacy NULL critical events and deriving fields."""
    if credit_history_df is None or credit_history_df.empty:
        return _empty_normalized_df()

    bet_df = credit_history_df[credit_history_df["action_type"] == CreditActionType.BET.value].copy()
    if bet_df.empty:
        return _empty_normalized_df()

    bet_df["timestamp"] = pd.to_datetime(bet_df["timestamp"], format="ISO8601", utc=True).dt.tz_convert(TIMEZONE)
    sort_cols = ["timestamp", "id"] if "id" in bet_df.columns else ["timestamp"]
    bet_df = bet_df.sort_values(sort_cols, kind="mergesort")

    spins: list[dict] = []
    last_open_spin_idx: dict[int, int] = {}
    has_metadata_col = "metadata" in bet_df.columns

    for row_tuple in bet_df.itertuples(index=False):
        user_id = int(row_tuple.user_id)
        ts = row_tuple.timestamp
        raw_bet_type = row_tuple.bet_type
        total_change = int(row_tuple.credit_change)

        if _is_missing_bet_type(raw_bet_type):
            parent_idx = last_open_spin_idx.pop(user_id, None)
            if parent_idx is None:
                continue
            parent = spins[parent_idx]
            elapsed = (ts - parent["timestamp"]).total_seconds()
            if 0 <= elapsed <= pair_window_seconds:
                parent["critical_change"] += total_change
                parent["profit"] = parent["base_change"] + parent["critical_change"]
                parent["has_critical"] = True
                parent["critical_event"] = "critical_success" if parent["won"] else "critical_failure"
            continue

        bet_type = str(raw_bet_type).strip().lower()
        raw_meta = getattr(row_tuple, "metadata", None) if has_metadata_col else None
        meta = parse_bet_metadata(raw_meta)
        won = bool(row_tuple.success)

        base_change = int(meta["base_change"]) if "base_change" in meta and meta["base_change"] is not None else total_change
        critical_change = int(meta["critical_change"]) if "critical_change" in meta and meta["critical_change"] is not None else 0

        bet_size = derive_bet_size(bet_type, base_change, won, meta)
        critical_event = meta.get("event") if meta.get("event") is not None else None
        has_critical = critical_event is not None or critical_change != 0

        rolled_number = None
        if "rolled_number" in meta and meta["rolled_number"] is not None:
            try:
                rolled_number = int(meta["rolled_number"])
            except (TypeError, ValueError):
                rolled_number = None

        rolled_result = str(meta["rolled_result"]).strip().lower() if meta.get("rolled_result") is not None else None
        pure_win_prob, pure_expected_profit = compute_spin_pure_wheel_metrics(bet_type, bet_size, meta)

        spins.append(
            {
                "timestamp": ts,
                "user_id": user_id,
                "bet_type": bet_type,
                "bet_size": bet_size,
                "base_change": base_change,
                "critical_change": critical_change,
                "profit": total_change,
                "won": won,
                "has_critical": has_critical,
                "critical_event": critical_event,
                "metadata": meta,
                "rolled_number": rolled_number,
                "rolled_result": rolled_result,
                "pure_win_prob": pure_win_prob,
                "pure_expected_profit": pure_expected_profit,
            }
        )
        if not meta:
            last_open_spin_idx[user_id] = len(spins) - 1
        else:
            last_open_spin_idx.pop(user_id, None)

    if not spins:
        return _empty_normalized_df()

    all_in_flags = match_historical_all_ins(spins, commands_usage_df)
    for spin, is_all_in in zip(spins, all_in_flags, strict=True):
        spin["all_in"] = is_all_in
        spin.pop("metadata", None)

    normalized_df = pd.DataFrame(spins, columns=NORMALIZED_BET_COLUMNS)
    for col in ("bet_size", "base_change", "critical_change", "profit"):
        normalized_df[col] = normalized_df[col].astype(object)
    return normalized_df


def compute_streaks_and_extremes(filtered_df: pd.DataFrame) -> StreakAndExtremes:
    """Compute per-user 1:1 win/loss streaks, green drought, and single-spin extremes."""
    if filtered_df.empty:
        return StreakAndExtremes(False, 0, None, 0, None, 0, None, 0, None, 0, None, 0, None)

    has_even_money_bets = False
    best_win_streak = 0
    best_win_user: int | None = None
    best_loss_streak = 0
    best_loss_user: int | None = None
    best_green_drought = 0
    best_green_user: int | None = None

    for user_id, group in filtered_df.groupby("user_id", sort=False):
        uid = int(user_id)
        cur_win = 0
        cur_loss = 0
        user_max_win = 0
        user_max_loss = 0
        cur_green_drought = 0
        user_max_green_drought = 0

        for bet_type_raw, won_raw in zip(group["bet_type"], group["won"], strict=False):
            bet_type = str(bet_type_raw).strip().lower()
            won = bool(won_raw)
            if bet_type in HIGH_PAYOUT_BET_TYPES:
                if won:
                    cur_green_drought = 0
                else:
                    cur_green_drought += 1
                    if cur_green_drought > user_max_green_drought:
                        user_max_green_drought = cur_green_drought
                continue

            if bet_type not in EVEN_MONEY_BET_TYPES:
                continue

            has_even_money_bets = True
            if won:
                cur_win += 1
                cur_loss = 0
                if cur_win > user_max_win:
                    user_max_win = cur_win
            else:
                cur_loss += 1
                cur_win = 0
                if cur_loss > user_max_loss:
                    user_max_loss = cur_loss

        if user_max_win > best_win_streak or (
            user_max_win == best_win_streak and user_max_win > 0 and (best_win_user is None or uid < best_win_user)
        ):
            best_win_streak = user_max_win
            best_win_user = uid
        if user_max_loss > best_loss_streak or (
            user_max_loss == best_loss_streak and user_max_loss > 0 and (best_loss_user is None or uid < best_loss_user)
        ):
            best_loss_streak = user_max_loss
            best_loss_user = uid
        if user_max_green_drought > best_green_drought or (
            user_max_green_drought == best_green_drought
            and user_max_green_drought > 0
            and (best_green_user is None or uid < best_green_user)
        ):
            best_green_drought = user_max_green_drought
            best_green_user = uid

    max_win = 0
    max_win_user: int | None = None
    max_loss = 0
    max_loss_user: int | None = None
    max_bet = 0
    max_bet_user: int | None = None

    for user_id, profit_raw, bet_raw in zip(filtered_df["user_id"], filtered_df["profit"], filtered_df["bet_size"], strict=False):
        uid = int(user_id)
        profit = int(profit_raw)
        bet_size = int(bet_raw)
        if profit > max_win:
            max_win = profit
            max_win_user = uid
        if profit < max_loss:
            max_loss = profit
            max_loss_user = uid
        if bet_size > max_bet:
            max_bet = bet_size
            max_bet_user = uid

    return StreakAndExtremes(
        has_even_money_bets=has_even_money_bets,
        longest_win_streak=best_win_streak,
        longest_win_user_id=best_win_user,
        longest_loss_streak=best_loss_streak,
        longest_loss_user_id=best_loss_user,
        max_green_drought=best_green_drought,
        max_green_drought_user_id=best_green_user,
        max_win=max_win,
        max_win_user_id=max_win_user,
        max_loss=max_loss,
        max_loss_user_id=max_loss_user,
        max_bet=max_bet,
        max_bet_user_id=max_bet_user,
    )


def compute_all_in_summary(filtered_df: pd.DataFrame) -> AllInSummary:
    """Compute aggregate all-in stats and Top 3 users ranked by all-in count."""
    total_bets = len(filtered_df)
    if total_bets == 0:
        return AllInSummary(0, 0.0, 0, 0.0, 0, [])

    all_in_df = filtered_df[filtered_df["all_in"].astype(bool)]
    if all_in_df.empty:
        return AllInSummary(0, 0.0, 0, 0.0, 0, [])

    count = len(all_in_df)
    wins = int(all_in_df["won"].astype(bool).sum())
    profit = sum(int(p) for p in all_in_df["profit"])
    share_pct = count / total_bets * 100.0
    win_rate_pct = wins / count * 100.0

    user_totals = filtered_df.groupby("user_id").size().to_dict()
    user_all_ins = all_in_df.groupby("user_id").size().to_dict()
    ranked_users = sorted(
        (
            (int(uid), int(cnt), int(cnt) / int(user_totals[uid]) * 100.0)
            for uid, cnt in user_all_ins.items()
            if int(cnt) > 0 and int(user_totals.get(uid, 0)) > 0
        ),
        key=lambda item: (-item[1], -item[2], item[0]),
    )[:3]

    return AllInSummary(
        count=count,
        share_pct=share_pct,
        wins=wins,
        win_rate_pct=win_rate_pct,
        profit=profit,
        top_users=ranked_users,
    )


def compute_wheel_roll_insights(filtered_df: pd.DataFrame) -> WheelRollInsights | None:
    """Compute rolled color distribution and top 3 hot numbers when roll metadata exists."""
    total_spins = len(filtered_df)
    if total_spins == 0:
        return None

    numbers: list[int] = []
    colors: list[str] = []
    for raw_num, raw_color in zip(filtered_df["rolled_number"], filtered_df["rolled_result"], strict=False):
        if raw_num is None:
            continue
        try:
            if pd.isna(raw_num):
                continue
        except (TypeError, ValueError):
            pass
        num = int(raw_num)
        numbers.append(num)
        if 0 <= num < len(ROULETTE_COLORS):
            colors.append(ROULETTE_COLORS[num])
        elif isinstance(raw_color, str) and raw_color in {"red", "black", "green"}:
            colors.append(raw_color)

    tracked_rolls = len(numbers)
    if tracked_rolls == 0:
        return None

    color_counts = Counter(colors)
    color_total = max(sum(color_counts.values()), 1)
    hot_numbers = sorted(Counter(numbers).items(), key=lambda item: (-item[1], item[0]))[:3]

    return WheelRollInsights(
        tracked_rolls=tracked_rolls,
        total_spins=total_spins,
        red_pct=color_counts.get("red", 0) / color_total * 100.0,
        black_pct=color_counts.get("black", 0) / color_total * 100.0,
        green_pct=color_counts.get("green", 0) / color_total * 100.0,
        hot_numbers=hot_numbers,
    )


def _safe_pct(numerator: int, denominator: int) -> float:
    if denominator <= 0:
        return 0.0
    return float(Fraction(int(numerator) * 100, int(denominator)))


def build_bet_stats_report(normalized_df: pd.DataFrame, command_args: CommandArgs) -> BetStatsReport:
    """Filter normalized bet history by command_args and build the full BetStatsReport."""
    if normalized_df is None or normalized_df.empty:
        return BetStatsReport(
            total_bets=0,
            total_wins=0,
            win_rate_pct=0.0,
            expected_win_rate_pct=0.0,
            total_bet_sum=0,
            total_profit=0,
            expected_profit=Fraction(0, 1),
            luck_delta=Fraction(0, 1),
            overall_profit_pct=0.0,
            critical_count=0,
            critical_net=0,
            rows=[],
            streaks=StreakAndExtremes(False, 0, None, 0, None, 0, None, 0, None, 0, None, 0, None),
            all_in=AllInSummary(0, 0.0, 0, 0.0, 0, []),
            wheel_rolls=None,
            spins=[],
        )

    filtered_df = stats_utils.filter_by_time_df(normalized_df.copy(), command_args, "timestamp")
    if command_args.user_id is not None:
        filtered_df = filtered_df[filtered_df["user_id"] == command_args.user_id]

    if filtered_df.empty:
        return BetStatsReport(
            total_bets=0,
            total_wins=0,
            win_rate_pct=0.0,
            expected_win_rate_pct=0.0,
            total_bet_sum=0,
            total_profit=0,
            expected_profit=Fraction(0, 1),
            luck_delta=Fraction(0, 1),
            overall_profit_pct=0.0,
            critical_count=0,
            critical_net=0,
            rows=[],
            streaks=StreakAndExtremes(False, 0, None, 0, None, 0, None, 0, None, 0, None, 0, None),
            all_in=AllInSummary(0, 0.0, 0, 0.0, 0, []),
            wheel_rolls=None,
            spins=[],
        )

    filtered_df = filtered_df.sort_values("timestamp", kind="mergesort")
    total_bets = len(filtered_df)

    has_pure_win_prob_col = "pure_win_prob" in filtered_df.columns
    has_pure_ev_col = "pure_expected_profit" in filtered_df.columns

    rows: list[BetTypeRow] = []
    expected_wins_frac = Fraction(0, 1)
    for bet_type, group in filtered_df.groupby("bet_type", sort=False):
        bt = str(bet_type)
        bets = len(group)
        wins = int(group["won"].astype(bool).sum())
        bet_sum = sum(int(v) for v in group["bet_size"])
        profit = sum(int(v) for v in group["profit"])
        if has_pure_ev_col:
            group_expected_profit = sum((v for v in group["pure_expected_profit"]), Fraction(0, 1))
        else:
            group_expected_profit = sum((compute_pure_expected_profit(bt, int(v)) for v in group["bet_size"]), Fraction(0, 1))

        if has_pure_win_prob_col:
            group_expected_wins = sum((v for v in group["pure_win_prob"]), Fraction(0, 1))
        else:
            group_expected_wins = bets * get_pure_wheel_win_prob(bt)
        expected_wins_frac += group_expected_wins

        rows.append(
            BetTypeRow(
                bet_type=bt,
                bets=bets,
                share_pct=bets / total_bets * 100.0,
                wins=wins,
                win_rate_pct=wins / bets * 100.0,
                expected_win_rate_pct=float(group_expected_wins / bets * 100),
                bet_sum=bet_sum,
                profit=profit,
                profit_pct=_safe_pct(profit, bet_sum),
                expected_profit=group_expected_profit,
            )
        )
    rows.sort(key=lambda r: (-r.bets, -r.profit, r.bet_type))

    total_wins = sum(r.wins for r in rows)
    total_bet_sum = sum(r.bet_sum for r in rows)
    total_profit = sum(r.profit for r in rows)
    expected_profit = sum((r.expected_profit for r in rows), Fraction(0, 1))
    luck_delta = Fraction(total_profit, 1) - expected_profit

    critical_df = filtered_df[filtered_df["has_critical"].astype(bool)]
    critical_count = len(critical_df)
    critical_net = sum(int(v) for v in critical_df["critical_change"]) if critical_count > 0 else 0

    ev_series = (
        filtered_df["pure_expected_profit"]
        if has_pure_ev_col
        else (
            compute_pure_expected_profit(str(bt), int(bsize))
            for bt, bsize in zip(filtered_df["bet_type"], filtered_df["bet_size"], strict=False)
        )
    )
    spins = [
        BetStatsSpinPoint(
            spin_index=i + 1,
            timestamp=ts,
            user_id=int(uid),
            bet_type=str(bt),
            bet_size=int(bsize),
            profit=int(prof),
            expected_profit=ev,
            won=bool(w),
        )
        for i, (ts, uid, bt, bsize, prof, w, ev) in enumerate(
            zip(
                filtered_df["timestamp"],
                filtered_df["user_id"],
                filtered_df["bet_type"],
                filtered_df["bet_size"],
                filtered_df["profit"],
                filtered_df["won"],
                ev_series,
                strict=False,
            )
        )
    ]

    return BetStatsReport(
        total_bets=total_bets,
        total_wins=total_wins,
        win_rate_pct=total_wins / total_bets * 100.0,
        expected_win_rate_pct=float(expected_wins_frac / total_bets * 100),
        total_bet_sum=total_bet_sum,
        total_profit=total_profit,
        expected_profit=expected_profit,
        luck_delta=luck_delta,
        overall_profit_pct=_safe_pct(total_profit, total_bet_sum),
        critical_count=critical_count,
        critical_net=critical_net,
        rows=rows,
        streaks=compute_streaks_and_extremes(filtered_df),
        all_in=compute_all_in_summary(filtered_df),
        wheel_rolls=compute_wheel_roll_insights(filtered_df),
        spins=spins,
    )


def format_compact_credits(value: int, *, signed: bool = False) -> str:
    """Format arbitrary-precision credit integers compactly (2dp for 1-9.99, 1dp for 10-99.9, int for 100-999)."""
    value = int(value)
    if value == 0:
        return "0"

    sign = "+" if (signed and value > 0) else ("-" if value < 0 else "")
    abs_val = abs(value)
    if abs_val < 1_000:
        return f"{sign}{abs_val}"

    digits = str(abs_val)
    if len(digits) >= 16:
        exponent = len(digits) - 1
        rounded = int(digits[:2].ljust(2, "0"))
        if len(digits) > 2 and digits[2] >= "5":
            rounded += 1
        if rounded == 100:
            exponent += 1
            rounded = 10
        return f"{sign}{rounded // 10}.{rounded % 10}e{exponent}"

    for idx, (exp, suffix) in enumerate(COMPACT_SUFFIXES):
        threshold = 10**exp
        if abs_val >= threshold:
            scaled_hundredths = (abs_val * 100 + threshold // 2) // threshold
            if scaled_hundredths >= 100_000 and idx > 0:
                exp, suffix = COMPACT_SUFFIXES[idx - 1]
                threshold = 10**exp
                scaled_hundredths = (abs_val * 100 + threshold // 2) // threshold
            if scaled_hundredths < 1_000:
                whole, frac = divmod(scaled_hundredths, 100)
                num_str = f"{whole}.{frac:02d}".rstrip("0").rstrip(".")
                return f"{sign}{num_str}{suffix}"
            if scaled_hundredths < 10_000:
                scaled_tenths = (abs_val * 10 + threshold // 2) // threshold
                if scaled_tenths >= 1_000:
                    whole = (abs_val + threshold // 2) // threshold
                    return f"{sign}{whole}{suffix}"
                whole, tenth = divmod(scaled_tenths, 10)
                return f"{sign}{whole}{suffix}" if tenth == 0 else f"{sign}{whole}.{tenth}{suffix}"
            whole = (abs_val + threshold // 2) // threshold
            if whole >= 1_000 and idx > 0:
                next_exp, next_suffix = COMPACT_SUFFIXES[idx - 1]
                next_whole = (abs_val + (10**next_exp) // 2) // (10**next_exp)
                return f"{sign}{next_whole}{next_suffix}"
            return f"{sign}{whole}{suffix}"

    return f"{sign}{abs_val}"


def format_compact_pct(pct: float, *, signed: bool = False) -> str:
    """Format a percentage compactly so table columns stay aligned on mobile."""
    rounded = round(pct)
    if abs(rounded) >= 1000:
        sign = "+" if (signed and rounded > 0) else ("-" if rounded < 0 else "")
        return f"{sign}{format_compact_credits(abs(rounded))}%"
    if signed:
        return f"{rounded:+d}%" if rounded != 0 else "0%"
    return f"{rounded:d}%"


def format_win_pct(pct: float) -> str:
    """Format win rate concisely while preserving 1 decimal for rare (<10%) wins."""
    if pct <= 0.0:
        return "0%"
    if pct < 10.0:
        return f"{pct:.1f}%"
    return f"{round(pct)}%"


def _signed_exact_credits(value: int) -> str:
    value = int(value)
    formatted = CreditAmount.format_credit_amount(value)
    return f"+{formatted}" if value > 0 else formatted


def _format_user_tag(user_id: int | None, session: BetStatsSession) -> str:
    if not session.show_usernames or user_id is None:
        return ""
    username = session.users_map.get(user_id, str(user_id))
    return f" ({html.escape(username)})"


def _format_bet_type_label(bet_type: str) -> str:
    if bet_type == "single_number":
        return "num"
    if bet_type == "column":
        return "col"
    return bet_type[:5]


def _render_breakdown_table(report: BetStatsReport) -> str:
    header = "Bet   Bets     Wins     Staked    Net"
    sep = "─" * 39
    lines = [header, sep]

    for row in report.rows:
        t_col = _format_bet_type_label(row.bet_type).ljust(5)
        b_col = f"{row.bets:>4}({round(row.share_pct):>2}%)"
        w_col = f"{row.wins:>3}({format_win_pct(row.win_rate_pct):>4})"
        sum_col = format_compact_credits(row.bet_sum).rjust(6)
        net_col = format_compact_credits(row.profit, signed=True).rjust(6)
        lines.append(f"{t_col} {b_col:<9}{w_col:<9}{sum_col} {net_col}")

    lines.append(sep)
    t_total = "Total"
    b_total = f"{report.total_bets:>4}".ljust(9)
    w_total = f"{report.total_wins:>3}({format_win_pct(report.win_rate_pct):>4})"
    sum_total = format_compact_credits(report.total_bet_sum).rjust(6)
    net_total = format_compact_credits(report.total_profit, signed=True).rjust(6)
    lines.append(f"{t_total} {b_total}{w_total:<9}{sum_total} {net_total}")
    return "\n".join(lines)


def _build_footer_lines(session: BetStatsSession) -> list[str]:
    """Build compact HTML footer lines for streaks, green drought, extremes, all-ins, and wheel rolls."""
    report = session.report
    lines: list[str] = []

    st = report.streaks
    if st.has_even_money_bets:
        win_tag = _format_user_tag(st.longest_win_user_id, session) if st.longest_win_streak > 0 else ""
        loss_tag = _format_user_tag(st.longest_loss_user_id, session) if st.longest_loss_streak > 0 else ""
        lines.append(f"<b>Streaks (1:1):</b> 🔥 {st.longest_win_streak}W{win_tag}  •  💀 {st.longest_loss_streak}L{loss_tag}")
    if st.max_green_drought > 0:
        green_tag = _format_user_tag(st.max_green_drought_user_id, session)
        lines.append(f"<b>Max Green Drought:</b> 🟢 {st.max_green_drought}L{green_tag}")

    max_win_text = (
        f"{format_compact_credits(st.max_win, signed=True)}{_format_user_tag(st.max_win_user_id, session)}" if st.max_win > 0 else "—"
    )
    max_loss_text = (
        f"{format_compact_credits(st.max_loss, signed=True)}{_format_user_tag(st.max_loss_user_id, session)}" if st.max_loss < 0 else "—"
    )
    max_bet_text = f"{format_compact_credits(st.max_bet)}{_format_user_tag(st.max_bet_user_id, session)}" if st.max_bet > 0 else "—"
    lines.append(f"<b>Extremes:</b> 🏆 {max_win_text}  •  💸 {max_loss_text}  •  🎲 Max {max_bet_text}")

    ai = report.all_in
    if ai.count == 0:
        lines.append("<b>All-Ins:</b> 0 (0%)")
    else:
        lines.append(
            f"<b>All-Ins:</b> {ai.count:,} ({ai.share_pct:.1f}%)  •  "
            f"{ai.wins:,}W ({ai.win_rate_pct:.0f}%)  •  "
            f"Net {format_compact_credits(ai.profit, signed=True)}"
        )
        if session.show_usernames and ai.top_users:
            parts = [
                f"{rank}. {html.escape(session.users_map.get(uid, str(uid)))} {cnt}× ({pct:.0f}%)"
                for rank, (uid, cnt, pct) in enumerate(ai.top_users, start=1)
            ]
            lines.append(f"<b>Top All-In:</b> {', '.join(parts)}")

    wr = report.wheel_rolls
    if wr is not None:
        tracked_note = f" ({wr.tracked_rolls}/{wr.total_spins} tracked)" if wr.tracked_rolls < wr.total_spins else ""
        lines.append(f"<b>Wheel Rolls{tracked_note}:</b> 🔴 {wr.red_pct:.1f}%  •  ⚫ {wr.black_pct:.1f}%  •  🟢 {wr.green_pct:.1f}%")
        if wr.hot_numbers:
            hot_str = ", ".join(f"{num} ({cnt}×)" for num, cnt in wr.hot_numbers)
            lines.append(f"<b>Hot Numbers:</b> {hot_str}")

    return lines


def render_betstats_rich_html(session: BetStatsSession) -> str:
    """Render Bot API 10.1+ Rich HTML with a native <table bordered striped compact>."""
    report = session.report
    headline = html.escape(session.headline)

    kpi_line2 = (
        f"<b>Staked:</b> {format_compact_credits(report.total_bet_sum)}  •  "
        f"<b>Net:</b> {format_compact_credits(report.total_profit, signed=True)}"
    )
    if report.critical_count > 0:
        kpi_line2 += f"  •  <b>Crits:</b> {report.critical_count} ({format_compact_credits(report.critical_net, signed=True)})"

    kpi_block = f"<b>Bets:</b> {report.total_bets:,}  •  <b>Wins:</b> {report.total_wins:,} ({report.win_rate_pct:.1f}%)<br>{kpi_line2}"

    table_rows = [
        '<tr><th align="left">Bet</th><th align="right">Bets</th>'
        '<th align="right">Wins</th><th align="right">Staked</th><th align="right">Net</th></tr>'
    ]
    for row in report.rows:
        badge = BET_TYPE_BADGES.get(row.bet_type, html.escape(row.bet_type))
        table_rows.append(
            f'<tr><td align="left">{badge}</td>'
            f'<td align="right">{row.bets:,} ({round(row.share_pct)}%)</td>'
            f'<td align="right">{row.wins:,} ({format_win_pct(row.win_rate_pct)})</td>'
            f'<td align="right">{format_compact_credits(row.bet_sum)}</td>'
            f'<td align="right"><b>{format_compact_credits(row.profit, signed=True)}</b></td></tr>'
        )
    table_rows.append(
        f'<tr><td align="left"><b>Total</b></td>'
        f'<td align="right"><b>{report.total_bets:,}</b></td>'
        f'<td align="right"><b>{report.total_wins:,} ({format_win_pct(report.win_rate_pct)})</b></td>'
        f'<td align="right"><b>{format_compact_credits(report.total_bet_sum)}</b></td>'
        f'<td align="right"><b>{format_compact_credits(report.total_profit, signed=True)}</b></td></tr>'
    )
    table_html = f"<table bordered striped compact>{''.join(table_rows)}</table>"

    footer_html = "<br>".join(_build_footer_lines(session))
    return f"<h4>🎰 {headline}</h4><p>{kpi_block}</p>{table_html}<p>{footer_html}</p>"


def render_betstats_html(session: BetStatsSession) -> str:
    """Render the standard HTML fallback /betstats message with a compact <pre> table."""
    report = session.report
    headline = html.escape(session.headline)

    kpi_line2 = (
        f"<b>Staked:</b> {format_compact_credits(report.total_bet_sum)}  •  "
        f"<b>Net:</b> {format_compact_credits(report.total_profit, signed=True)}"
    )
    if report.critical_count > 0:
        kpi_line2 += f"  •  <b>Crits:</b> {report.critical_count} ({format_compact_credits(report.critical_net, signed=True)})"

    lines = [
        f"<b>🎰 {headline}</b>",
        f"<b>Bets:</b> {report.total_bets:,}  •  <b>Wins:</b> {report.total_wins:,} ({report.win_rate_pct:.1f}%)",
        kpi_line2,
        f"\n<pre>{html.escape(_render_breakdown_table(report))}</pre>\n",
        *_build_footer_lines(session),
    ]
    return "\n".join(lines)


def render_betstats_chart_caption(session: BetStatsSession) -> str:
    """Render a concise HTML photo caption for the /betstats chart view."""
    report = session.report
    headline = html.escape(session.headline)
    caption = (
        f"<b>🎰 {headline}</b>\n"
        f"<b>Bets:</b> {report.total_bets:,}  •  <b>Wins:</b> {report.total_wins:,} ({report.win_rate_pct:.1f}%)\n"
        f"<b>Staked:</b> {format_compact_credits(report.total_bet_sum)}  •  "
        f"<b>Net:</b> {format_compact_credits(report.total_profit, signed=True)}"
    )
    if len(caption) > MAX_CAPTION_LENGTH:
        return caption[: MAX_CAPTION_LENGTH - 3] + "..."
    return caption


def build_betstats_session(
    *,
    headline: str,
    show_usernames: bool,
    users_map: dict[int, str],
    report: BetStatsReport,
    active_view: BetStatsView = BetStatsView.STATS,
) -> BetStatsSession:
    """Construct a new BetStatsSession with a short unique session_id."""
    return BetStatsSession(
        session_id=uuid.uuid4().hex[:8],
        headline=headline,
        show_usernames=show_usernames,
        users_map=users_map,
        report=report,
        active_view=active_view,
    )


def build_betstats_keyboard(session: BetStatsSession) -> InlineKeyboardMarkup:
    """Build the inline [📊 Stats] / [📈 Chart] toggle keyboard for a BetStatsSession."""
    stats_label = "• 📊 Stats" if session.active_view == BetStatsView.STATS else "📊 Stats"
    chart_label = "• 📈 Chart" if session.active_view == BetStatsView.CHART else "📈 Chart"
    buttons = [
        InlineKeyboardButton(stats_label, callback_data=f"{BETSTATS_CALLBACK_PREFIX}{session.session_id}:view:stats"),
        InlineKeyboardButton(chart_label, callback_data=f"{BETSTATS_CALLBACK_PREFIX}{session.session_id}:view:chart"),
    ]
    return InlineKeyboardMarkup([buttons])


def parse_betstats_callback_data(data: str | None) -> tuple[str, BetStatsView] | None:
    """Parse callback data matching betstats:{session_id}:view:{stats|chart}."""
    if not data or not data.startswith(BETSTATS_CALLBACK_PREFIX):
        return None
    parts = data[len(BETSTATS_CALLBACK_PREFIX) :].split(":")
    if len(parts) != 3 or not parts[0] or parts[1] != "view":
        return None
    try:
        view = BetStatsView(parts[2])
    except ValueError:
        return None
    return parts[0], view

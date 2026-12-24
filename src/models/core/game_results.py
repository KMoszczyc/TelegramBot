"""Dedicated logger for typed quiz and tournament outcome records."""

from __future__ import annotations

import json
from datetime import datetime
from uuid import uuid4

import pandas as pd

from src.config.constants import TIMEZONE
from src.config.enums import DBSaveMode, Table
from src.models.db.db import DB
from src.stats.utils import get_dt_now

QUIZ_RESULTS_COLUMNS = [
    "timestamp",
    "user_id",
    "quiz_type",
    "outcome",
    "difficulty",
    "tips_used",
    "attempts",
    "credit_change",
    "params",
    "thread_id",
]

TOURNAMENT_RESULTS_COLUMNS = [
    "tournament_id",
    "timestamp",
    "tournament_type",
    "user_id",
    "is_bot",
    "place",
    "num_players",
    "num_humans",
    "buy_in",
    "payout",
    "net_profit",
    "rounds_played",
    "metadata",
    "thread_id",
]


def _serialize_json_dict(data: dict | None) -> str | None:
    if not data:
        return None
    return json.dumps(data, ensure_ascii=False)


class GameResultsLogger:
    """Persists quiz_results and tournament_results rows to SQLite."""

    def __init__(self, db: DB):
        self.db = db

    def record_quiz_result(
        self,
        *,
        user_id: int,
        quiz_type: str,
        outcome: str,
        difficulty: str | None = None,
        tips_used: int = 0,
        attempts: int = 0,
        credit_change: int = 0,
        params: dict | None = None,
        thread_id: int | None = None,
        timestamp: datetime | None = None,
    ) -> None:
        """Persist a single terminal quiz outcome."""
        ts = timestamp or get_dt_now()
        df = pd.DataFrame(
            [
                {
                    "timestamp": ts,
                    "user_id": int(user_id),
                    "quiz_type": str(quiz_type),
                    "outcome": str(outcome),
                    "difficulty": str(difficulty) if difficulty is not None else None,
                    "tips_used": int(tips_used),
                    "attempts": int(attempts),
                    "credit_change": int(credit_change),
                    "params": _serialize_json_dict(params),
                    "thread_id": thread_id,
                }
            ],
            columns=QUIZ_RESULTS_COLUMNS,
        )
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True).dt.tz_convert(TIMEZONE)
        df["thread_id"] = pd.to_numeric(df["thread_id"], errors="coerce").astype("Int64")
        self.db.save_dataframe(df, Table.QUIZ_RESULTS, DBSaveMode.APPEND)

    def record_tournament_results(
        self,
        *,
        tournament_type: str,
        resolved: list,
        payouts: dict[int, int],
        buy_in: int,
        rounds_played: int,
        thread_id: int | None = None,
        no_bet_user_ids: set[int] | None = None,
        mirror_user_ids: set[int] | None = None,
        timestamp: datetime | None = None,
        tournament_id: str | None = None,
    ) -> str:
        """Persist one row per participant (including bots) for a finished tournament."""
        t_id = tournament_id or str(uuid4())
        ts = timestamp or get_dt_now()
        num_players = len(resolved)
        num_humans = sum(1 for player, _, _ in resolved if not player.is_bot)
        no_bet_ids = no_bet_user_ids or set()
        mirror_ids = mirror_user_ids or set()

        rows = []
        for player, place_zero_based, multiplier in resolved:
            payout = int(payouts.get(player.user_id, 0))
            metadata = {
                "final_chips": player.tournament_credits,
                "multiplier": multiplier,
                "correct_bets": player.correct_bets,
                "total_bets": player.total_bets,
                "no_bet_penalty": player.user_id in no_bet_ids,
                "mirror_penalty": player.user_id in mirror_ids,
            }
            rows.append(
                {
                    "tournament_id": t_id,
                    "timestamp": ts,
                    "tournament_type": str(tournament_type),
                    "user_id": int(player.user_id),
                    "is_bot": bool(player.is_bot),
                    "place": int(place_zero_based) + 1,
                    "num_players": num_players,
                    "num_humans": num_humans,
                    "buy_in": int(buy_in),
                    "payout": payout,
                    "net_profit": payout - int(buy_in),
                    "rounds_played": int(rounds_played),
                    "metadata": _serialize_json_dict(metadata),
                    "thread_id": thread_id,
                }
            )

        if not rows:
            return t_id

        df = pd.DataFrame(rows, columns=TOURNAMENT_RESULTS_COLUMNS)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True).dt.tz_convert(TIMEZONE)
        df["thread_id"] = pd.to_numeric(df["thread_id"], errors="coerce").astype("Int64")
        self.db.save_dataframe(df, Table.TOURNAMENT_RESULTS, DBSaveMode.APPEND)
        return t_id

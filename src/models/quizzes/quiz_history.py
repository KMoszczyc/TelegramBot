import random
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import TypeVar

from src.models.db.db import DB

T = TypeVar("T")


class QuizHistorySelector:
    """Select unseen quiz items per user with SQLite persistence and subset resets."""

    def __init__(
        self,
        db: DB | None = None,
        user_id: int | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.db = db
        self.user_id = user_id
        self.rng = rng

    def _rng(self, rng: random.Random | None = None) -> random.Random:
        return rng or self.rng or random

    def _is_enabled(self) -> bool:
        return self.db is not None and self.user_id is not None

    def get_seen_order(self, quiz_type: str) -> dict[str, int]:
        """Return {item_key: sequence_id} for items already seen by this user."""
        if not self._is_enabled():
            return {}
        seen = self.db.get_quiz_history_order(self.user_id, quiz_type)
        return seen if isinstance(seen, dict) else {}

    def get_last_item_key(self, quiz_type: str) -> str | None:
        """Return the most recently seen item key for this user and quiz type."""
        seen = self.get_seen_order(quiz_type)
        if not seen:
            return None
        return max(seen, key=lambda k: seen[k])

    def mark_seen(self, quiz_type: str, item_key: str) -> None:
        """Persist an item key as most recently seen for this user."""
        if not self._is_enabled():
            return
        seen_at = datetime.now(UTC).isoformat()
        self.db.record_quiz_history_item(self.user_id, quiz_type, str(item_key), seen_at)

    def pick_key(
        self,
        quiz_type: str,
        candidates: Sequence[str],
        *,
        preferred_filter: Callable[[str], bool] | None = None,
        record: bool = True,
        rng: random.Random | None = None,
    ) -> str:
        """Pick one candidate key avoiding repeats until the candidate subset is exhausted."""
        unique_candidates = list(dict.fromkeys(str(c) for c in candidates))
        if not unique_candidates:
            raise ValueError("Cannot pick from an empty candidate list.")

        r = self._rng(rng)
        if not self._is_enabled():
            pool = unique_candidates
        else:
            seen_order = self.get_seen_order(quiz_type)
            unseen = [k for k in unique_candidates if k not in seen_order]
            if unseen:
                pool = unseen
            else:
                most_recent = max(unique_candidates, key=lambda k: seen_order.get(k, -1)) if len(unique_candidates) >= 2 else None
                self.db.reset_quiz_history_subset(self.user_id, quiz_type, unique_candidates)
                pool = [k for k in unique_candidates if k != most_recent] if most_recent is not None else list(unique_candidates)

        if preferred_filter is not None:
            preferred = [k for k in pool if preferred_filter(k)]
            if preferred:
                pool = preferred

        chosen = r.choice(pool)
        if record:
            self.mark_seen(quiz_type, chosen)
        return chosen

    def pick_item(
        self,
        quiz_type: str,
        items: Sequence[T],
        key_fn: Callable[[T], str],
        *,
        preferred_filter: Callable[[str], bool] | None = None,
        record: bool = True,
        rng: random.Random | None = None,
    ) -> T:
        """Pick an item from *items* using *key_fn* for per-user history tracking."""
        if not items:
            raise ValueError("Cannot pick from an empty item list.")

        by_key: dict[str, list[T]] = {}
        for item in items:
            by_key.setdefault(str(key_fn(item)), []).append(item)

        chosen_key = self.pick_key(
            quiz_type,
            list(by_key.keys()),
            preferred_filter=preferred_filter,
            record=record,
            rng=rng,
        )
        return self._rng(rng).choice(by_key[chosen_key])

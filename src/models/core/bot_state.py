from __future__ import annotations

import datetime
import logging
import random
from collections import OrderedDict, defaultdict, deque
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from src.config.constants import (
    MAX_CWEL_USAGE_DAILY,
    MAX_GET_CREDITS_DAILY,
    MAX_POKER_MULTIPLIER_DAILY,
    MAX_REMINDERS_DAILY_USAGE,
    MAX_STEAL_CREDITS_DAILY,
    RECAP_CACHE_MAX_SIZE,
    TIMEZONE,
)
from src.config.enums import HolyTextType

if TYPE_CHECKING:
    from src.models.data.recap import RecapSession

log = logging.getLogger(__name__)


class BotState:
    def __init__(self, job_queue, assets):
        self.assets = assets
        self.last_bible_verse_id = -1
        self.last_quran_verse_id = -1
        self.remindme_usage_map = defaultdict(int)
        self.cwel_usage_daily_count_map = defaultdict(int)
        self.get_credits_daily_count_map = defaultdict(int)
        self.steal_credits_daily_count_map = defaultdict(int)
        self.poker_multiplier_daily_count_map = defaultdict(int)
        self.quiz_cache = {}
        self.map_quiz_cache = {}
        self.flag_quiz_cache = {}
        self.capital_quiz_cache = {}
        self.top_countries_quiz_cache = {}
        self.top_cities_quiz_cache = {}
        self.city_quiz_cache = {}
        self.wordle_cache = {}
        self.recent_mystery_city_ids = deque(maxlen=25)
        self.available_quiz_id_map = {}
        self.quiz_replay_cache = defaultdict(dict)
        self.recap_cache: OrderedDict[str, RecapSession] = OrderedDict()

        self.run_schedules(job_queue)

    def init_quiz_map(self, users_df):
        for user_id in users_df.index:
            self.available_quiz_id_map[user_id] = self.assets.quiz_df["quiz_id"].tolist()

    def get_random_quiz_id(self, quiz_df, user_id):
        if user_id not in self.available_quiz_id_map or not self.available_quiz_id_map[user_id]:  # reset the quizes for the user
            self.available_quiz_id_map[user_id] = quiz_df["quiz_id"].tolist()

        quiz_ids = quiz_df["quiz_id"].tolist()
        joined_quiz_ids = list(set(self.available_quiz_id_map[user_id]) & set(quiz_ids))
        if not joined_quiz_ids:
            return -1

        quiz_id = random.choice(joined_quiz_ids)
        self.available_quiz_id_map[user_id].remove(quiz_id)
        return quiz_id

    def update_cwel_usage_map(self, cwel_giver_id, cwel_value) -> [bool, str]:
        if (
            cwel_giver_id in self.cwel_usage_daily_count_map
            and self.cwel_usage_daily_count_map[cwel_giver_id] + cwel_value > MAX_CWEL_USAGE_DAILY
        ):
            return False, "You have reached your daily cwel limit."

        self.cwel_usage_daily_count_map[cwel_giver_id] += cwel_value
        return True, ""

    def update_remindme(self, user_id) -> bool:
        if user_id not in self.remindme_usage_map or self.remindme_usage_map[user_id] < MAX_REMINDERS_DAILY_USAGE:
            self.remindme_usage_map[user_id] += 1
            return True
        else:
            return False

    def update_get_credits_limits(self, user_id) -> bool:
        if user_id not in self.get_credits_daily_count_map or self.get_credits_daily_count_map[user_id] < MAX_GET_CREDITS_DAILY:
            self.get_credits_daily_count_map[user_id] += 1
            return True
        else:
            return False

    def update_steal_credits_limits(self, user_id) -> bool:
        if user_id not in self.steal_credits_daily_count_map or self.steal_credits_daily_count_map[user_id] < MAX_STEAL_CREDITS_DAILY:
            self.steal_credits_daily_count_map[user_id] += 1
            return True
        else:
            return False

    def can_use_poker_multiplier(self, user_id: int) -> bool:
        """Return whether the user can still receive a daily >1.0x poker multiplier."""
        return self.poker_multiplier_daily_count_map.get(user_id, 0) < MAX_POKER_MULTIPLIER_DAILY

    def consume_poker_multiplier(self, user_id: int) -> bool:
        """Record one daily poker multiplier usage for the user if still eligible."""
        if not self.can_use_poker_multiplier(user_id):
            return False
        self.poker_multiplier_daily_count_map[user_id] += 1
        return True

    def run_schedules(self, job_queue):
        time = datetime.time(0, 0, tzinfo=ZoneInfo(TIMEZONE))
        job_queue.run_daily(
            callback=lambda context: self.reset_command_limits(context),
            time=time,
            name="Reset command limits (/remindme, /cwel, /get_credits and /steal_credits)",
        )

    async def reset_command_limits(self, context):
        self.remindme_usage_map = defaultdict(int)
        self.cwel_usage_daily_count_map = defaultdict(int)
        self.get_credits_daily_count_map = defaultdict(int)
        self.steal_credits_daily_count_map = defaultdict(int)
        self.poker_multiplier_daily_count_map = defaultdict(int)
        self.quiz_cache = {}
        self.map_quiz_cache = {}
        self.flag_quiz_cache = {}
        self.capital_quiz_cache = {}
        self.top_countries_quiz_cache = {}
        self.top_cities_quiz_cache = {}
        self.city_quiz_cache = {}
        self.wordle_cache = {}
        self.quiz_replay_cache = defaultdict(dict)

        log.info("Remindme, cwel, get_credits, steal_credits and poker_multiplier usage limits have been reset.")

    def set_holy_text_last_verse_id(self, last_verse_id, holy_text_type: HolyTextType):
        if holy_text_type == HolyTextType.BIBLE:
            self.last_bible_verse_id = last_verse_id
        elif holy_text_type == HolyTextType.QURAN:
            self.last_quran_verse_id = last_verse_id

    def get_cwels_left(self, user_id):
        return MAX_CWEL_USAGE_DAILY - self.cwel_usage_daily_count_map[user_id]

    def set_quiz_replay_args(self, user_id: int, quiz_type: str, args: list[str] | None = None) -> None:
        """Store the arguments used to start the user's latest quiz of the given type."""
        self.quiz_replay_cache[user_id][quiz_type] = list(args) if args else []

    def get_quiz_replay_args(self, user_id: int, quiz_type: str) -> list[str]:
        """Return a copy of the arguments previously stored for replay, or an empty list."""
        return list(self.quiz_replay_cache.get(user_id, {}).get(quiz_type, []))

    def has_active_guess_quiz(self, user_id: int) -> bool:
        """Check if *user_id* currently has an active map, flag, capital, or top countries quiz session."""
        return (
            user_id in self.map_quiz_cache
            or user_id in self.flag_quiz_cache
            or user_id in self.capital_quiz_cache
            or user_id in self.top_countries_quiz_cache
            or user_id in self.top_cities_quiz_cache
            or user_id in self.city_quiz_cache
            or user_id in self.wordle_cache
        )

    def find_active_guess_quiz(self, user_id: int) -> tuple[dict, type] | None:
        """Return the (cache_dict, quiz_class) pair holding *user_id*'s active quiz, or None."""
        from src.models.quizzes.capital_quiz import CapitalQuiz
        from src.models.quizzes.city_quiz import CityQuiz
        from src.models.quizzes.flag_quiz import FlagQuiz
        from src.models.quizzes.map_quiz import MapQuiz

        for cache_dict, quiz_class in (
            (self.map_quiz_cache, MapQuiz),
            (self.flag_quiz_cache, FlagQuiz),
            (self.capital_quiz_cache, CapitalQuiz),
            (self.city_quiz_cache, CityQuiz),
        ):
            if user_id in cache_dict:
                return cache_dict, quiz_class
        return None

    def save_recap_session(self, session: RecapSession) -> None:
        """Store a recap session in an LRU-bounded cache so older sessions evict cleanly."""
        self.recap_cache[session.session_id] = session
        self.recap_cache.move_to_end(session.session_id)
        while len(self.recap_cache) > RECAP_CACHE_MAX_SIZE:
            self.recap_cache.popitem(last=False)

    def get_recap_session(self, session_id: str) -> RecapSession | None:
        """Return a cached recap session if still present, refreshing its LRU position."""
        session = self.recap_cache.get(session_id)
        if session is not None:
            self.recap_cache.move_to_end(session_id)
        return session

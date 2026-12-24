import datetime
import logging
import time
from collections import OrderedDict, defaultdict
from zoneinfo import ZoneInfo

from src.config.constants import (
    BETSTATS_CACHE_MAX_SIZE,
    MAX_CWEL_USAGE_DAILY,
    MAX_GET_CREDITS_DAILY,
    MAX_POKER_MULTIPLIER_DAILY,
    MAX_REMINDERS_DAILY_USAGE,
    MAX_STEAL_CREDITS_DAILY,
    RECAP_CACHE_MAX_SIZE,
    ROULETTE_SESSION_CACHE_MAX_SIZE,
    ROULETTE_SESSION_TTL_SECONDS,
    TIMEZONE,
)
from src.config.enums import HolyTextType
from src.models.data.bet_stats import BetStatsSession
from src.models.data.recap import RecapSession
from src.models.games.roulette import RouletteSession, RouletteSessionPhase
from src.models.quizzes.capital_quiz import CapitalQuiz
from src.models.quizzes.city_quiz import CityQuiz
from src.models.quizzes.flag_quiz import FlagQuiz
from src.models.quizzes.map_quiz import MapQuiz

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
        self.quiz_replay_cache = defaultdict(dict)
        self.recap_cache: OrderedDict[str, RecapSession] = OrderedDict()
        self.betstats_cache: OrderedDict[str, BetStatsSession] = OrderedDict()
        self.roulette_sessions: OrderedDict[str, RouletteSession] = OrderedDict()
        self.active_roulette_slips: dict[tuple[int, int], str] = {}
        self.roulette_message_map: dict[tuple[int, int], str] = {}

        self.run_schedules(job_queue)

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

    def save_betstats_session(self, session: BetStatsSession) -> None:
        """Store a bet stats session in an LRU-bounded cache so older sessions evict cleanly."""
        self.betstats_cache[session.session_id] = session
        self.betstats_cache.move_to_end(session.session_id)
        while len(self.betstats_cache) > BETSTATS_CACHE_MAX_SIZE:
            self.betstats_cache.popitem(last=False)

    def get_betstats_session(self, session_id: str) -> BetStatsSession | None:
        """Return a cached bet stats session if still present, refreshing its LRU position."""
        session = self.betstats_cache.get(session_id)
        if session is not None:
            self.betstats_cache.move_to_end(session_id)
        return session

    def _ensure_roulette_caches(self) -> None:
        if not hasattr(self, "roulette_sessions"):
            self.roulette_sessions = OrderedDict()
        if not hasattr(self, "active_roulette_slips"):
            self.active_roulette_slips = {}
        if not hasattr(self, "roulette_message_map"):
            self.roulette_message_map = {}

    def _remove_roulette_session(self, session_id: str) -> None:
        session = self.roulette_sessions.pop(session_id, None)
        if session is None:
            return
        user_key = (session.chat_id, session.user_id)
        if self.active_roulette_slips.get(user_key) == session_id:
            self.active_roulette_slips.pop(user_key, None)
        if session.message_id is not None:
            msg_key = (session.chat_id, session.message_id)
            if self.roulette_message_map.get(msg_key) == session_id:
                self.roulette_message_map.pop(msg_key, None)

    def _prune_expired_roulette_sessions(self, now: float | None = None) -> None:
        current = time.time() if now is None else now
        expired_ids = [sid for sid, sess in self.roulette_sessions.items() if current - sess.updated_at > ROULETTE_SESSION_TTL_SECONDS]
        for sid in expired_ids:
            self._remove_roulette_session(sid)

    def save_roulette_session(self, session: RouletteSession) -> None:
        """Store a roulette session with TTL pruning and LRU bounds, updating lookup indexes."""
        self._ensure_roulette_caches()
        self._prune_expired_roulette_sessions()

        self.roulette_sessions[session.session_id] = session
        self.roulette_sessions.move_to_end(session.session_id)

        user_key = (session.chat_id, session.user_id)
        if session.phase == RouletteSessionPhase.BETTING:
            self.active_roulette_slips[user_key] = session.session_id
        elif self.active_roulette_slips.get(user_key) == session.session_id:
            self.active_roulette_slips.pop(user_key, None)

        if session.message_id is not None:
            msg_key = (session.chat_id, session.message_id)
            self.roulette_message_map[msg_key] = session.session_id

        while len(self.roulette_sessions) > ROULETTE_SESSION_CACHE_MAX_SIZE:
            oldest_id, _ = next(iter(self.roulette_sessions.items()))
            self._remove_roulette_session(oldest_id)

    def get_roulette_session(self, session_id: str) -> RouletteSession | None:
        """Return a roulette session if present and unexpired, refreshing its LRU position."""
        self._ensure_roulette_caches()
        session = self.roulette_sessions.get(session_id)
        if session is None:
            return None
        if time.time() - session.updated_at > ROULETTE_SESSION_TTL_SECONDS:
            self._remove_roulette_session(session_id)
            return None
        self.roulette_sessions.move_to_end(session_id)
        return session

    def get_active_roulette_session(self, chat_id: int, user_id: int) -> RouletteSession | None:
        """Return the active BETTING roulette session for (chat_id, user_id), if unexpired."""
        self._ensure_roulette_caches()
        sid = self.active_roulette_slips.get((chat_id, user_id))
        if sid is None:
            return None
        session = self.get_roulette_session(sid)
        if session is None or session.phase != RouletteSessionPhase.BETTING:
            self.active_roulette_slips.pop((chat_id, user_id), None)
            return None
        return session

    def get_roulette_session_by_message(self, chat_id: int, message_id: int) -> RouletteSession | None:
        """Return the roulette session associated with (chat_id, message_id), if unexpired."""
        self._ensure_roulette_caches()
        sid = self.roulette_message_map.get((chat_id, message_id))
        if sid is None:
            return None
        session = self.get_roulette_session(sid)
        if session is None:
            self.roulette_message_map.pop((chat_id, message_id), None)
            return None
        return session

    def close_active_roulette_session(self, chat_id: int, user_id: int) -> RouletteSession | None:
        """Close and return any open BETTING roulette session for (chat_id, user_id)."""
        session = self.get_active_roulette_session(chat_id, user_id)
        if session is None:
            return None
        session.phase = RouletteSessionPhase.CLOSED
        self.active_roulette_slips.pop((chat_id, user_id), None)
        return session

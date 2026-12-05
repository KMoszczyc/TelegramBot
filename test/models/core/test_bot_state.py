from unittest.mock import MagicMock

import pytest

from src.models.core.bot_state import BotState
from src.models.quizzes.capital_quiz import CapitalQuiz
from src.models.quizzes.flag_quiz import FlagQuiz
from src.models.quizzes.map_quiz import MapQuiz


@pytest.fixture
def bot_state():
    return BotState(job_queue=MagicMock(), assets=MagicMock())


@pytest.mark.parametrize(
    "quiz_type, args",
    [
        ("quiz", ["easy", "--category", "history"]),
        ("flag", ["hard", "--continent", "Europe"]),
        ("capital", []),
        ("map", None),
    ],
)
def test_quiz_replay_args_roundtrip(bot_state, quiz_type, args):
    user_id = 123
    assert bot_state.get_quiz_replay_args(user_id, quiz_type) == []

    bot_state.set_quiz_replay_args(user_id, quiz_type, args)
    expected = list(args) if args else []
    assert bot_state.get_quiz_replay_args(user_id, quiz_type) == expected

    # Verify mutations on returned list don't mutate cache
    retrieved = bot_state.get_quiz_replay_args(user_id, quiz_type)
    retrieved.append("extra")
    assert bot_state.get_quiz_replay_args(user_id, quiz_type) == expected


@pytest.mark.parametrize(
    "cache_attr, expected_quiz_class",
    [
        ("map_quiz_cache", MapQuiz),
        ("flag_quiz_cache", FlagQuiz),
        ("capital_quiz_cache", CapitalQuiz),
    ],
)
def test_has_and_find_active_guess_quiz(bot_state, cache_attr, expected_quiz_class):
    user_id = 456
    assert not bot_state.has_active_guess_quiz(user_id)
    assert bot_state.find_active_guess_quiz(user_id) is None

    cache = getattr(bot_state, cache_attr)
    session_data = {"country": {"name": "Test"}}
    cache[user_id] = session_data

    assert bot_state.has_active_guess_quiz(user_id)
    found = bot_state.find_active_guess_quiz(user_id)
    assert found is not None
    found_cache, found_class = found
    assert found_cache is cache
    assert found_class is expected_quiz_class


@pytest.mark.parametrize(
    "cache_attr, expected",
    [
        ("map_quiz_cache", True),
        ("flag_quiz_cache", True),
        ("capital_quiz_cache", True),
        ("top_countries_quiz_cache", True),
        (None, False),
    ],
)
def test_has_active_guess_quiz_includes_top_countries(bot_state, cache_attr, expected):
    if cache_attr:
        getattr(bot_state, cache_attr)[7] = {}
    assert bot_state.has_active_guess_quiz(7) is expected


def test_top_countries_cache_is_not_a_findable_tip_quiz(bot_state):
    bot_state.top_countries_quiz_cache[7] = {}
    assert bot_state.find_active_guess_quiz(7) is None


@pytest.mark.asyncio
async def test_reset_command_limits_clears_top_countries_cache(bot_state):
    bot_state.top_countries_quiz_cache[7] = {}
    await bot_state.reset_command_limits(MagicMock())
    assert bot_state.top_countries_quiz_cache == {}


@pytest.mark.parametrize("user_id", [1, 42])
def test_poker_multiplier_daily_limit_and_reset(bot_state, user_id):
    assert bot_state.can_use_poker_multiplier(user_id) is True
    assert user_id not in bot_state.poker_multiplier_daily_count_map

    assert bot_state.consume_poker_multiplier(user_id) is True
    assert bot_state.can_use_poker_multiplier(user_id) is False
    assert bot_state.consume_poker_multiplier(user_id) is False


@pytest.mark.asyncio
async def test_reset_command_limits_clears_poker_multiplier(bot_state):
    assert bot_state.consume_poker_multiplier(101) is True
    assert bot_state.can_use_poker_multiplier(101) is False

    await bot_state.reset_command_limits(MagicMock())
    assert bot_state.can_use_poker_multiplier(101) is True
    assert bot_state.poker_multiplier_daily_count_map == {}


def test_recap_session_cache_roundtrip_and_lru_eviction(bot_state):
    from src.config.constants import RECAP_CACHE_MAX_SIZE
    from src.config.enums import EmojiType
    from src.models.data.recap import RecapGranularity, RecapSession

    sessions = [
        RecapSession(
            session_id=f"s{i}",
            headline=f"Recap {i}",
            emoji_type=EmojiType.ALL,
            granularity=RecapGranularity.MONTH,
        )
        for i in range(RECAP_CACHE_MAX_SIZE + 2)
    ]
    for s in sessions:
        bot_state.save_recap_session(s)

    assert bot_state.get_recap_session("s0") is None
    assert bot_state.get_recap_session("s1") is None
    assert bot_state.get_recap_session(f"s{RECAP_CACHE_MAX_SIZE + 1}") is not None

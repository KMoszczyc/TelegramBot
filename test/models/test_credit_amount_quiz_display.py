from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.core.credit_amount import CreditAmount
from src.models.events.holidays import Holidays
from src.models.quizzes.capital_quiz import CapitalQuiz
from src.models.quizzes.city_quiz import CityQuiz
from src.models.quizzes.flag_quiz import FlagQuiz
from src.models.quizzes.map_quiz import MapQuiz
from src.models.quizzes.tip_message import build_tip_label, format_tip_line
from src.models.quizzes.top_countries_quiz import Entry, Language, Metric, Pool, PoolKind, TopCountriesGame
from src.models.quizzes.wordle_presenter import WordlePresenter
import src.stats.utils as stats_utils


DISPLAY_AMOUNT = 1_234_567_890


@pytest.mark.parametrize("quiz_type", [CapitalQuiz, CityQuiz, FlagQuiz, MapQuiz])
def test_guess_quiz_correct_messages_format_large_rewards_and_balances(quiz_type):
    quiz = object.__new__(quiz_type)
    quiz.get_display_name = lambda _item: "answer"
    quiz.get_description = lambda _item, **_kwargs: "description"

    message = quiz.format_correct_message({}, DISPLAY_AMOUNT, DISPLAY_AMOUNT + 1)

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in message
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT + 1) in message


def test_tip_messages_format_large_reward_values():
    class QuizWithLargeReward:
        @staticmethod
        def get_reward(*_args):
            return DISPLAY_AMOUNT, 0

    tip = format_tip_line(1, 3, DISPLAY_AMOUNT, 50, "A hint")
    label = build_tip_label(QuizWithLargeReward, "easy", False, 0, 3)

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in tip
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in label


def test_top_countries_result_formats_large_total_balance():
    entries = [Entry(str(i), float(i), {str(i)}) for i in range(3)]
    game = TopCountriesGame(
        metric=Metric.POPULATION,
        pool=Pool(PoolKind.WORLD, "world", 3),
        entries=entries,
        guessed={0, 1, 2},
        language=Language.EN,
    )

    result = game.format_result_line(total_credits=DISPLAY_AMOUNT)

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in result


def test_wordle_win_caption_formats_large_reward_and_total_balance(monkeypatch):
    game = SimpleNamespace(
        target_word="TOKEN",
        guesses=[],
        max_tries=6,
        source_quote="",
        source_attribution="",
    )
    monkeypatch.setattr(WordlePresenter, "build_quote_block", classmethod(lambda _cls, _game: ""))

    caption = WordlePresenter.build_win_caption(game, DISPLAY_AMOUNT, DISPLAY_AMOUNT + 1)

    assert stats_utils.escape_special_characters(CreditAmount.format_credit_amount(DISPLAY_AMOUNT)) in caption
    assert stats_utils.escape_special_characters(CreditAmount.format_credit_amount(DISPLAY_AMOUNT + 1)) in caption


@pytest.mark.asyncio
async def test_holiday_credit_announcement_formats_reward(mocker):
    holidays = object.__new__(Holidays)
    holidays.credits = MagicMock()
    context = MagicMock()
    context.bot.send_message = AsyncMock()
    mocker.patch("src.models.events.holidays.random.randint", return_value=DISPLAY_AMOUNT)

    await holidays.gift_credits_to_all_users(context, "holiday", "details")

    text = context.bot.send_message.call_args.kwargs["text"]
    assert stats_utils.escape_special_characters(CreditAmount.format_credit_amount(DISPLAY_AMOUNT)) in text

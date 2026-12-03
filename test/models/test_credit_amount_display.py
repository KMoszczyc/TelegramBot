from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.config.enums import CreditActionType, LuckyScoreType, PokerStreet, RouletteBetType, TournamentState
from src.core.credit_amount import CreditAmount
from src.models.core.credits import Credits
from src.models.games.roulette import Roulette
from src.models.tournaments.poker_table_renderer import render_poker_table
from src.models.tournaments.poker_tournament import PokerTournament
from src.models.tournaments.roulette_tournament import RouletteTournament
import src.stats.utils as stats_utils


USER_ID = 111
TARGET_ID = 222
DISPLAY_AMOUNT = 1_234_567_890


def make_credits(balance, user_ids=(USER_ID, TARGET_ID)):
    credits = MagicMock()
    credits.credits = {user_id: balance for user_id in user_ids}
    credits.update_credit_history = MagicMock()
    return credits


def make_credit_model(balances):
    credits = Credits.__new__(Credits)
    credits.credits = balances
    credits.update_credit_history = MagicMock()
    return credits


def test_credit_balance_and_daily_reward_messages_format_large_amounts(monkeypatch):
    credits = make_credit_model({USER_ID: DISPLAY_AMOUNT})
    monkeypatch.setattr(
        "src.models.core.credits.core_utils.are_you_lucky",
        lambda *_args, **_kwargs: (LuckyScoreType.NEUTRAL, None),
    )

    leaderboard = credits.show_credit_leaderboard({USER_ID: "large"})
    daily_message = credits.get_daily_credits(USER_ID)

    assert stats_utils.escape_special_characters(CreditAmount.format_credit_amount(DISPLAY_AMOUNT)) in leaderboard
    assert stats_utils.escape_special_characters(CreditAmount.format_credit_amount(DISPLAY_AMOUNT + 50_000)) in daily_message


def test_gift_and_steal_messages_format_large_amounts(monkeypatch):
    credits = make_credit_model({USER_ID: DISPLAY_AMOUNT * 2, TARGET_ID: DISPLAY_AMOUNT * 2})
    credits.calculate_steal_chance = lambda *_args, **_kwargs: 1.0
    monkeypatch.setattr("src.models.core.credits.random.random", lambda: 0.0)

    gift_message = credits.gift_credits(
        USER_ID,
        TARGET_ID,
        DISPLAY_AMOUNT,
        {USER_ID: "giver", TARGET_ID: "target"},
    )
    steal_message, success = credits.steal_credits(
        USER_ID,
        TARGET_ID,
        DISPLAY_AMOUNT,
        {USER_ID: "giver", TARGET_ID: "target"},
    )

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in gift_message
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in steal_message
    assert success is True


def test_bet_and_steal_leaderboards_format_large_amounts(monkeypatch):
    credits = make_credit_model({})
    bet_history = pd.DataFrame(
        {"action_type": [CreditActionType.BET.value], "credit_change": [DISPLAY_AMOUNT], "user_id": [USER_ID]}
    )
    credits.preprocess_credit_history = MagicMock(return_value=bet_history)
    bet_text = credits.show_top_bet_leaderboard({USER_ID: "large"}, SimpleNamespace())

    steal_history = pd.DataFrame(
        {
            "action_type": [CreditActionType.STEAL.value],
            "success": [True],
            "credit_change": [DISPLAY_AMOUNT],
            "user_id": [USER_ID],
            "target_user_id": [TARGET_ID],
        }
    )
    credits.preprocess_credit_history = MagicMock(return_value=steal_history)
    monkeypatch.setattr(
        "src.models.core.credits.core_utils.generate_response_headline",
        lambda *_args, **kwargs: kwargs["label"],
    )
    steal_text = credits.show_steal_leaderboard(
        {USER_ID: "large", TARGET_ID: "target"}, SimpleNamespace(user_id=None)
    )

    escaped_amount = stats_utils.escape_special_characters(CreditAmount.format_credit_amount(DISPLAY_AMOUNT))
    assert escaped_amount in bet_text
    assert escaped_amount in steal_text


def test_roulette_result_formats_large_winnings():
    credits = make_credits(DISPLAY_AMOUNT)
    roulette = Roulette(credits)

    _, message, success = roulette.apply_bet(
        n=0,
        result=RouletteBetType.GREEN,
        user_id=USER_ID,
        bet_size=DISPLAY_AMOUNT,
        winning_rule=True,
        bet_type=RouletteBetType.GREEN,
        special_rule=True,
        payout_multiplier=35,
    )

    assert success is True
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT * 35) in message


def test_roulette_tournament_bets_and_results_format_large_amounts(monkeypatch):
    credits = make_credits(DISPLAY_AMOUNT * 2)
    tournament = RouletteTournament(1, 1, USER_ID, "one", credits, DISPLAY_AMOUNT, 5)
    tournament.add_player(TARGET_ID, "two")
    tournament.start_betting_round()

    bet_message = tournament.handle_game_message(USER_ID, f"bet red {DISPLAY_AMOUNT}")
    bets_summary = tournament.format_bets_summary()
    monkeypatch.setattr("src.models.tournaments.roulette_tournament.random.choice", lambda _values: 1)
    round_result = tournament.resolve_round()

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in bet_message
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in bets_summary
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT * 2) in round_result


def test_tournament_standings_and_final_results_format_large_amounts():
    credits = make_credits(DISPLAY_AMOUNT * 2)
    tournament = RouletteTournament(1, 1, USER_ID, "one", credits, DISPLAY_AMOUNT, 5)
    tournament.add_player(TARGET_ID, "two")
    tournament.players[USER_ID].total_bets = 1
    tournament.players[USER_ID].bet_history = [1]
    tournament.players[TARGET_ID].total_bets = 1
    tournament.players[TARGET_ID].bet_history = [2]
    tournament.players[USER_ID].tournament_credits = DISPLAY_AMOUNT
    tournament.players[TARGET_ID].tournament_credits = DISPLAY_AMOUNT - 1

    standings = tournament.get_standings()
    final_results = tournament.get_final_results()

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in standings
    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT * 2) in final_results


def test_poker_captions_and_keyboards_format_large_amounts():
    credits = make_credits(DISPLAY_AMOUNT * 2)
    tournament = PokerTournament(1, 1, USER_ID, "one", credits, DISPLAY_AMOUNT, 5)
    tournament.add_player(TARGET_ID, "two")
    tournament.pot = DISPLAY_AMOUNT
    tournament.state = TournamentState.BETTING
    tournament.current_turn_user_id = USER_ID
    tournament.street = PokerStreet.FLOP

    caption = tournament.format_table_caption()
    lobby_buttons = tournament.build_lobby_keyboard().inline_keyboard
    action_buttons = tournament.build_table_keyboard().inline_keyboard
    button_text = [button.text for row in lobby_buttons + action_buttons for button in row]

    assert CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in caption
    assert any(CreditAmount.format_credit_amount(DISPLAY_AMOUNT) in text for text in button_text)


def test_poker_table_renderer_handles_amounts_beyond_python_string_guard():
    amount = CreditAmount.parse_credit_amount("9" * 5_000)
    credits = make_credits(amount * 2, user_ids=(USER_ID,))
    tournament = PokerTournament(1, 1, USER_ID, "one", credits, amount, 5)
    tournament.players[USER_ID].tournament_credits = amount
    tournament.pot = amount

    rendered = render_poker_table(tournament)

    assert isinstance(rendered, bytes)
    assert len(rendered) > 1_000

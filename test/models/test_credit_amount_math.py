from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd

from src.config.enums import CreditActionType, PokerAction, STEAL_EVENTS
from src.core.utils import calculate_skewed_probability
from src.models.core.credits import Credits
from src.models.tournaments.poker_tournament import PokerTournament
from src.models.tournaments.roulette_tournament import RouletteTournament


USER_ID = 111
HUGE_AMOUNT = 10**400


def make_credits(balances):
    credits = Credits.__new__(Credits)
    credits.credits = balances
    credits.update_credit_history = MagicMock()
    return credits


def make_tournament_credits(balance):
    credits = MagicMock()
    credits.credits = {111: balance, 222: balance}
    credits.update_credit_history = MagicMock()
    return credits


def test_credit_updates_and_gifts_preserve_arbitrary_precision_amounts():
    amount = HUGE_AMOUNT
    credits = make_credits({111: amount + 5, 222: 10})

    message = credits.gift_credits(111, 222, amount, {111: "giver", 222: "receiver"})
    updated_balance, success = credits.update_credits(111, -5, CreditActionType.BET)

    assert "gifted" in message
    assert credits.credits == {111: 0, 222: amount + 10}
    assert (updated_balance, success) == (0, True)
    assert credits.update_credit_history.call_args.args[1] == -5


def test_critical_steal_failure_effect_is_exact_for_huge_amounts():
    amount = HUGE_AMOUNT

    result = STEAL_EVENTS[2].apply_effect(amount=amount)

    assert result.credit_change == -(amount * 3 // 4)


def test_skewed_steal_probability_accepts_huge_integer_ratios():
    amount = 10**10_000

    assert calculate_skewed_probability(amount, amount * 4) == 0.25
    assert calculate_skewed_probability(amount, amount) == 0.0


def test_poker_bot_decision_handles_call_far_larger_than_stack():
    credits = make_tournament_credits(HUGE_AMOUNT * 2)
    tournament = PokerTournament(1, 1, USER_ID, "host", credits, HUGE_AMOUNT, 5)
    tournament.add_bot_player()
    bot = tournament.players[-1]
    bot.tournament_credits = 1
    bot.current_bet = 0
    tournament.pot = HUGE_AMOUNT
    tournament.current_street_bet = HUGE_AMOUNT
    tournament._rng = SimpleNamespace(random=lambda: 0.5)
    tournament._estimate_bot_hand_strength = lambda _bot: 0.5

    assert tournament._decide_bot_action(bot) == (PokerAction.FOLD, None)


def test_bet_leaderboard_uses_exact_absolute_integer_order(monkeypatch):
    exact_abs_max = -(2**63)
    near_abs_max = -(2**63 - 1)
    history = pd.DataFrame(
        {
            "action_type": [CreditActionType.BET.value, CreditActionType.BET.value],
            "credit_change": pd.Series([exact_abs_max, near_abs_max], dtype=np.int64),
            "user_id": [1, 2],
        }
    )
    credits = make_credits({})
    credits.preprocess_credit_history = MagicMock(return_value=history)
    monkeypatch.setattr("src.models.core.credits.core_utils.max_str_length_in_list", lambda values: 5)

    result = credits.show_top_bet_leaderboard({1: "exact", 2: "near"}, SimpleNamespace())

    assert result.index("exact\\:") < result.index("near\\:")


def test_steal_leaderboard_sums_python_integers_without_overflow(monkeypatch):
    history = pd.DataFrame(
        {
            "action_type": [CreditActionType.STEAL.value] * 3,
            "success": [True, True, True],
            "credit_change": pd.Series([-(2**62), -(2**62), -(2**62 - 1)], dtype=np.int64),
            "user_id": [1, 1, 2],
            "target_user_id": [3, 3, 3],
        }
    )
    credits = make_credits({})
    credits.preprocess_credit_history = MagicMock(return_value=history)
    monkeypatch.setattr(
        "src.models.core.credits.core_utils.generate_response_headline",
        lambda *_args, **kwargs: kwargs["label"],
    )
    monkeypatch.setattr("src.models.core.credits.core_utils.max_str_length_in_list", lambda values: 5)

    result = credits.show_steal_leaderboard({1: "exact", 2: "near", 3: "target"}, SimpleNamespace(user_id=None))

    assert result.index("exact\\:") < result.index("near\\:")
    assert "9\\.223\\.372\\.036\\.854\\.775\\.808" in result


def test_roulette_tournament_payout_avoids_float_overflow():
    credits = make_tournament_credits(HUGE_AMOUNT * 2)
    tournament = RouletteTournament(1, 1, 111, "one", credits, HUGE_AMOUNT, 5)
    tournament.add_player(222, "two")
    tournament.players[111].total_bets = 1
    tournament.players[111].bet_history = [1]
    tournament.players[222].total_bets = 1
    tournament.players[222].bet_history = [2]
    tournament.players[111].tournament_credits = HUGE_AMOUNT
    tournament.players[222].tournament_credits = HUGE_AMOUNT - 1

    payouts = tournament.apply_final_multipliers()

    assert payouts == {111: HUGE_AMOUNT * 2, 222: (HUGE_AMOUNT - 1) // 2}


def test_poker_blinds_are_rounded_without_float_overflow():
    credits = make_tournament_credits(HUGE_AMOUNT * 2)
    tournament = PokerTournament(1, 1, 111, "one", credits, HUGE_AMOUNT, 5)

    small_blind, big_blind, ante = tournament.get_blinds_and_ante()

    assert small_blind == HUGE_AMOUNT // 40
    assert big_blind == HUGE_AMOUNT // 20
    assert ante == 0


def test_poker_half_pot_raise_preset_handles_huge_pot():
    credits = make_tournament_credits(HUGE_AMOUNT * 2)
    tournament = PokerTournament(1, 1, 111, "one", credits, HUGE_AMOUNT, 5)
    player = tournament.players[111]
    player.current_bet = 0
    player.tournament_credits = HUGE_AMOUNT
    tournament.current_street_bet = 0
    tournament.min_raise_increment = 1
    tournament.pot = HUGE_AMOUNT

    presets = tournament.get_raise_presets(111)

    assert presets["half_pot"] == HUGE_AMOUNT // 2

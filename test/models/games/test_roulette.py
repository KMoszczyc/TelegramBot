from unittest.mock import MagicMock

import pytest

from src.config.enums import CreditActionType, ErrorMessage, RouletteBetType
from src.models.games.roulette import Roulette

USER_ID = 111
DEFAULT_BALANCE = 1000


@pytest.fixture()
def credits_mock():
    mock = MagicMock()
    mock.credits = {USER_ID: DEFAULT_BALANCE}
    mock.update_credit_history = MagicMock()
    return mock


@pytest.fixture()
def roulette(credits_mock):
    return Roulette(credits_mock)


# ── parse_bet ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "arg, expected",
    [
        pytest.param("red", RouletteBetType.RED, id="red"),
        pytest.param("black", RouletteBetType.BLACK, id="black"),
        pytest.param("green", RouletteBetType.GREEN, id="green"),
        pytest.param("odd", RouletteBetType.ODD, id="odd"),
        pytest.param("even", RouletteBetType.EVEN, id="even"),
        pytest.param("high", RouletteBetType.HIGH, id="high"),
        pytest.param("low", RouletteBetType.LOW, id="low"),
        pytest.param("single_number", RouletteBetType.SINGLE_NUMBER, id="single_number"),
    ],
)
def test_parse_bet_valid(roulette, arg, expected):
    result = roulette.parse_bet(arg)

    assert result == expected


@pytest.mark.parametrize(
    "arg",
    [
        pytest.param("", id="empty_string"),
        pytest.param("invalid", id="invalid_string"),
        pytest.param("RED", id="uppercase"),
        pytest.param("123", id="number_string"),
    ],
)
def test_parse_bet_invalid_returns_none(roulette, arg):
    result = roulette.parse_bet(arg)

    assert result == RouletteBetType.NONE


# ── play – early exits ──────────────────────────────────────────────


def test_play_insufficient_credits(roulette):
    roulette.credits.credits[USER_ID] = 5

    credit_change, message, success = roulette.play(USER_ID, 10, "red")

    assert credit_change == 0
    assert message == ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS
    assert success is False


def test_play_user_not_in_credits_dict(roulette):
    unknown_user = 999

    credit_change, message, success = roulette.play(unknown_user, 10, "red")

    assert credit_change == 0
    assert message == ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS
    assert success is False


def test_play_invalid_bet_type(roulette):
    credit_change, message, success = roulette.play(USER_ID, 10, "invalid")

    assert credit_change == 0
    assert message == ErrorMessage.ROULETTE_INVALID_BET
    assert success is False


def test_play_exact_balance_allowed(mocker, roulette):
    roulette.credits.credits[USER_ID] = 50
    mocker.patch("src.models.games.roulette.random.choice", return_value=1)

    credit_change, message, success = roulette.play(USER_ID, 50, "red")

    assert credit_change == 50
    assert message != ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS
    assert message != ErrorMessage.ROULETTE_INVALID_BET


# ── play – routing ──────────────────────────────────────────────────


@pytest.mark.parametrize(
    "bet_arg, delegated_method",
    [
        pytest.param("red", "play_red_black", id="red_routes_to_red_black"),
        pytest.param("black", "play_red_black", id="black_routes_to_red_black"),
        pytest.param("green", "play_red_black", id="green_routes_to_red_black"),
        pytest.param("odd", "play_odd_even", id="odd_routes_to_odd_even"),
        pytest.param("even", "play_odd_even", id="even_routes_to_odd_even"),
        pytest.param("high", "play_high_low", id="high_routes_to_high_low"),
        pytest.param("low", "play_high_low", id="low_routes_to_high_low"),
    ],
)
def test_play_routes_to_correct_method(mocker, roulette, bet_arg, delegated_method):
    spy = mocker.patch.object(roulette, delegated_method, return_value=(10, "msg", True))

    roulette.play(USER_ID, 10, bet_arg)

    spy.assert_called_once()


# ── play_red_black ──────────────────────────────────────────────────


@pytest.mark.parametrize(
    "rolled_number, bet_type, should_win",
    [
        pytest.param(1, RouletteBetType.RED, True, id="red_bet_red_result_wins"),
        pytest.param(2, RouletteBetType.BLACK, True, id="black_bet_black_result_wins"),
        pytest.param(1, RouletteBetType.BLACK, False, id="black_bet_red_result_loses"),
        pytest.param(2, RouletteBetType.RED, False, id="red_bet_black_result_loses"),
        pytest.param(0, RouletteBetType.RED, False, id="red_bet_green_result_loses"),
        pytest.param(0, RouletteBetType.BLACK, False, id="black_bet_green_result_loses"),
    ],
)
def test_play_red_black_outcomes(mocker, roulette, rolled_number, bet_type, should_win):
    mocker.patch("src.models.games.roulette.random.choice", return_value=rolled_number)
    bet_size = 100

    credit_change, message, success = roulette.play_red_black(USER_ID, bet_size, bet_type)

    assert success is should_win
    if should_win:
        assert credit_change == bet_size
        assert "Congrats" in message
        assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size
    else:
        assert credit_change == -bet_size
        assert "lose" in message.lower()
        assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size


def test_play_red_black_green_bet_wins_35x(mocker, roulette):
    mocker.patch("src.models.games.roulette.random.choice", return_value=0)
    bet_size = 10

    credit_change, message, success = roulette.play_red_black(USER_ID, bet_size, RouletteBetType.GREEN)

    assert success is True
    assert credit_change == bet_size * 35
    assert "Congrats" in message
    assert f"{bet_size * 35} credits" in message
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size * 35


def test_play_red_black_green_bet_loses_on_non_zero(mocker, roulette):
    mocker.patch("src.models.games.roulette.random.choice", return_value=5)
    bet_size = 10

    credit_change, message, success = roulette.play_red_black(USER_ID, bet_size, RouletteBetType.GREEN)

    assert success is False
    assert credit_change == -bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size


# ── play_odd_even ───────────────────────────────────────────────────


@pytest.mark.parametrize(
    "rolled_number, bet_type, should_win",
    [
        pytest.param(3, RouletteBetType.ODD, True, id="odd_bet_odd_result_wins"),
        pytest.param(4, RouletteBetType.EVEN, True, id="even_bet_even_result_wins"),
        pytest.param(3, RouletteBetType.EVEN, False, id="even_bet_odd_result_loses"),
        pytest.param(4, RouletteBetType.ODD, False, id="odd_bet_even_result_loses"),
    ],
)
def test_play_odd_even_outcomes(mocker, roulette, rolled_number, bet_type, should_win):
    mocker.patch("src.models.games.roulette.random.choice", return_value=rolled_number)
    bet_size = 100

    credit_change, message, success = roulette.play_odd_even(USER_ID, bet_size, bet_type)

    assert success is should_win
    if should_win:
        assert credit_change == bet_size
        assert "Congrats" in message
        assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size
    else:
        assert credit_change == -bet_size
        assert "lose" in message.lower()
        assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size


@pytest.mark.parametrize(
    "bet_type",
    [
        pytest.param(RouletteBetType.ODD, id="odd_bet_on_zero"),
        pytest.param(RouletteBetType.EVEN, id="even_bet_on_zero"),
    ],
)
def test_play_odd_even_zero_always_loses(mocker, roulette, bet_type):
    mocker.patch("src.models.games.roulette.random.choice", return_value=0)
    bet_size = 50

    credit_change, message, success = roulette.play_odd_even(USER_ID, bet_size, bet_type)

    assert success is False
    assert credit_change == -bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size


# ── play_high_low ───────────────────────────────────────────────────


@pytest.mark.parametrize(
    "rolled_number, bet_type, should_win",
    [
        pytest.param(19, RouletteBetType.HIGH, True, id="high_bet_19_wins"),
        pytest.param(36, RouletteBetType.HIGH, True, id="high_bet_36_wins"),
        pytest.param(1, RouletteBetType.LOW, True, id="low_bet_1_wins"),
        pytest.param(18, RouletteBetType.LOW, True, id="low_bet_18_wins"),
        pytest.param(19, RouletteBetType.LOW, False, id="low_bet_19_loses"),
        pytest.param(1, RouletteBetType.HIGH, False, id="high_bet_1_loses"),
    ],
)
def test_play_high_low_outcomes(mocker, roulette, rolled_number, bet_type, should_win):
    mocker.patch("src.models.games.roulette.random.choice", return_value=rolled_number)
    bet_size = 100

    credit_change, message, success = roulette.play_high_low(USER_ID, bet_size, bet_type)

    assert success is should_win
    if should_win:
        assert credit_change == bet_size
        assert "Congrats" in message
        assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size
    else:
        assert credit_change == -bet_size
        assert "lose" in message.lower()
        assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size


@pytest.mark.parametrize(
    "bet_type",
    [
        pytest.param(RouletteBetType.HIGH, id="high_bet_on_zero"),
        pytest.param(RouletteBetType.LOW, id="low_bet_on_zero"),
    ],
)
def test_play_high_low_zero_always_loses(mocker, roulette, bet_type):
    mocker.patch("src.models.games.roulette.random.choice", return_value=0)
    bet_size = 50

    credit_change, message, success = roulette.play_high_low(USER_ID, bet_size, bet_type)

    assert success is False
    assert credit_change == -bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size


# ── apply_bet ───────────────────────────────────────────────────────


def test_apply_bet_winning_updates_balance_and_history(roulette):
    bet_size = 100

    credit_change, message, success = roulette.apply_bet(
        n=7,
        result=RouletteBetType.RED,
        user_id=USER_ID,
        bet_size=bet_size,
        winning_rule=True,
        bet_type=RouletteBetType.RED,
    )

    assert credit_change == bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size
    assert success is True
    assert "Congrats" in message
    assert f"{bet_size} credits" in message
    roulette.credits.update_credit_history.assert_called_once_with(
        USER_ID,
        bet_size,
        CreditActionType.BET,
        RouletteBetType.RED,
        True,
        metadata={"bet_size": bet_size, "all_in": False, "rolled_number": 7, "rolled_result": "red"},
    )


def test_apply_bet_losing_updates_balance_and_history(roulette):
    bet_size = 100

    credit_change, message, success = roulette.apply_bet(
        n=7,
        result=RouletteBetType.RED,
        user_id=USER_ID,
        bet_size=bet_size,
        winning_rule=False,
        bet_type=RouletteBetType.BLACK,
    )

    assert credit_change == -bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size
    assert success is False
    assert "lose" in message.lower()
    assert f"{bet_size} credits" in message
    roulette.credits.update_credit_history.assert_called_once_with(
        USER_ID,
        -bet_size,
        CreditActionType.BET,
        RouletteBetType.BLACK,
        False,
        metadata={"bet_size": bet_size, "all_in": False, "rolled_number": 7, "rolled_result": "red"},
    )


def test_apply_bet_special_rule_35x_payout(roulette):
    bet_size = 10

    credit_change, message, success = roulette.apply_bet(
        n=0,
        result=RouletteBetType.GREEN,
        user_id=USER_ID,
        bet_size=bet_size,
        winning_rule=True,
        bet_type=RouletteBetType.GREEN,
        special_rule=True,
        payout_multiplier=35,
    )

    assert credit_change == bet_size * 35
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size * 35
    assert success is True
    assert f"{bet_size * 35} credits" in message
    roulette.credits.update_credit_history.assert_called_once_with(
        USER_ID,
        bet_size * 35,
        CreditActionType.BET,
        RouletteBetType.GREEN,
        True,
        metadata={"bet_size": bet_size, "all_in": False, "rolled_number": 0, "rolled_result": "green"},
    )


def test_apply_bet_message_contains_rolled_number_and_result(roulette):
    _, message, _ = roulette.apply_bet(
        n=17,
        result=RouletteBetType.BLACK,
        user_id=USER_ID,
        bet_size=10,
        winning_rule=False,
        bet_type=RouletteBetType.RED,
    )

    assert "*17*" in message
    assert "*black*" in message


# ── integration through play() ──────────────────────────────────────


def test_play_full_flow_win(mocker, roulette):
    mocker.patch("src.models.games.roulette.random.choice", return_value=1)
    bet_size = 50

    credit_change, message, success = roulette.play(USER_ID, bet_size, "red")

    assert success is True
    assert credit_change == bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + bet_size
    roulette.credits.update_credit_history.assert_called_once()


def test_play_full_flow_lose(mocker, roulette):
    mocker.patch("src.models.games.roulette.random.choice", return_value=2)
    bet_size = 50

    credit_change, message, success = roulette.play(USER_ID, bet_size, "red")

    assert success is False
    assert credit_change == -bet_size
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE - bet_size
    roulette.credits.update_credit_history.assert_called_once()


def test_play_drains_all_credits(mocker, roulette):
    mocker.patch("src.models.games.roulette.random.choice", return_value=2)
    roulette.credits.credits[USER_ID] = 100

    credit_change, message, success = roulette.play(USER_ID, 100, "red")

    assert success is False
    assert credit_change == -100
    assert roulette.credits.credits[USER_ID] == 0


def test_green_roulette_payout_is_exact_for_huge_amounts(roulette):
    amount = 10**400
    roulette.credits.credits[USER_ID] = amount

    credit_change, _, success = roulette.apply_bet(
        n=0,
        result=RouletteBetType.GREEN,
        user_id=USER_ID,
        bet_size=amount,
        winning_rule=True,
        bet_type=RouletteBetType.GREEN,
        special_rule=True,
        payout_multiplier=35,
    )

    assert success is True
    assert credit_change == amount * 35
    assert roulette.credits.credits[USER_ID] == amount * 36


def test_roulette_loss_is_exact_for_huge_amounts(roulette):
    amount = 10**400
    roulette.credits.credits[USER_ID] = amount

    credit_change, _, success = roulette.apply_bet(
        n=1,
        result=RouletteBetType.RED,
        user_id=USER_ID,
        bet_size=amount,
        winning_rule=False,
        bet_type=RouletteBetType.BLACK,
    )

    assert success is False
    assert credit_change == -amount
    assert roulette.credits.credits[USER_ID] == 0


# ── placements, multi-bet & interactive session ──────────────────────


@pytest.mark.parametrize(
    "token, expected_type, expected_target, expected_key, expected_mult",
    [
        pytest.param("0", RouletteBetType.GREEN, None, "green", 35, id="zero_unifies_with_green"),
        pytest.param("n0", RouletteBetType.GREEN, None, "green", 35, id="n0_unifies_with_green"),
        pytest.param("#0", RouletteBetType.GREEN, None, "green", 35, id="hash0_unifies_with_green"),
        pytest.param("green", RouletteBetType.GREEN, None, "green", 35, id="green"),
        pytest.param("17", RouletteBetType.SINGLE_NUMBER, 17, "n17", 35, id="num_17"),
        pytest.param("n36", RouletteBetType.SINGLE_NUMBER, 36, "n36", 35, id="num_36"),
        pytest.param("#1", RouletteBetType.SINGLE_NUMBER, 1, "n1", 35, id="num_1"),
        pytest.param("d1", RouletteBetType.DOZEN, 1, "d1", 2, id="d1"),
        pytest.param("1-12", RouletteBetType.DOZEN, 1, "d1", 2, id="1-12"),
        pytest.param("2nd12", RouletteBetType.DOZEN, 2, "d2", 2, id="2nd12"),
        pytest.param("25-36", RouletteBetType.DOZEN, 3, "d3", 2, id="25-36"),
        pytest.param("col1", RouletteBetType.COLUMN, 1, "c1", 2, id="col1"),
        pytest.param("c2", RouletteBetType.COLUMN, 2, "c2", 2, id="c2"),
        pytest.param("column3", RouletteBetType.COLUMN, 3, "c3", 2, id="column3"),
        pytest.param("1-18", RouletteBetType.LOW, None, "low", 1, id="low_alias"),
        pytest.param("19-36", RouletteBetType.HIGH, None, "high", 1, id="high_alias"),
        pytest.param("RED", RouletteBetType.RED, None, "red", 1, id="uppercase_red"),
    ],
)
def test_parse_placement_valid(token, expected_type, expected_target, expected_key, expected_mult):
    from src.models.games.roulette import parse_placement

    placement = parse_placement(token)
    assert placement is not None
    assert placement.bet_type == expected_type
    assert placement.target == expected_target
    assert placement.key == expected_key
    assert placement.payout_multiplier == expected_mult


@pytest.mark.parametrize("token", ["", "37", "-1", "d4", "col0", "purple", "single_number"])
def test_parse_placement_invalid(token):
    from src.models.games.roulette import parse_placement

    assert parse_placement(token) is None


@pytest.mark.parametrize(
    "token, rolled_number, expected_won, expected_mult",
    [
        pytest.param("green", 0, True, 35, id="green_wins_0"),
        pytest.param("green", 1, False, -1, id="green_loses_1"),
        pytest.param("17", 17, True, 35, id="num17_wins_17"),
        pytest.param("17", 0, False, -1, id="num17_loses_0"),
        pytest.param("d1", 0, False, -1, id="d1_loses_0"),
        pytest.param("d1", 1, True, 2, id="d1_wins_1"),
        pytest.param("d1", 12, True, 2, id="d1_wins_12"),
        pytest.param("d1", 13, False, -1, id="d1_loses_13"),
        pytest.param("d2", 13, True, 2, id="d2_wins_13"),
        pytest.param("d2", 24, True, 2, id="d2_wins_24"),
        pytest.param("d3", 25, True, 2, id="d3_wins_25"),
        pytest.param("d3", 36, True, 2, id="d3_wins_36"),
        pytest.param("c1", 0, False, -1, id="c1_loses_0"),
        pytest.param("c1", 1, True, 2, id="c1_wins_1"),
        pytest.param("c2", 2, True, 2, id="c2_wins_2"),
        pytest.param("c3", 3, True, 2, id="c3_wins_3"),
        pytest.param("c3", 36, True, 2, id="c3_wins_36"),
        pytest.param("c1", 36, False, -1, id="c1_loses_36"),
    ],
)
def test_placement_evaluate_boundaries(token, rolled_number, expected_won, expected_mult):
    from src.models.games.roulette import parse_placement

    placement = parse_placement(token)
    assert placement is not None
    assert placement.evaluate(rolled_number) == (expected_won, expected_mult)


@pytest.mark.parametrize(
    "args, balance, expected_kind, expected_mode, expected_pool, expected_all_in",
    [
        pytest.param([], 1000, "open_slip", "chips", 0, False, id="bare_bet_opens_chips"),
        pytest.param(["500"], 1000, "open_slip", "split", 500, False, id="amount_opens_split"),
        pytest.param(["1e4"], 20000, "open_slip", "split", 10000, False, id="scientific_amount_opens_split"),
        pytest.param(["all"], 1000, "open_slip", "split", 1000, True, id="all_opens_split_all_in"),
        pytest.param(["red", "200"], 1000, "instant_spin", "chips", 0, False, id="legacy_2arg_red"),
        pytest.param(["17", "1000"], 1000, "instant_spin", "chips", 0, True, id="2arg_num_exact_balance_all_in"),
        pytest.param(["low"], 1000, "error", "chips", 0, False, id="single_placement_error"),
        pytest.param(["red", "100", "extra"], 1000, "error", "chips", 0, False, id="too_many_args_error"),
        pytest.param([], 0, "error", "chips", 0, False, id="zero_balance_bare_bet"),
        pytest.param(["500"], 100, "error", "chips", 0, False, id="pool_exceeds_balance"),
    ],
)
def test_parse_bet_invocation(args, balance, expected_kind, expected_mode, expected_pool, expected_all_in):
    from src.models.games.roulette import parse_bet_invocation

    inv = parse_bet_invocation(args, balance)
    assert inv.kind == expected_kind
    if expected_kind == "open_slip":
        assert inv.mode.value == expected_mode
        assert inv.pool_amount == expected_pool
        assert inv.pool_is_all_in is expected_all_in
    elif expected_kind == "instant_spin":
        assert inv.is_all_in is expected_all_in
    else:
        assert inv.error != ""


@pytest.mark.parametrize(
    "bet_arg, rolled_num, expected_change, expected_success",
    [
        pytest.param("0", 0, 3500, True, id="zero_hits_35x"),
        pytest.param("17", 17, 3500, True, id="single_num_hits_35x"),
        pytest.param("17", 18, -100, False, id="single_num_misses"),
        pytest.param("1-12", 12, 200, True, id="dozen_hits_2x"),
        pytest.param("1-12", 13, -100, False, id="dozen_misses"),
        pytest.param("col3", 3, 200, True, id="column_hits_2x"),
        pytest.param("col3", 0, -100, False, id="column_zero_misses"),
    ],
)
def test_play_new_single_placements(roulette, monkeypatch, bet_arg, rolled_num, expected_change, expected_success):
    monkeypatch.setattr("src.models.games.roulette.random.choice", lambda _: rolled_num)
    change, _, success = roulette.play(USER_ID, 100, bet_arg, record_history=False)
    assert change == expected_change
    assert success is expected_success
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE + expected_change


def test_play_multi_push_win_loss_and_metadata(roulette, monkeypatch):
    from src.models.games.roulette import parse_placement

    red = parse_placement("red")
    black = parse_placement("black")
    num17 = parse_placement("17")
    assert red and black and num17

    monkeypatch.setattr("src.models.games.roulette.random.choice", lambda _: 17)
    res_push = roulette.play_multi(USER_ID, [(red, 500), (black, 500)], record_history=True)
    assert res_push.ok is True
    assert res_push.base_credit_change == 0
    assert res_push.is_all_in is True
    assert res_push.summary_bet_type == RouletteBetType.MULTI
    assert roulette.credits.credits[USER_ID] == DEFAULT_BALANCE
    call_kwargs = roulette.credits.update_credit_history.call_args.kwargs
    assert len(call_kwargs["metadata"]["bets"]) == 2

    roulette.credits.update_credit_history.reset_mock()
    monkeypatch.setattr("src.models.games.roulette.random.choice", lambda _: 17)
    res_single = roulette.play_multi(USER_ID, [(num17, 100)], record_history=True)
    assert res_single.ok is True
    assert res_single.summary_bet_type == RouletteBetType.SINGLE_NUMBER
    assert res_single.base_credit_change == 3500
    assert res_single.is_all_in is False


def test_roulette_session_split_remainder_mode_switch_undo_and_keyboard():
    from src.models.games.roulette import (
        RouletteInputMode,
        RouletteSession,
        RouletteTab,
        build_roulette_keyboard,
        parse_roulette_callback_data,
    )

    session = RouletteSession.create(
        chat_id=1,
        thread_id=None,
        user_id=USER_ID,
        username="Alice",
        mode=RouletteInputMode.SPLIT,
        pool_amount=10_000,
    )
    balance = 20_000

    for key in ("low", "odd", "n17"):
        changed, _ = session.handle_betting_action("p", key, balance)
        assert changed is True

    resolved = session.get_resolved_stakes(balance)
    assert [amt for _, amt in resolved] == [3334, 3333, 3333]
    assert sum(amt for _, amt in resolved) == 10_000

    changed, _ = session.handle_betting_action("mode", "", balance)
    assert changed is True
    assert session.mode == RouletteInputMode.CHIPS
    assert [amt for _, amt in session.get_resolved_stakes(balance)] == [3334, 3333, 3333]

    changed, _ = session.handle_betting_action("ch", "1k", balance)
    assert changed is True
    changed, _ = session.handle_betting_action("p", "low", balance)
    assert changed is True
    assert session.get_resolved_stakes(balance)[0][1] == 4334

    changed, _ = session.handle_betting_action("undo", "", balance)
    assert changed is True
    assert session.get_resolved_stakes(balance)[0][1] == 3334

    changed, _ = session.handle_betting_action("clear", "", balance)
    assert changed is True
    assert session.get_resolved_stakes(balance) == []

    changed, _ = session.handle_betting_action("undo", "", balance)
    assert changed is True
    assert len(session.get_resolved_stakes(balance)) == 3

    for tab in (RouletteTab.OUTSIDE, RouletteTab.NUMBERS):
        session.handle_betting_action("tab", tab.value, balance)
        kb = build_roulette_keyboard(session, balance)
        for row in kb.inline_keyboard:
            for btn in row:
                assert btn.callback_data is not None
                assert len(btn.callback_data.encode("utf-8")) <= 64
                parsed = parse_roulette_callback_data(btn.callback_data)
                assert parsed is not None
                assert parsed[0] == session.session_id


def test_roulette_session_custom_amount():
    from src.models.games.roulette import RouletteInputMode, RouletteSession

    session = RouletteSession.create(
        chat_id=1,
        thread_id=None,
        user_id=USER_ID,
        username="Alice",
        mode=RouletteInputMode.SPLIT,
        pool_amount=1000,
    )
    ok, _ = session.apply_custom_amount("25000", wallet_balance=50_000)
    assert ok is True
    assert session.pool_amount == 25_000

    ok_too_high, _ = session.apply_custom_amount("100000", wallet_balance=50_000)
    assert ok_too_high is False

    ok_all, _ = session.apply_custom_amount("all", wallet_balance=50_000)
    assert ok_all is True
    assert session.pool_is_all_in is True
    assert session.effective_pool(50_000) == 50_000

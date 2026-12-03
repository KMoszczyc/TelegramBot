import sys

import pytest

from src.core.credit_amount import (
    CreditAmountAll,
    format_credit_amount,
    parse_credit_amount,
    resolve_credit_amount,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("1e10", 10**10), ("1.5e5", 150_000), ("1.5e1", 15), ("1e0", 1)],
)
def test_parse_exact_scientific_whole_credits(raw, expected):
    assert parse_credit_amount(raw) == expected


@pytest.mark.parametrize("raw", ["0", "-1", "1.5", "1e-1", "NaN", "Infinity", "not-a-number"])
def test_reject_invalid_credit_amounts(raw):
    with pytest.raises(ValueError):
        parse_credit_amount(raw)


def test_parse_all_only_when_enabled():
    assert parse_credit_amount("all", allow_all=True) is CreditAmountAll.ALL
    with pytest.raises(ValueError):
        parse_credit_amount("all")


def test_resolve_all_requires_positive_available_amount():
    assert resolve_credit_amount(CreditAmountAll.ALL, all_amount=25) == 25
    with pytest.raises(ValueError):
        resolve_credit_amount(CreditAmountAll.ALL)
    with pytest.raises(ValueError):
        resolve_credit_amount(CreditAmountAll.ALL, all_amount=0)


def test_parse_five_thousand_digit_credit_without_changing_python_guard():
    raw = "9" * 5_000
    guard_before = sys.get_int_max_str_digits()

    value = parse_credit_amount(raw)

    assert value == 10**5_000 - 1
    assert sys.get_int_max_str_digits() == guard_before


def test_format_credit_amount_uses_dot_separators():
    assert format_credit_amount(0) == "0"
    assert format_credit_amount(999) == "999"
    assert format_credit_amount(1_000) == "1.000"
    assert format_credit_amount(50_000) == "50.000"
    assert format_credit_amount(999_999_999) == "999.999.999"
    assert format_credit_amount(1_000_000_000) == "1.000.000.000"
    assert format_credit_amount(1_234_567_890) == "1.234.567.890"
    assert format_credit_amount(12_300_000_000) == "12.300.000.000"
    assert format_credit_amount(-1_000_000_000) == "-1.000.000.000"


def test_format_credit_amount_keeps_dotted_form_while_it_fits_a_message():
    value = parse_credit_amount("9" * 3_000)

    display = format_credit_amount(value)

    assert display.startswith("999.999.999")
    assert display.endswith(".999")
    assert "e" not in display
    assert len(display) == 3_999


def test_format_extremely_large_credit_is_rounded_to_two_decimals():
    value = parse_credit_amount("9" * 5_000)

    assert format_credit_amount(value) == "1.00e5000"
    assert len(format_credit_amount(value)) < 4_096

    rounded_down = parse_credit_amount("1234567" + "0" * 3_493)
    rounded_up = parse_credit_amount("1235567" + "0" * 3_493)

    assert format_credit_amount(rounded_down) == "1.23e3499"
    assert format_credit_amount(rounded_up) == "1.24e3499"

import pandas as pd

from src.config.enums import ArgType
from src.core.arg_parser import ArgParser
from src.models.data.command_args import CommandArgs


def credit_amount_arg_type():
    arg_type = getattr(ArgType, "CREDIT_AMOUNT", None)
    assert arg_type is not None, "ArgType.CREDIT_AMOUNT has not been added"
    return arg_type


def test_credit_arg_bypasses_max_int_and_command_max():
    args = CommandArgs(args=["1e10"], expected_args=[credit_amount_arg_type()], max_number=100)

    parsed = ArgParser.parse_args(pd.DataFrame(), args)

    assert parsed.error == ""
    assert parsed.number == 10**10


def test_generic_positive_int_still_obeys_max_int():
    args = CommandArgs(args=["2147483648"], expected_args=[ArgType.POSITIVE_INT])

    parsed = ArgParser.parse_args(pd.DataFrame(), args)

    assert parsed.error


def test_all_parses_only_when_credit_field_allows_it():
    args = CommandArgs(args=["all"], expected_args=[credit_amount_arg_type()])
    args.allow_all_amount = True

    parsed = ArgParser.parse_args(pd.DataFrame(), args)

    assert parsed.error == ""
    assert parsed.number.value == "all"


def test_all_is_rejected_for_credit_field_without_permission():
    args = CommandArgs(args=["all"], expected_args=[credit_amount_arg_type()])

    parsed = ArgParser.parse_args(pd.DataFrame(), args)

    assert parsed.error

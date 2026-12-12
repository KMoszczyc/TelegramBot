import pandas as pd
import pytest

import src.core.utils as core_utils
from src.config.enums import ArgType, PeriodFilterMode
from src.core.arg_parser import ArgParser
from src.core.command_logger import CommandLogger
from src.models.data.command_args import CommandArgs


def _users_df() -> pd.DataFrame:
    return pd.DataFrame(
        {"final_username": ["tru_czapaj", "taimothei", "Cienki Kuba", "Kamil", "wojea", "Damian Hry"]},
        index=pd.Index([101, 102, 103, 104, 105, 106], name="user_id"),
    )


@pytest.mark.parametrize(
    ("raw_args", "expected"),
    [
        pytest.param(['"kamil,wojea"', "90d"], ["kamil,wojea", "90d"], id="single_token_quoted_pair"),
        pytest.param(['"Cienki', "Kuba,", 'Kamil"', "30d"], ["Cienki Kuba, Kamil", "30d"], id="multi_token_quoted_with_spaces"),
        pytest.param(['"Cienki', 'Kuba"'], ["Cienki Kuba"], id="single_spaced_user_quoted"),
        pytest.param(["kamil,wojea", "90d", "-v", "stacked"], ["kamil,wojea", "90d", "-v", "stacked"], id="unquoted_comma_pair"),
        pytest.param(['"Cienki', "Kuba"], ["Cienki Kuba"], id="unclosed_quote_preserves_tokens"),
    ],
)
def test_merge_spaced_args(raw_args, expected):
    cmd = CommandArgs(args=raw_args)
    merged = ArgParser.merge_spaced_args(cmd)
    assert merged.args == expected


@pytest.mark.parametrize(
    ("raw_args", "expected_users", "expected_single_user", "expected_period_mode", "expected_period_time"),
    [
        pytest.param(["Kamil"], ["Kamil"], "Kamil", PeriodFilterMode.TOTAL, -1, id="single_user"),
        pytest.param(["kamil,wojea", "90d"], ["Kamil", "wojea"], None, PeriodFilterMode.DAY, 90, id="unquoted_pair_with_period"),
        pytest.param(
            ['"Cienki', "Kuba,", '@wojea"', "30d"],
            ["Cienki Kuba", "wojea"],
            None,
            PeriodFilterMode.DAY,
            30,
            id="quoted_spaced_and_at_prefix",
        ),
        pytest.param(['"kamil,wojea"'], ["Kamil", "wojea"], None, PeriodFilterMode.TOTAL, -1, id="single_token_quoted_pair"),
        pytest.param(['"Damian,', "damian", 'hry"'], ["Damian Hry"], "Damian Hry", PeriodFilterMode.TOTAL, -1, id="partial_and_dedup"),
        pytest.param(["90d"], [], None, PeriodFilterMode.DAY, 90, id="period_only_no_user"),
    ],
)
def test_parse_users_positional_success(raw_args, expected_users, expected_single_user, expected_period_mode, expected_period_time):
    cmd = CommandArgs(args=raw_args, expected_args=[ArgType.USERS, ArgType.PERIOD], optional=[True, True])
    parsed = ArgParser.parse_args(_users_df(), cmd)

    assert parsed.error == ""
    assert parsed.users == expected_users
    assert parsed.selected_users == expected_users
    assert parsed.user == expected_single_user
    assert parsed.period_mode == expected_period_mode
    assert parsed.period_time == expected_period_time


@pytest.mark.parametrize(
    ("raw_args", "expected_error_substr"),
    [
        pytest.param(['"Kamil,', 'typoname"', "90d"], "Unknown user(s): typoname", id="unknown_user_in_list"),
        pytest.param(['"Kamil,', '"'], "empty entry", id="trailing_comma_empty_entry"),
        pytest.param(['""'], "User cannot be empty", id="empty_quoted_user"),
        pytest.param(["typoname"], "doesn't exist", id="single_unknown_user"),
    ],
)
def test_parse_users_errors(raw_args, expected_error_substr):
    cmd = CommandArgs(args=raw_args, expected_args=[ArgType.USERS, ArgType.PERIOD], optional=[True, True])
    parsed = ArgParser.parse_args(_users_df(), cmd)

    assert expected_error_substr in parsed.error


def test_parse_users_named_flag():
    cmd = CommandArgs(
        args=["-u", '"Cienki', "Kuba,", 'Kamil"', "-p", "30d", "-v", "line"],
        expected_args=[],
        available_named_args={"user": ArgType.USERS, "period": ArgType.PERIOD, "view": ArgType.STRING},
        available_named_args_aliases={"u": "user", "p": "period", "v": "view"},
    )
    parsed = ArgParser.parse_args(_users_df(), cmd)

    assert parsed.error == ""
    assert parsed.users == ["Cienki Kuba", "Kamil"]
    assert parsed.named_args["user"] == ["Cienki Kuba", "Kamil"]
    assert parsed.period_mode == PeriodFilterMode.DAY
    assert parsed.period_time == 30
    assert parsed.named_args["view"] == "line"


@pytest.mark.parametrize(
    ("users", "expected_fragment"),
    [
        pytest.param([], "Spamchart  (total):", id="no_users"),
        pytest.param(["Kamil"], "Spamchart for Kamil (total):", id="one_user"),
        pytest.param(["Kamil", "wojea"], "Spamchart for Kamil, wojea (total):", id="two_users"),
        pytest.param(["u1", "u2", "u3", "u4", "u5", "u6"], "Spamchart for u1, u2, u3, u4 +2 (total):", id="truncated_over_four"),
    ],
)
def test_generate_response_headline_multi_users(users, expected_fragment):
    cmd = CommandArgs(users=users, user=users[0] if len(users) == 1 else None)
    assert core_utils.generate_response_headline(cmd, label="Spamchart") == expected_fragment


def test_command_logger_preprocess_data_filters_multiple_users():
    logger = CommandLogger.__new__(CommandLogger)
    logger.command_usage_df = pd.DataFrame(
        {
            "user_id": [101, 104, 105],
            "command_name": ["spamchart", "spamchart", "funchart"],
            "timestamp": ["2026-01-01T12:00:00Z", "2026-01-02T12:00:00Z", "2026-01-03T12:00:00Z"],
        }
    )
    cmd = CommandArgs(users=["Kamil", "wojea"])

    filtered = logger.preprocess_data(_users_df(), cmd)

    assert list(filtered["username"]) == ["Kamil", "wojea"]


@pytest.mark.parametrize(
    ("obj", "expected"),
    [
        pytest.param(CommandArgs(users=["Kamil", "wojea"]), ["Kamil", "wojea"], id="command_args_users"),
        pytest.param(CommandArgs(user="Kamil"), ["Kamil"], id="command_args_single_user"),
        pytest.param(CommandArgs(), [], id="command_args_empty"),
        pytest.param(type("Stub", (), {"user": "wojea"})(), ["wojea"], id="stub_single_user"),
        pytest.param(type("Stub", (), {"user": None, "users": object()})(), [], id="stub_non_list_users_ignored"),
    ],
)
def test_get_selected_users(obj, expected):
    assert core_utils.get_selected_users(obj) == expected

import pandas as pd
import pytest

import src.core.utils as core_utils
from src.config.enums import ArgType, PeriodFilterMode
from src.core.arg_parser import ArgParser
from src.models.data.command_args import CommandArgs


@pytest.fixture()
def users_df():
    return pd.DataFrame(
        [
            ("Alice", None, "alice", "alice", ["ali"]),
            ("Bob", None, "bob", "bob", []),
        ],
        columns=["first_name", "last_name", "username", "final_username", "nicknames"],
        index=[111, 222],
    )


def _chart_command_args(args: list[str], *, expected_args=None, extra_named=None, extra_aliases=None) -> CommandArgs:
    return CommandArgs(
        args=args,
        expected_args=expected_args if expected_args is not None else [ArgType.USERS, ArgType.PERIOD],
        optional=[True] * len(expected_args if expected_args is not None else [ArgType.USERS, ArgType.PERIOD]),
        available_named_args={
            "topici": ArgType.OPTIONAL_STRING,
            "topic": ArgType.OPTIONAL_STRING,
            "nocmd": ArgType.NONE,
            "view": ArgType.STRING,
            "top": ArgType.POSITIVE_INT,
            "all": ArgType.NONE,
            **(extra_named or {}),
        },
        available_named_args_aliases={
            "nc": "nocmd",
            "v": "view",
            "t": "top",
            **(extra_aliases or {}),
        },
    )


@pytest.mark.parametrize(
    ("args", "expected_topici", "expected_nocmd", "expected_period_mode", "expected_users"),
    [
        pytest.param(["--topici"], "", False, PeriodFilterMode.TOTAL, [], id="bare_topici"),
        pytest.param(["--topic", "gry,memy"], "gry,memy", False, PeriodFilterMode.TOTAL, [], id="topic_alias"),
        pytest.param(["--topici", "30d"], "", False, PeriodFilterMode.DAY, [], id="bare_topici_before_period"),
        pytest.param(["--topici", "@alice", "week"], "", False, PeriodFilterMode.WEEK, ["alice"], id="bare_topici_before_at_user"),
        pytest.param(["--topici", '"Gry', 'Retro"', "-nc"], "Gry Retro", True, PeriodFilterMode.TOTAL, [], id="quoted_multiword_and_nc"),
        pytest.param(["--nocmd", "--topici", "10"], "10", True, PeriodFilterMode.TOTAL, [], id="nocmd_and_numeric_topic_id"),
    ],
)
def test_parse_topici_and_nocmd_flags(users_df, args, expected_topici, expected_nocmd, expected_period_mode, expected_users):
    parsed = ArgParser.parse_args(users_df, _chart_command_args(args))
    assert parsed.error == ""
    assert parsed.named_args.get("topici", parsed.named_args.get("topic")) == expected_topici
    assert ("nocmd" in parsed.named_args) is expected_nocmd
    assert parsed.period_mode == expected_period_mode
    assert parsed.users == expected_users


def test_short_aliases_do_not_collide_with_topici_or_nocmd(users_df):
    chart_parsed = ArgParser.parse_args(users_df, _chart_command_args(["-t", "5", "--topici", "gry", "-nc"]))
    assert chart_parsed.error == ""
    assert chart_parsed.named_args["top"] == 5
    assert chart_parsed.named_args["topici"] == "gry"
    assert "nocmd" in chart_parsed.named_args

    summary_args = CommandArgs(
        args=["-n", "4", "-nc", "--topic", "memy"],
        expected_args=[ArgType.USER, ArgType.PERIOD],
        optional=[True, True],
        available_named_args={
            "topici": ArgType.OPTIONAL_STRING,
            "topic": ArgType.OPTIONAL_STRING,
            "nocmd": ArgType.NONE,
            "num": ArgType.POSITIVE_INT,
        },
        available_named_args_aliases={"nc": "nocmd", "n": "num"},
    )
    summary_parsed = ArgParser.parse_args(users_df, summary_args)
    assert summary_parsed.error == ""
    assert summary_parsed.named_args["num"] == 4
    assert summary_parsed.named_args["topic"] == "memy"
    assert "nocmd" in summary_parsed.named_args


@pytest.mark.parametrize(
    ("topics", "exclude_commands", "expected_fragments"),
    [
        pytest.param(["🎮 Gry"], False, ["[topic: 🎮 Gry]"], id="single_topic"),
        pytest.param(["🎮 Gry", "🔥 Memy"], True, ["[topics: 🎮 Gry, 🔥 Memy]", "[no cmds]"], id="multiple_topics_and_nocmd"),
        pytest.param([], True, ["[no cmds]"], id="only_nocmd"),
    ],
)
def test_generate_response_headline_includes_topics_and_nocmd(topics, exclude_commands, expected_fragments):
    cmd_args = CommandArgs(topics=topics, exclude_commands=exclude_commands)
    headline = core_utils.generate_response_headline(cmd_args, label="Spamchart")
    for fragment in expected_fragments:
        assert fragment in headline

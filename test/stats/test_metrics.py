import pandas as pd
import pytest

from src.stats.metrics import (
    calculate_fun_metric,
    calculate_fun_metric_periodized,
    calculate_monologue_index_metric_periodized,
    calculate_wholesome_metric,
    filter_active_users_by_messages,
)

TIMEZONE = "Europe/Warsaw"

CHAT_DATA = [
    (1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "hello world", "text"),
    (2, pd.Timestamp("2025-01-10 11:00", tz=TIMEZONE), 222, "user_b", "foo bar baz", "text"),
    (3, pd.Timestamp("2025-01-10 12:00", tz=TIMEZONE), 333, "user_c", "test message", "text"),
    (4, pd.Timestamp("2025-01-10 13:00", tz=TIMEZONE), 111, "user_a", "extra text", "text"),
    (5, pd.Timestamp("2025-01-11 09:00", tz=TIMEZONE), 111, "user_a", "morning message long text", "text"),
]
CHAT_COLS = ["message_id", "timestamp", "user_id", "final_username", "text", "message_type"]

REACTIONS_DATA = [
    (1, pd.Timestamp("2025-01-10 10:05", tz=TIMEZONE), "user_a", "user_b", "👍"),
    (1, pd.Timestamp("2025-01-10 10:06", tz=TIMEZONE), "user_a", "user_c", "😂"),
    (2, pd.Timestamp("2025-01-10 11:05", tz=TIMEZONE), "user_b", "user_a", "👍"),
    (4, pd.Timestamp("2025-01-10 13:05", tz=TIMEZONE), "user_a", "user_b", "❤️"),
    (5, pd.Timestamp("2025-01-11 09:05", tz=TIMEZONE), "user_a", "user_b", "👎"),
]
REACTIONS_COLS = ["message_id", "timestamp", "reacted_to_username", "reacting_username", "emoji"]


@pytest.fixture
def chat_df():
    return pd.DataFrame(CHAT_DATA, columns=CHAT_COLS)


@pytest.fixture
def reactions_df():
    return pd.DataFrame(REACTIONS_DATA, columns=REACTIONS_COLS)


@pytest.mark.parametrize(
    "expected_user_order",
    [
        ["user_a", "user_b"],
    ],
)
def test_calculate_fun_metric(chat_df, reactions_df, expected_user_order):
    result = calculate_fun_metric(chat_df, reactions_df)
    assert not result.empty
    assert "ratio" in result.columns
    assert "final_username" in result.columns
    assert list(result["final_username"].values) == expected_user_order
    # user_a: 4 reactions / 3 msgs = 1.33
    # user_b: 1 reaction / 1 msg = 1.00
    ratios = dict(zip(result["final_username"], result["ratio"], strict=False))
    assert ratios["user_a"] == 1.33
    assert ratios["user_b"] == 1.0


@pytest.mark.parametrize(
    "min_ratio",
    [0.0],
)
def test_calculate_wholesome_metric(reactions_df, min_ratio):
    result = calculate_wholesome_metric(reactions_df)
    assert not result.empty
    assert "ratio" in result.columns
    assert "reacting_username" in result.columns
    assert (result["ratio"] >= min_ratio).all()
    # user_b gave 3 reactions, received 1 -> ratio 3.0
    ratios = dict(zip(result["reacting_username"], result["ratio"], strict=False))
    assert ratios["user_b"] == 3.0


@pytest.mark.parametrize("frequency", ["D", "W"])
def test_calculate_monologue_index_metric_periodized(chat_df, frequency):
    result = calculate_monologue_index_metric_periodized(chat_df, frequency=frequency)
    assert not result.empty
    assert "monologue_index_periodized" in result.columns
    assert "monologue_index_acc" in result.columns
    assert "word_count_acc" in result.columns


@pytest.mark.parametrize("frequency", ["D"])
def test_calculate_fun_metric_periodized(chat_df, reactions_df, frequency):
    result = calculate_fun_metric_periodized(chat_df, reactions_df, frequency=frequency)
    assert not result.empty
    assert {"period", "final_username", "message_count", "reaction_count", "ratio"}.issubset(result.columns)
    # user_c sent 1 message on 2025-01-10 with 0 reactions -> preserved as ratio 0.0
    user_c = result[result["final_username"] == "user_c"]
    assert len(user_c) == 1
    assert user_c.iloc[0]["message_count"] == 1
    assert user_c.iloc[0]["reaction_count"] == 0
    assert user_c.iloc[0]["ratio"] == 0.0


@pytest.mark.parametrize(
    ("empty_chat", "empty_reactions"),
    [
        pytest.param(True, False, id="empty_chat"),
        pytest.param(False, True, id="empty_reactions"),
    ],
)
def test_calculate_fun_metric_periodized_empty_inputs(chat_df, reactions_df, empty_chat, empty_reactions):
    c_df = chat_df.iloc[0:0] if empty_chat else chat_df
    r_df = reactions_df.iloc[0:0] if empty_reactions else reactions_df
    result = calculate_fun_metric_periodized(c_df, r_df, frequency="D")
    assert list(result.columns) == ["period", "final_username", "message_count", "reaction_count", "ratio"]
    if empty_chat:
        assert result.empty
    else:
        assert not result.empty
        assert (result["reaction_count"] == 0).all()
        assert (result["ratio"] == 0.0).all()


@pytest.mark.parametrize(
    ("user_counts", "min_floor", "share", "expected_users", "expected_threshold"),
    [
        pytest.param({"alice": 25, "bob": 12, "driveby": 2}, 10, 0.005, {"alice", "bob"}, 10, id="fixed_floor_drops_driveby"),
        pytest.param({"alice": 2000, "bob": 1000, "occasional": 12}, 10, 0.005, {"alice", "bob"}, 15, id="adaptive_share_threshold"),
        pytest.param({"alice": 20, "bob": 15}, 10, 0.005, {"alice", "bob"}, 0, id="all_qualify_noop"),
        pytest.param({"alice": 4, "bob": 2}, 10, 0.005, {"alice", "bob"}, 0, id="none_qualify_fallback"),
    ],
)
def test_filter_active_users_by_messages(user_counts, min_floor, share, expected_users, expected_threshold):
    df = pd.DataFrame([{"final_username": user, "message_count": count, "ratio": 1.0} for user, count in user_counts.items()])
    filtered, threshold = filter_active_users_by_messages(df, min_floor=min_floor, share=share)
    assert set(filtered["final_username"].unique()) == expected_users
    assert threshold == expected_threshold


def test_metrics_group_by_topic_name(chat_df, reactions_df):
    topic_chat = chat_df.copy()
    topic_chat["topic_name"] = ["Gry", "Gry", "Memy", "Memy", "Gry"]
    topic_reactions = reactions_df.copy()
    topic_reactions["topic_name"] = ["Gry", "Gry", "Gry", "Memy", "Gry"]

    fun_df = calculate_fun_metric(topic_chat, topic_reactions, group_col="topic_name", reactions_group_col="topic_name")
    assert dict(zip(fun_df["topic_name"], fun_df["ratio"], strict=False)) == {"Gry": 1.33, "Memy": 0.5}

    fun_period = calculate_fun_metric_periodized(
        topic_chat, topic_reactions, frequency="D", group_col="topic_name", reactions_group_col="topic_name"
    )
    assert {"period", "topic_name", "message_count", "reaction_count", "ratio"}.issubset(fun_period.columns)
    assert set(fun_period["topic_name"].unique()) == {"Gry", "Memy"}

    mono_df = calculate_monologue_index_metric_periodized(topic_chat, frequency="D", group_col="topic_name")
    assert set(mono_df["topic_name"].unique()) == {"Gry", "Memy"}

    empty_mono = calculate_monologue_index_metric_periodized(topic_chat.iloc[0:0], frequency="D", group_col="topic_name")
    assert empty_mono.empty
    assert "topic_name" in empty_mono.columns

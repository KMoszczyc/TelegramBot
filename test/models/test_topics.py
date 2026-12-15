from types import SimpleNamespace

import pandas as pd
import pytest

from src.config.constants import TIMEZONE
from src.models.data.topics import (
    DEFAULT_GENERAL_LABEL,
    PRE_TOPICS_LABEL,
    attach_topic_names,
    attach_topic_names_to_reactions,
    extract_thread_id,
    filter_out_bot_commands,
    get_available_topic_names,
    get_general_topic_title,
    get_topics_cutoff_timestamp,
    resolve_topic_selection,
    strip_emojis_and_normalize,
)


class MessageActionTopicCreate:
    pass


def _topics_df(general_title: str = "General") -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"thread_id": 1, "title": general_title, "created_at": pd.Timestamp("2025-01-01 00:00", tz=TIMEZONE), "is_general": True},
            {"thread_id": 10, "title": "🎮 Gry", "created_at": pd.Timestamp("2025-01-05 00:00", tz=TIMEZONE), "is_general": False},
            {"thread_id": 20, "title": "🔥 Memy", "created_at": pd.Timestamp("2025-01-06 00:00", tz=TIMEZONE), "is_general": False},
            {"thread_id": 30, "title": "Gry Retro", "created_at": pd.Timestamp("2025-01-07 00:00", tz=TIMEZONE), "is_general": False},
        ]
    )


def _chat_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"message_id": 1, "timestamp": pd.Timestamp("2025-01-02 10:00", tz=TIMEZONE), "thread_id": pd.NA, "text": "old msg"},
            {"message_id": 2, "timestamp": pd.Timestamp("2025-01-05 12:00", tz=TIMEZONE), "thread_id": pd.NA, "text": "general msg"},
            {"message_id": 3, "timestamp": pd.Timestamp("2025-01-05 13:00", tz=TIMEZONE), "thread_id": 10, "text": "/spamchart"},
            {"message_id": 4, "timestamp": pd.Timestamp("2025-01-06 14:00", tz=TIMEZONE), "thread_id": 20, "text": "  /fun"},
            {"message_id": 5, "timestamp": pd.Timestamp("2025-01-06 15:00", tz=TIMEZONE), "thread_id": 99, "text": "deleted topic"},
        ]
    )


@pytest.mark.parametrize(
    ("msg", "expected"),
    [
        pytest.param(None, None, id="none_msg"),
        pytest.param(SimpleNamespace(id=1, reply_to=None, action=None), None, id="plain_msg"),
        pytest.param(
            SimpleNamespace(id=2, reply_to=SimpleNamespace(forum_topic=False, reply_to_top_id=10, reply_to_msg_id=5), action=None),
            None,
            id="non_forum_reply",
        ),
        pytest.param(
            SimpleNamespace(id=3, reply_to=SimpleNamespace(forum_topic=True, reply_to_top_id=10, reply_to_msg_id=99), action=None),
            10,
            id="forum_reply_top_id",
        ),
        pytest.param(
            SimpleNamespace(id=4, reply_to=SimpleNamespace(forum_topic=True, reply_to_top_id=None, reply_to_msg_id=20), action=None),
            20,
            id="forum_reply_msg_id_fallback",
        ),
        pytest.param(
            SimpleNamespace(id=42, reply_to=None, action=MessageActionTopicCreate()),
            42,
            id="topic_create_action",
        ),
    ],
)
def test_extract_thread_id(msg, expected):
    assert extract_thread_id(msg) == expected


@pytest.mark.parametrize(
    ("topics", "expected"),
    [
        pytest.param(None, DEFAULT_GENERAL_LABEL, id="none"),
        pytest.param(pd.DataFrame(columns=["thread_id", "title", "is_general"]), DEFAULT_GENERAL_LABEL, id="empty"),
        pytest.param(_topics_df("Ogólny"), "Ogólny", id="renamed_general"),
        pytest.param(
            pd.DataFrame([{"thread_id": 1, "title": "   ", "is_general": True}]),
            DEFAULT_GENERAL_LABEL,
            id="blank_title_fallback",
        ),
    ],
)
def test_get_general_topic_title(topics, expected):
    assert get_general_topic_title(topics) == expected


def test_get_topics_cutoff_timestamp_picks_earliest_non_general():
    topics = _topics_df()
    chat = _chat_df()
    cutoff = get_topics_cutoff_timestamp(chat, topics)
    assert cutoff == pd.Timestamp("2025-01-05 00:00", tz=TIMEZONE)

    # Chat message earlier than topic.created_at wins
    early_chat = chat.copy()
    early_chat.loc[early_chat["message_id"] == 3, "timestamp"] = pd.Timestamp("2025-01-04 08:00", tz=TIMEZONE)
    assert get_topics_cutoff_timestamp(early_chat, topics) == pd.Timestamp("2025-01-04 08:00", tz=TIMEZONE)

    # Only general topic & no threaded messages -> None
    general_only = topics[topics["is_general"]]
    assert get_topics_cutoff_timestamp(None, general_only) is None


def test_attach_topic_names_splits_pre_topics_and_preserves_input():
    topics = _topics_df("Ogólny")
    chat = _chat_df()
    enriched = attach_topic_names(chat, topics)

    assert "topic_name" not in chat.columns
    by_id = dict(zip(enriched["message_id"], enriched["topic_name"], strict=False))
    assert by_id == {
        1: PRE_TOPICS_LABEL,
        2: "Ogólny",
        3: "🎮 Gry",
        4: "🔥 Memy",
        5: "Topic #99",
    }


def test_attach_topic_names_empty_and_missing_column():
    empty = _chat_df().iloc[0:0]
    res_empty = attach_topic_names(empty, _topics_df())
    assert res_empty.empty
    assert "topic_name" in res_empty.columns

    no_tid_col = _chat_df().drop(columns=["thread_id"])
    res_no_col = attach_topic_names(no_tid_col, _topics_df())
    assert list(res_no_col["topic_name"]) == ["Pre-topics", "General", "General", "General", "General"]


def test_attach_topic_names_to_reactions():
    chat_with_topics = attach_topic_names(_chat_df(), _topics_df())
    reactions = pd.DataFrame(
        [
            {"message_id": 1, "emoji": "👍"},
            {"message_id": 3, "emoji": "😂"},
            {"message_id": 999, "emoji": "❤️"},
        ]
    )
    mapped = attach_topic_names_to_reactions(reactions, chat_with_topics)
    assert list(mapped["message_id"]) == [1, 3]
    assert list(mapped["topic_name"]) == [PRE_TOPICS_LABEL, "🎮 Gry"]


def test_filter_out_bot_commands():
    chat = _chat_df()
    chat = pd.concat(
        [chat, pd.DataFrame([{"message_id": 6, "timestamp": chat.iloc[0]["timestamp"], "thread_id": 10, "text": None}])], ignore_index=True
    )
    filtered = filter_out_bot_commands(chat)
    assert list(filtered["message_id"]) == [1, 2, 5, 6]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param("🎮 Gry", "gry", id="game_emoji"),
        pytest.param("❤️ Zażółć gęślą jaźń", "zażółć gęślą jaźń", id="polish_diacritics_and_heart"),
        pytest.param("🇵🇱  Off-Topic  ", "off-topic", id="flag_and_spaces"),
    ],
)
def test_strip_emojis_and_normalize(raw, expected):
    assert strip_emojis_and_normalize(raw) == expected


def test_get_available_topic_names():
    names, id_to_name = get_available_topic_names(_chat_df(), _topics_df("Ogólny"))
    assert names == ["Ogólny", "🎮 Gry", "🔥 Memy", "Gry Retro", "Topic #99", PRE_TOPICS_LABEL]
    assert id_to_name[1] == "Ogólny"
    assert id_to_name[99] == "Topic #99"


@pytest.mark.parametrize(
    ("raw_value", "current_tid", "bare_means_group", "force_group", "expected_topics", "expected_group", "expect_error"),
    [
        pytest.param("", 10, True, False, [], True, False, id="bare_group_capable"),
        pytest.param("", 10, False, True, [], True, False, id="bare_force_group"),
        pytest.param("", None, False, False, ["Ogólny"], False, False, id="bare_filter_none_thread_maps_general"),
        pytest.param("", 1, False, False, ["Ogólny"], False, False, id="bare_filter_id_1_maps_general"),
        pytest.param("", 10, False, False, ["🎮 Gry"], False, False, id="bare_filter_specific_thread"),
        pytest.param("", 777, False, False, ["Topic #777"], False, False, id="bare_filter_unknown_thread"),
        pytest.param("gry", None, True, False, ["🎮 Gry"], False, False, id="one_topic_groups_by_user"),
        pytest.param("gry", None, False, True, ["🎮 Gry"], True, False, id="one_topic_forced_group"),
        pytest.param("gry,memy", None, True, False, ["🎮 Gry", "🔥 Memy"], True, False, id="two_topics_group_by_topic"),
        pytest.param("10, 20", None, True, False, ["🎮 Gry", "🔥 Memy"], True, False, id="numeric_ids"),
        pytest.param("general,pretopics", None, True, False, ["Ogólny", PRE_TOPICS_LABEL], True, False, id="general_and_pretopics_aliases"),
        pytest.param("mem", None, True, False, ["🔥 Memy"], False, False, id="unique_substring_match"),
        pytest.param("retro", None, True, False, ["Gry Retro"], False, False, id="substring_retro"),
        pytest.param("gr", None, True, False, [], False, True, id="ambiguous_substring"),
        pytest.param("gry,,memy", None, True, False, [], False, True, id="empty_comma_entry"),
        pytest.param("nonexistent", None, True, False, [], False, True, id="unknown_topic"),
    ],
)
def test_resolve_topic_selection(raw_value, current_tid, bare_means_group, force_group, expected_topics, expected_group, expect_error):
    res = resolve_topic_selection(
        raw_value,
        _topics_df("Ogólny"),
        _chat_df(),
        current_tid,
        bare_means_group=bare_means_group,
        force_group_by_topic=force_group,
    )
    if expect_error:
        assert res.error != ""
    else:
        assert res.error == ""
        assert res.selected_topics == expected_topics
        assert res.group_by_topic is expected_group

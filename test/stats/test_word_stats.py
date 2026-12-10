"""Tests for WordStats read-only loading, mtime-based reloading, and command queries."""

import os
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.config.constants import TIMEZONE
from src.models.data.command_args import CommandArgs
from src.stats.word_stats import WordStats


def _make_ngram_df(rows: list[tuple]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["timestamp", "final_username", "message_id", "ngram_id", "ngrams", "text"])


@pytest.fixture()
def word_stats_dir(tmp_path, monkeypatch):
    stats_dir = tmp_path / "word_stats"
    stats_dir.mkdir()
    lock_path = stats_dir / "update.lock"
    monkeypatch.setattr("src.stats.word_stats.CHAT_WORD_STATS_DIR_PATH", stats_dir)
    monkeypatch.setattr("src.stats.word_stats.WORD_STATS_UPDATE_LOCK_PATH", lock_path)

    ts1 = pd.Timestamp("2025-01-10 12:00", tz=TIMEZONE)
    ts2 = pd.Timestamp("2025-01-11 12:00", tz=TIMEZONE)
    _make_ngram_df(
        [
            (ts1, "alice", 1, 1, "żółć", "żółć test"),
            (ts1, "alice", 1, 2, "test", "żółć test"),
            (ts2, "bob", 2, 1, "hello", "hello world"),
        ]
    ).to_parquet(stats_dir / "ngram_1.parquet")
    _make_ngram_df(
        [
            (ts2, "bob", 2, 1, "hello world", "hello world"),
        ]
    ).to_parquet(stats_dir / "ngram_2.parquet")
    return stats_dir


@pytest.mark.parametrize(
    "read_only, expected_cols, expected_user_dtype",
    [
        pytest.param(True, ["timestamp", "final_username", "ngrams"], "category", id="read_only"),
        pytest.param(False, ["timestamp", "final_username", "message_id", "ngram_id", "ngrams", "text"], "object", id="full_etl"),
    ],
)
def test_load_ngrams_columns_and_dtypes(word_stats_dir, read_only, expected_cols, expected_user_dtype):
    ws = WordStats(MagicMock(), MagicMock(), read_only=read_only)

    assert sorted(ws.ngram_dfs.keys()) == [1, 2]
    df1 = ws.ngram_dfs[1]
    assert list(df1.columns) == expected_cols
    if expected_user_dtype == "category":
        assert isinstance(df1["final_username"].dtype, pd.CategoricalDtype)
    else:
        assert not isinstance(df1["final_username"].dtype, pd.CategoricalDtype)


@pytest.mark.parametrize(
    "scenario, expected_result, expected_n1_len, expected_read_calls",
    [
        pytest.param("unchanged", False, 3, 0, id="unchanged_skips_reads"),
        pytest.param("modified_n1", True, 4, 1, id="modified_reloads_only_changed_file"),
        pytest.param("new_n3", True, 3, 1, id="new_file_loads_only_new_file"),
        pytest.param("locked", False, 3, 0, id="locked_skips_reload"),
        pytest.param("missing_dir", False, 3, 0, id="missing_dir_returns_false"),
    ],
)
def test_reload_if_changed(word_stats_dir, monkeypatch, scenario, expected_result, expected_n1_len, expected_read_calls):
    ws = WordStats(MagicMock(), MagicMock(), read_only=True)
    ts3 = pd.Timestamp("2025-01-12 12:00", tz=TIMEZONE)

    if scenario == "modified_n1":
        path1 = word_stats_dir / "ngram_1.parquet"
        old_mtime = os.path.getmtime(path1)
        _make_ngram_df(
            [
                (ts3, "alice", 1, 1, "żółć", "żółć"),
                (ts3, "alice", 1, 2, "test", "test"),
                (ts3, "bob", 2, 1, "hello", "hello"),
                (ts3, "carol", 3, 1, "new", "new"),
            ]
        ).to_parquet(path1)
        os.utime(path1, (old_mtime + 10, old_mtime + 10))
    elif scenario == "new_n3":
        path3 = word_stats_dir / "ngram_3.parquet"
        _make_ngram_df([(ts3, "bob", 3, 1, "a b c", "a b c")]).to_parquet(path3)
    elif scenario == "locked":
        path1 = word_stats_dir / "ngram_1.parquet"
        old_mtime = os.path.getmtime(path1)
        os.utime(path1, (old_mtime + 10, old_mtime + 10))
        (word_stats_dir / "update.lock").write_text("locked")
    elif scenario == "missing_dir":
        monkeypatch.setattr("src.stats.word_stats.CHAT_WORD_STATS_DIR_PATH", word_stats_dir / "does_not_exist")

    read_calls = []
    orig_read_parquet = pd.read_parquet

    def spy_read_parquet(path, *args, **kwargs):
        read_calls.append(str(path))
        return orig_read_parquet(path, *args, **kwargs)

    monkeypatch.setattr("src.stats.word_stats.pd.read_parquet", spy_read_parquet)

    result = ws.reload_if_changed()

    assert result is expected_result
    assert len(read_calls) == expected_read_calls
    assert len(ws.ngram_dfs[1]) == expected_n1_len
    if scenario == "new_n3":
        assert 3 in ws.ngram_dfs


@pytest.mark.parametrize(
    "named_args, user_filter, text_filter, expected_substrs, forbidden_substrs",
    [
        pytest.param({}, None, None, ["żółć", "hello world"], [], id="all_ngrams"),
        pytest.param({"user": None}, "alice", None, ["alice\\:", "żółć", "test"], ["bob"], id="categorical_observed_no_zero_rows"),
        pytest.param({"user": None, "adjusted": None}, "alice", None, ["alice\\:", "‰"], ["bob"], id="adjusted_with_categorical"),
        pytest.param({"exact_match": None}, None, "hello world", ["bob\\:", "hello world"], ["alice"], id="exact_match"),
        pytest.param({}, None, "hello", ["hello", "hello world"], [], id="partial_match"),
    ],
)
def test_wordstats_cmd_handler_with_read_only_categories(
    word_stats_dir, named_args, user_filter, text_filter, expected_substrs, forbidden_substrs
):
    ws = WordStats(MagicMock(), MagicMock(), read_only=True)
    cmd_args = CommandArgs(user=user_filter, named_args=named_args)
    filtered = ws.filter_ngrams(cmd_args)

    output = ws.wordstats_cmd_handler(filtered, cmd_args, text_filter)

    for s in expected_substrs:
        assert s in output
    for s in forbidden_substrs:
        assert s not in output


def test_decode_diacritic_accents_does_not_mutate_cached_ngrams(word_stats_dir):
    ws = WordStats(MagicMock(), MagicMock(), read_only=True)
    filtered = ws.filter_ngrams(CommandArgs())

    decoded = ws.decode_diacritic_accents(filtered)

    assert "zolc" in decoded[1]["ngrams"].values
    assert "żółć" in ws.ngram_dfs[1]["ngrams"].values
    assert "zolc" not in ws.ngram_dfs[1]["ngrams"].values

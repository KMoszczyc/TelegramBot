import pandas as pd
import pytest

from src.config.enums import DBSaveMode, OCRStatus, Table
from src.models.db.db import DB


@pytest.fixture()
def db(monkeypatch, tmp_path):
    monkeypatch.setattr("src.models.db.db.DB_PATH", tmp_path / "test_bot.db")
    return DB()


class TestRecordAndPopUpdatedMessageIds:
    def test_round_trip(self, db):
        db.record_updated_message_ids([10, 20, 30])
        result = db.pop_updated_message_ids()
        assert sorted(result) == [10, 20, 30]

    def test_clears_after_pop(self, db):
        db.record_updated_message_ids([1, 2])
        db.pop_updated_message_ids()
        assert db.pop_updated_message_ids() == []

    def test_ignores_duplicate_ids(self, db):
        db.record_updated_message_ids([5, 5, 5])
        result = db.pop_updated_message_ids()
        assert result == [5]

    def test_empty_input(self, db):
        assert db.pop_updated_message_ids() == []

    def test_get_updated_message_ids_does_not_delete(self, db):
        db.record_updated_message_ids([10, 20])
        assert sorted(db.get_updated_message_ids()) == [10, 20]
        assert sorted(db.get_updated_message_ids()) == [10, 20]

    def test_clear_updated_message_ids_chunked_preserves_other_ids(self, db):
        db.record_updated_message_ids([1, 2, 3, 4, 5])
        db.clear_updated_message_ids([2, 2, 4, 5], chunk_size=2)
        assert sorted(db.get_updated_message_ids()) == [1, 3]


class TestLoadRowsByMessageIds:
    def _insert_chat_rows(self, db, rows):
        db.conn.executemany(
            "INSERT INTO cleaned_chat_history (message_id, timestamp, user_id, final_username, text, image_text, reaction_emojis, reaction_user_ids, message_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        db.conn.commit()

    def test_returns_matching_rows(self, db):
        self._insert_chat_rows(
            db,
            [
                (1, "2025-01-01T10:00:00+00:00", 111, "user_a", "hello", None, "[]", "[]", "text"),
                (2, "2025-01-01T11:00:00+00:00", 222, "user_b", "world", None, "[]", "[]", "text"),
                (3, "2025-01-01T12:00:00+00:00", 333, "user_c", "foo", None, "[]", "[]", "text"),
            ],
        )
        df = db.load_rows_by_message_ids(Table.CLEANED_CHAT_HISTORY, [1, 3])
        assert sorted(df["message_id"].tolist()) == [1, 3]

    def test_empty_message_ids_returns_empty_df(self, db):
        df = db.load_rows_by_message_ids(Table.CLEANED_CHAT_HISTORY, [])
        assert df.empty

    def test_nonexistent_ids_returns_empty_df(self, db):
        df = db.load_rows_by_message_ids(Table.CLEANED_CHAT_HISTORY, [9999])
        assert df.empty

    @pytest.mark.parametrize(
        ("row_count", "query_ids", "chunk_size", "expected_ids"),
        [
            pytest.param(5, [1, 3, 3, 5, 999], 2, [1, 3, 5], id="small_chunks_with_dups_and_missing"),
            pytest.param(1200, list(range(1, 1201)), 900, list(range(1, 1201)), id="over_sqlite_variable_limit"),
        ],
    )
    def test_load_rows_by_message_ids_chunked(self, db, row_count, query_ids, chunk_size, expected_ids):
        rows = [(i, "2025-01-01T10:00:00+00:00", 111, "user_a", f"msg {i}", None, "[]", "[]", "text") for i in range(1, row_count + 1)]
        self._insert_chat_rows(db, rows)
        df = db.load_rows_by_message_ids(Table.CLEANED_CHAT_HISTORY, query_ids, chunk_size=chunk_size)
        assert sorted(df["message_id"].tolist()) == expected_ids


class TestUpsertDataframe:
    @pytest.mark.parametrize(
        ("table", "extra_col", "extra_val"),
        [
            pytest.param(Table.CHAT_HISTORY, ["first_name", "last_name", "username"], ["Alice", None, "alice"], id="chat_history"),
            pytest.param(Table.CLEANED_CHAT_HISTORY, ["final_username"], ["user_a"], id="cleaned_chat_history"),
        ],
    )
    def test_upsert_updates_reactions_and_preserves_image_text(self, db, table, extra_col, extra_val):
        cols = [
            "message_id",
            "timestamp",
            "user_id",
            *extra_col,
            "text",
            "image_text",
            "reaction_emojis",
            "reaction_user_ids",
            "message_type",
        ]
        ts = pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw")

        initial = pd.DataFrame([[1, ts, 111, *extra_val, "orig", "OCR text", [], [], "image"]], columns=cols)
        db.save_dataframe(initial, table, mode=DBSaveMode.UPSERT)

        updated = pd.DataFrame([[1, ts, 111, *extra_val, "edited", "", ["👍", "🔥", "⭐"], [222, 333, 444], "image"]], columns=cols)
        db.save_dataframe(updated, table, mode=DBSaveMode.UPSERT)

        loaded = db.load_table(table)
        assert len(loaded) == 1
        row = loaded.iloc[0]
        assert row["text"] == "edited"
        assert row["image_text"] == "OCR text"
        assert row["reaction_emojis"] == ["👍", "🔥", "⭐"]
        assert row["reaction_user_ids"] == [222, 333, 444]

    @pytest.mark.parametrize("new_image_text", ["new OCR", "another OCR"])
    def test_upsert_overwrites_empty_image_text(self, db, new_image_text):
        cols = [
            "message_id",
            "timestamp",
            "user_id",
            "first_name",
            "last_name",
            "username",
            "text",
            "image_text",
            "reaction_emojis",
            "reaction_user_ids",
            "message_type",
        ]
        ts = pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw")

        initial = pd.DataFrame([[1, ts, 111, "Alice", None, "alice", "", "", [], [], "image"]], columns=cols)
        db.save_dataframe(initial, Table.CHAT_HISTORY, mode=DBSaveMode.UPSERT)

        updated = pd.DataFrame([[1, ts, 111, "Alice", None, "alice", "", new_image_text, ["👍"], [222], "image"]], columns=cols)
        db.save_dataframe(updated, Table.CHAT_HISTORY, mode=DBSaveMode.UPSERT)

        loaded = db.load_table(Table.CHAT_HISTORY)
        assert loaded.iloc[0]["image_text"] == new_image_text
        assert loaded.iloc[0]["reaction_emojis"] == ["👍"]

    def test_upsert_unsupported_table_raises(self, db):
        df = pd.DataFrame([{"user_id": 1, "first_name": "A", "last_name": None, "username": "a", "final_username": "a", "nicknames": []}])
        with pytest.raises(ValueError, match="UPSERT is not supported"):
            db.upsert_dataframe(df, Table.USERS)


class TestReplaceReactionsForMessages:
    @pytest.mark.parametrize(
        ("new_rows", "refreshed_ids", "expected_emojis_by_mid"),
        [
            pytest.param(
                [
                    (1, pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw"), "user_a", "user_b", "hi", "🔥"),
                    (1, pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw"), "user_a", "user_c", "hi", "😂"),
                ],
                [1],
                {1: {"🔥", "😂"}, 2: {"👍"}},
                id="update_and_add_reaction",
            ),
            pytest.param(
                [],
                [1],
                {2: {"👍"}},
                id="remove_all_reactions_for_message",
            ),
        ],
    )
    def test_replace_reactions_syncs_changes(self, db, new_rows, refreshed_ids, expected_emojis_by_mid):
        cols = ["message_id", "timestamp", "reacted_to_username", "reacting_username", "text", "emoji"]
        ts = pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw")
        initial = pd.DataFrame(
            [
                (1, ts, "user_a", "user_b", "hi", "👍"),
                (2, ts, "user_b", "user_a", "yo", "👍"),
            ],
            columns=cols,
        )
        db.save_dataframe(initial, Table.REACTIONS, mode=DBSaveMode.APPEND)

        replacement = pd.DataFrame(new_rows, columns=cols)
        db.replace_reactions_for_messages(replacement, refreshed_ids)

        loaded = db.load_table(Table.REACTIONS)
        actual = {mid: set(grp["emoji"].tolist()) for mid, grp in loaded.groupby("message_id")}
        assert actual == expected_emojis_by_mid

    def test_replace_reactions_empty_ids_is_noop(self, db):
        db.replace_reactions_for_messages(pd.DataFrame(), [])
        assert db.load_table(Table.REACTIONS).empty


class TestOCRDBHelpers:
    def _seed_images(self, db):
        ts = pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw")
        chat_cols = [
            "message_id",
            "timestamp",
            "user_id",
            "first_name",
            "last_name",
            "username",
            "text",
            "image_text",
            "ocr_status",
            "reaction_emojis",
            "reaction_user_ids",
            "message_type",
        ]
        cleaned_cols = [
            "message_id",
            "timestamp",
            "user_id",
            "final_username",
            "text",
            "image_text",
            "ocr_status",
            "reaction_emojis",
            "reaction_user_ids",
            "message_type",
        ]
        chat_df = pd.DataFrame(
            [
                [1, ts, 111, "A", None, "a", "", "", OCRStatus.PENDING.value, [], [], "image"],
                [2, ts, 111, "A", None, "a", "", "done text", OCRStatus.DONE.value, [], [], "image"],
                [3, ts, 111, "A", None, "a", "", "", OCRStatus.MISSING.value, [], [], "image"],
                [4, ts, 111, "A", None, "a", "", "", OCRStatus.ERROR.value, [], [], "image"],
                [5, ts, 111, "A", None, "a", "hello", "", None, [], [], "text"],
            ],
            columns=chat_cols,
        )
        cleaned_df = pd.DataFrame(
            [
                [1, ts, 111, "user_a", "", "", OCRStatus.PENDING.value, [], [], "image"],
                [2, ts, 111, "user_a", "", "done text", OCRStatus.DONE.value, [], [], "image"],
            ],
            columns=cleaned_cols,
        )
        db.save_dataframe(chat_df, Table.CHAT_HISTORY, mode=DBSaveMode.UPSERT)
        db.save_dataframe(cleaned_df, Table.CLEANED_CHAT_HISTORY, mode=DBSaveMode.UPSERT)

    def test_upsert_preserves_done_ocr_status(self, db):
        self._seed_images(db)
        ts = pd.Timestamp("2025-01-10 10:00", tz="Europe/Warsaw")
        cols = [
            "message_id",
            "timestamp",
            "user_id",
            "first_name",
            "last_name",
            "username",
            "text",
            "image_text",
            "ocr_status",
            "reaction_emojis",
            "reaction_user_ids",
            "message_type",
        ]
        re_pull = pd.DataFrame([[2, ts, 111, "A", None, "a", "new caption", "", OCRStatus.PENDING.value, [], [], "image"]], columns=cols)
        db.save_dataframe(re_pull, Table.CHAT_HISTORY, mode=DBSaveMode.UPSERT)

        row = db.load_rows_by_message_ids(Table.CHAT_HISTORY, [2]).iloc[0]
        assert row["image_text"] == "done text"
        assert row["ocr_status"] == OCRStatus.DONE.value

    def test_get_ocr_statuses_for_ids(self, db):
        self._seed_images(db)
        assert db.get_ocr_statuses_for_ids([]) == {}
        statuses = db.get_ocr_statuses_for_ids([1, 2, 999])
        assert statuses == {1: OCRStatus.PENDING.value, 2: OCRStatus.DONE.value}

    @pytest.mark.parametrize(
        ("retry_statuses", "limit", "expected"),
        [
            pytest.param((), None, [1], id="pending_only"),
            pytest.param((OCRStatus.ERROR.value,), None, [4, 1], id="include_errors"),
            pytest.param((OCRStatus.MISSING.value, OCRStatus.ERROR.value), 2, [4, 3], id="limit_applied"),
        ],
    )
    def test_get_image_ids_for_ocr(self, db, retry_statuses, limit, expected):
        self._seed_images(db)
        assert db.get_image_ids_for_ocr(retry_statuses=retry_statuses, limit=limit) == expected

    def test_update_ocr_results_updates_both_tables_and_tracks_ids(self, db):
        self._seed_images(db)
        db.update_ocr_results([("found meme", OCRStatus.DONE.value, 1)])

        chat_row = db.load_rows_by_message_ids(Table.CHAT_HISTORY, [1]).iloc[0]
        cleaned_row = db.load_rows_by_message_ids(Table.CLEANED_CHAT_HISTORY, [1]).iloc[0]
        assert chat_row["image_text"] == "found meme"
        assert chat_row["ocr_status"] == OCRStatus.DONE.value
        assert cleaned_row["image_text"] == "found meme"
        assert cleaned_row["ocr_status"] == OCRStatus.DONE.value
        assert db.pop_updated_message_ids() == [1]


class TestUpdateThreadIds:
    @pytest.mark.parametrize(
        ("initial_tid", "new_tid", "in_cleaned", "expected_updated_count", "expected_queued"),
        [
            pytest.param(None, None, True, 0, [], id="null_to_null_noop"),
            pytest.param(None, 10, True, 1, [1], id="null_to_topic"),
            pytest.param(10, 10, True, 0, [], id="same_topic_noop"),
            pytest.param(10, 20, True, 1, [1], id="topic_changed"),
            pytest.param(10, None, True, 1, [1], id="topic_cleared"),
            pytest.param(None, 10, False, 0, [], id="missing_from_cleaned_not_queued"),
        ],
    )
    def test_update_thread_ids_diff_and_queue(self, db, initial_tid, new_tid, in_cleaned, expected_updated_count, expected_queued):
        db.conn.execute(
            "INSERT INTO chat_history (message_id, timestamp, user_id, first_name, last_name, username, text, image_text, reaction_emojis, reaction_user_ids, message_type, thread_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2025-01-01T10:00:00+00:00", 111, "A", None, "a", "hi", None, "[]", "[]", "text", initial_tid),
        )
        if in_cleaned:
            db.conn.execute(
                "INSERT INTO cleaned_chat_history (message_id, timestamp, user_id, final_username, text, image_text, reaction_emojis, reaction_user_ids, message_type, thread_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (1, "2025-01-01T10:00:00+00:00", 111, "user_a", "hi", None, "[]", "[]", "text", initial_tid),
            )
        db.conn.commit()

        changed = db.update_thread_ids([(new_tid, 1)])

        assert changed == expected_updated_count
        assert db.pop_updated_message_ids() == expected_queued
        chat_tid = db.conn.execute("SELECT thread_id FROM chat_history WHERE message_id = 1").fetchone()[0]
        assert chat_tid == new_tid
        if in_cleaned:
            cleaned_tid = db.conn.execute("SELECT thread_id FROM cleaned_chat_history WHERE message_id = 1").fetchone()[0]
            assert cleaned_tid == new_tid

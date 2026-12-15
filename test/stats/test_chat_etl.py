from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.config.enums import DBSaveMode, MessageType, OCRStatus, Table
from src.models.db.db import DB
from src.stats.chat_etl import ChatETL


def _make_reaction(emoticon=None, user_id=None, has_reaction=True):
    reaction_obj = SimpleNamespace(emoticon=emoticon) if emoticon is not None else SimpleNamespace(document_id=999)
    if not has_reaction:
        reaction_obj = None
    peer_obj = SimpleNamespace(user_id=user_id) if user_id is not None else SimpleNamespace(channel_id=777)
    return SimpleNamespace(reaction=reaction_obj, peer_id=peer_obj)


def _make_message(msg_id, sender_id=111, username="alice", text="", reactions=None):
    return SimpleNamespace(
        id=msg_id,
        date=datetime(2025, 1, 10, 10, 0, tzinfo=UTC),
        sender_id=sender_id,
        sender=SimpleNamespace(first_name="Alice", last_name=None, username=username),
        text=text,
        reactions=reactions,
    )


@pytest.fixture()
def etl_env(monkeypatch, tmp_path):
    monkeypatch.setattr("src.models.db.db.DB_PATH", tmp_path / "test_etl.db")
    db = DB()
    users_df = pd.DataFrame(
        [
            {"first_name": "Alice", "last_name": None, "username": "alice", "final_username": "user_a", "nicknames": []},
            {"first_name": "Bob", "last_name": None, "username": "bob", "final_username": "user_b", "nicknames": []},
            {"first_name": "Charlie", "last_name": None, "username": "charlie", "final_username": "user_c", "nicknames": []},
        ],
        index=pd.Index([111, 222, 333], name="user_id"),
    )
    db.save_dataframe(users_df, Table.USERS, mode=DBSaveMode.REPLACE)
    monkeypatch.setattr("src.stats.chat_etl.stats_utils.read_users", lambda: db.load_table(Table.USERS))

    api_handler = MagicMock()
    etl = ChatETL.__new__(ChatETL)
    etl.db = db
    etl.client_api_handler = api_handler
    return etl, db, api_handler


class TestParseReactions:
    @pytest.mark.parametrize(
        ("reactions", "expected_emojis", "expected_user_ids", "expected_malformed"),
        [
            pytest.param([_make_reaction("👍", 222)], ["👍"], [222], 0, id="standard_emoji"),
            pytest.param([_make_reaction(None, 222)], ["⭐"], [222], 0, id="custom_or_paid_emoji"),
            pytest.param([_make_reaction("🔥", None)], ["🔥"], [None], 0, id="non_user_peer"),
            pytest.param(
                [_make_reaction("👍", 222), _make_reaction(None, 333), _make_reaction(has_reaction=False)],
                ["👍", "⭐"],
                [222, 333],
                1,
                id="mixed_with_malformed",
            ),
        ],
    )
    def test_parse_reactions_handles_variants(self, etl_env, reactions, expected_emojis, expected_user_ids, expected_malformed):
        etl, _, _ = etl_env
        emojis, user_ids, malformed, success = etl.parse_reactions(SimpleNamespace(id=1), reactions, 0, True)
        assert emojis == expected_emojis
        assert user_ids == expected_user_ids
        assert malformed == expected_malformed
        assert success is True


class TestChatETLReactionUpdates:
    def test_delayed_reactions_update_existing_image(self, etl_env):
        etl, db, api_handler = etl_env

        msg_initial = _make_message(101, reactions=None)
        api_handler.get_chat_history.return_value = ([msg_initial], [MessageType.IMAGE])
        api_handler.get_reactions.return_value = {}

        latest_1 = etl.download_chat_history(1)
        cleaned_1 = etl.clean_chat_history(latest_1)
        etl.generate_reactions_df(cleaned_1)

        assert db.load_table(Table.CLEANED_CHAT_HISTORY).iloc[0]["reaction_emojis"] == []

        reactions_3 = SimpleNamespace(
            results=[SimpleNamespace(count=2), SimpleNamespace(count=1)],
            recent_reactions=[
                _make_reaction("👍", 222),
                _make_reaction("😂", 333),
                _make_reaction(None, 111),
            ],
        )
        msg_later = _make_message(101, reactions=reactions_3)
        api_handler.get_chat_history.return_value = ([msg_later], [MessageType.IMAGE])

        latest_2 = etl.download_chat_history(7)
        cleaned_2 = etl.clean_chat_history(latest_2)
        etl.generate_reactions_df(cleaned_2)

        cleaned_row = db.load_table(Table.CLEANED_CHAT_HISTORY).iloc[0]
        assert cleaned_row["reaction_emojis"] == ["👍", "😂", "⭐"]
        assert cleaned_row["reaction_user_ids"] == [222, 333, 111]

        reactions_tbl = db.load_table(Table.REACTIONS)
        assert len(reactions_tbl) == 3
        assert set(reactions_tbl["emoji"].tolist()) == {"👍", "😂", "⭐"}

    def test_over_three_reactions_fetched_when_recent_reactions_is_none(self, etl_env):
        etl, db, api_handler = etl_env

        reactions_4 = SimpleNamespace(results=[SimpleNamespace(count=4)], recent_reactions=None)
        msg = _make_message(202, reactions=reactions_4)
        api_handler.get_chat_history.return_value = ([msg], [MessageType.IMAGE])
        api_handler.get_reactions.return_value = {
            202: SimpleNamespace(
                reactions=[
                    _make_reaction("👍", 111),
                    _make_reaction("🔥", 222),
                    _make_reaction("😂", 333),
                    _make_reaction(None, 222),
                ]
            )
        }

        latest = etl.download_chat_history(1)
        assert latest.iloc[0]["reaction_emojis"] == ["👍", "🔥", "😂", "⭐"]


class TestChatETLOCR:
    def test_incremental_download_skips_already_done_images(self, etl_env, monkeypatch, tmp_path):
        etl, db, api_handler = etl_env
        img_1 = tmp_path / "101.jpg"
        img_2 = tmp_path / "102.jpg"
        img_1.write_bytes(b"img1")
        img_2.write_bytes(b"img2")

        monkeypatch.setattr("src.stats.chat_etl.core_utils.message_id_to_path", lambda mid, mt: str(tmp_path / f"{mid}.jpg"))
        ocr_calls = []

        def fake_ocr(path):
            ocr_calls.append(path)
            return ("", OCRStatus.DONE) if path.endswith("101.jpg") else ("meme text", OCRStatus.DONE)

        monkeypatch.setattr("src.stats.chat_etl.OCR.extract_text_with_status", fake_ocr)

        api_handler.get_chat_history.return_value = ([_make_message(101)], [MessageType.IMAGE])
        api_handler.get_reactions.return_value = {}

        # First pull: image 101 is OCR'd once and yields empty text with DONE status
        etl.download_chat_history(1)
        assert len(ocr_calls) == 1

        # Second pull includes 101 (already DONE, even though image_text == "") and new 102
        api_handler.get_chat_history.return_value = ([_make_message(101), _make_message(102)], [MessageType.IMAGE, MessageType.IMAGE])
        etl.download_chat_history(1)

        assert len(ocr_calls) == 2
        assert ocr_calls[1].endswith("102.jpg")
        stored = db.load_rows_by_message_ids(Table.CHAT_HISTORY, [101, 102]).set_index("message_id")
        assert stored.loc[101, "ocr_status"] == OCRStatus.DONE.value
        assert stored.loc[101, "image_text"] == ""
        assert stored.loc[102, "ocr_status"] == OCRStatus.DONE.value
        assert stored.loc[102, "image_text"] == "meme text"

    def test_perform_bulk_ocr_batches_and_syncs_cleaned_table(self, etl_env, monkeypatch, tmp_path):
        etl, db, api_handler = etl_env
        monkeypatch.setattr("src.stats.chat_etl.core_utils.message_id_to_path", lambda mid, mt: str(tmp_path / f"{mid}.jpg"))
        monkeypatch.setattr("src.stats.chat_etl.OCR.extract_text_with_status", lambda p: ("", OCRStatus.PENDING))

        # Seed rows directly as pending in both tables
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
        db.save_dataframe(
            pd.DataFrame(
                [
                    [1, ts, 111, "A", None, "a", "", "", OCRStatus.PENDING.value, [], [], "image"],
                    [2, ts, 111, "A", None, "a", "", "keep", OCRStatus.DONE.value, [], [], "image"],
                    [3, ts, 111, "A", None, "a", "", "", OCRStatus.PENDING.value, [], [], "image"],
                ],
                columns=chat_cols,
            ),
            Table.CHAT_HISTORY,
            mode=DBSaveMode.UPSERT,
        )
        db.save_dataframe(
            pd.DataFrame(
                [
                    [1, ts, 111, "user_a", "", "", OCRStatus.PENDING.value, [], [], "image"],
                    [2, ts, 111, "user_a", "", "keep", OCRStatus.DONE.value, [], [], "image"],
                    [3, ts, 111, "user_a", "", "", OCRStatus.PENDING.value, [], [], "image"],
                ],
                columns=cleaned_cols,
            ),
            Table.CLEANED_CHAT_HISTORY,
            mode=DBSaveMode.UPSERT,
        )

        seen_ids = []

        def fake_worker(task):
            mid, _ = task
            seen_ids.append(mid)
            return f"ocr_{mid}", OCRStatus.DONE.value, mid

        monkeypatch.setattr("src.stats.chat_etl.ocr_message_worker", fake_worker)

        etl.perform_bulk_ocr(batch_size=1, workers=1)

        assert sorted(seen_ids) == [1, 3]
        cleaned = db.load_table(Table.CLEANED_CHAT_HISTORY).set_index("message_id")
        assert cleaned.loc[1, "image_text"] == "ocr_1"
        assert cleaned.loc[2, "image_text"] == "keep"
        assert cleaned.loc[3, "image_text"] == "ocr_3"
        assert sorted(db.pop_updated_message_ids()) == [1, 3]

    def test_process_ocr_batch_multiprocess_missing_files(self, tmp_path):
        batch = [(10, str(tmp_path / "missing_10.jpg")), (11, str(tmp_path / "missing_11.jpg"))]
        results = ChatETL._process_ocr_batch(batch, workers=2)
        assert results == [("", OCRStatus.MISSING.value, 10), ("", OCRStatus.MISSING.value, 11)]


class TestChatETLTopics:
    def test_download_and_clean_persist_thread_id(self, etl_env):
        etl, db, api_handler = etl_env
        msg_threaded = _make_message(301, text="hello")
        msg_threaded.reply_to = SimpleNamespace(forum_topic=True, reply_to_top_id=10, reply_to_msg_id=10)
        msg_general = _make_message(302, text="general")
        msg_general.reply_to = None

        api_handler.get_chat_history.return_value = ([msg_threaded, msg_general], [MessageType.TEXT, MessageType.TEXT])
        api_handler.get_reactions.return_value = {}

        latest = etl.download_chat_history(1)
        cleaned = etl.clean_chat_history(latest)

        assert int(cleaned.set_index("message_id").loc[301, "thread_id"]) == 10
        assert pd.isna(cleaned.set_index("message_id").loc[302, "thread_id"])
        stored = db.load_table(Table.CLEANED_CHAT_HISTORY).set_index("message_id")
        assert int(stored.loc[301, "thread_id"]) == 10
        assert pd.isna(stored.loc[302, "thread_id"])

    def test_sync_topics_and_backfill_topics(self, etl_env):
        etl, db, api_handler = etl_env
        msg = _make_message(401, text="old msg")
        api_handler.get_chat_history.return_value = ([msg], [MessageType.TEXT])
        api_handler.get_reactions.return_value = {}
        latest = etl.download_chat_history(1)
        etl.clean_chat_history(latest)
        db.pop_updated_message_ids()

        api_handler.get_forum_topics.return_value = [
            {"thread_id": 1, "title": "General", "created_at": datetime(2025, 1, 1, tzinfo=UTC), "is_general": True},
            {"thread_id": 10, "title": "🎮 Gry", "created_at": datetime(2025, 1, 5, tzinfo=UTC), "is_general": False},
        ]
        api_handler.get_message_thread_ids.return_value = [(10, 401)]

        updated_count = etl.backfill_topics(batch_size=1)

        assert updated_count == 1
        topics_tbl = db.load_table(Table.TOPICS).set_index("thread_id")
        assert topics_tbl.loc[10, "title"] == "🎮 Gry"
        assert int(db.load_table(Table.CLEANED_CHAT_HISTORY).set_index("message_id").loc[401, "thread_id"]) == 10
        assert db.pop_updated_message_ids() == [401]

        # Re-running backfill with unchanged thread_ids should be a no-op
        assert etl.backfill_topics(batch_size=1) == 0
        assert db.pop_updated_message_ids() == []

    @pytest.mark.parametrize(
        ("topics_list", "days", "full_history", "expected_since"),
        [
            pytest.param(
                [
                    {"thread_id": 1, "title": "General", "created_at": datetime(2025, 1, 1, tzinfo=UTC), "is_general": True},
                    {"thread_id": 10, "title": "Gry", "created_at": datetime(2025, 6, 10, 12, 0, tzinfo=UTC), "is_general": False},
                    {"thread_id": 11, "title": "Polityka", "created_at": datetime(2025, 8, 1, 0, 0, tzinfo=UTC), "is_general": False},
                ],
                None,
                False,
                datetime(2025, 6, 9, 12, 0, tzinfo=UTC),
                id="auto_bound_to_earliest_non_general_minus_1d",
            ),
            pytest.param(
                [
                    {"thread_id": 1, "title": "General", "created_at": datetime(2025, 1, 1, tzinfo=UTC), "is_general": True},
                    {"thread_id": 10, "title": "Gry", "created_at": datetime(2025, 6, 10, 12, 0, tzinfo=UTC), "is_general": False},
                ],
                None,
                True,
                None,
                id="full_history_overrides_auto_bound",
            ),
            pytest.param(
                [
                    {"thread_id": 10, "title": "Gry", "created_at": datetime(2025, 6, 10, 12, 0, tzinfo=UTC), "is_general": False},
                ],
                7,
                False,
                None,
                id="explicit_days_disables_since",
            ),
            pytest.param(
                [
                    {"thread_id": 1, "title": "General", "created_at": datetime(2025, 1, 1, tzinfo=UTC), "is_general": True},
                ],
                None,
                False,
                None,
                id="no_non_general_topics_falls_back_to_full_history",
            ),
        ],
    )
    def test_backfill_topics_window_resolution(self, etl_env, topics_list, days, full_history, expected_since):
        etl, _, api_handler = etl_env
        api_handler.get_forum_topics.return_value = topics_list
        api_handler.get_message_thread_ids.return_value = []

        etl.backfill_topics(days=days, full_history=full_history)

        call_kwargs = api_handler.get_message_thread_ids.call_args.kwargs
        assert call_kwargs["days"] == days
        assert call_kwargs["since"] == expected_since

    def test_backfill_topics_streams_batches_and_skips_unchanged(self, etl_env):
        etl, db, api_handler = etl_env
        msgs = [_make_message(501, text="a"), _make_message(502, text="b"), _make_message(503, text="c")]
        api_handler.get_chat_history.return_value = (msgs, [MessageType.TEXT] * 3)
        api_handler.get_reactions.return_value = {}
        latest = etl.download_chat_history(1)
        etl.clean_chat_history(latest)
        db.pop_updated_message_ids()

        api_handler.get_forum_topics.return_value = [
            {"thread_id": 10, "title": "Gry", "created_at": datetime(2025, 1, 5, tzinfo=UTC), "is_general": False},
        ]

        def stream_batches(*, days, since, batch_size, on_batch):
            assert batch_size == 2
            on_batch([(10, 501), (None, 502)])
            on_batch([(20, 503)])
            return []

        api_handler.get_message_thread_ids.side_effect = stream_batches

        updated_count = etl.backfill_topics(batch_size=2)

        assert updated_count == 2
        assert sorted(db.pop_updated_message_ids()) == [501, 503]
        stored = db.load_table(Table.CLEANED_CHAT_HISTORY).set_index("message_id")
        assert int(stored.loc[501, "thread_id"]) == 10
        assert pd.isna(stored.loc[502, "thread_id"])
        assert int(stored.loc[503, "thread_id"]) == 20

from datetime import datetime

import pandas as pd
import pytest
from telegram import InputMediaAnimation, InputMediaAudio, InputMediaPhoto, InputMediaVideo

from src.config.constants import TELEGRAM_CAPTION_MAX_LENGTH, TIMEZONE
from src.config.enums import EmojiType, MessageType, PeriodFilterMode
from src.models.data.command_args import CommandArgs
from src.models.data.recap import (
    TAB_LABELS,
    RecapGranularity,
    RecapItem,
    RecapSortOrder,
    RecapTab,
    _build_nav_row,
    _build_tab_rows,
    _clean_markdown_mentions,
    _format_recap_row,
    _render_recap_header,
    _truncate_text,
    build_input_media,
    build_recap_items,
    build_recap_list_keyboard,
    build_recap_media_caption,
    build_recap_media_keyboard,
    build_recap_session,
    filter_df_for_tab,
    get_media_items,
    parse_recap_callback_data,
    parse_recap_granularity,
    render_recap_page,
    resolve_recap_granularity,
    should_render_media_view,
    sort_recap_items,
)


def _make_df(rows: list[tuple]) -> pd.DataFrame:
    cols = ["message_id", "timestamp", "final_username", "text", "image_text", "reaction_emojis", "reactions_num", "message_type"]
    return pd.DataFrame(rows, columns=cols)


@pytest.mark.parametrize(
    "raw, expected",
    [
        pytest.param("hour", RecapGranularity.HOUR, id="hour"),
        pytest.param("d", RecapGranularity.DAY, id="day_short"),
        pytest.param("daily", RecapGranularity.DAY, id="daily"),
        pytest.param("weeks", RecapGranularity.WEEK, id="weeks"),
        pytest.param("mo", RecapGranularity.MONTH, id="month_short"),
        pytest.param("YEARLY", RecapGranularity.YEAR, id="yearly_upper"),
        pytest.param("bogus", None, id="invalid"),
    ],
)
def test_parse_recap_granularity(raw, expected):
    assert parse_recap_granularity(raw) == expected


@pytest.mark.parametrize(
    "period_mode, period_time, start_dt, end_dt, override, expected",
    [
        pytest.param(PeriodFilterMode.TODAY, -1, None, None, None, RecapGranularity.HOUR, id="today_hourly"),
        pytest.param(PeriodFilterMode.WEEK, -1, None, None, None, RecapGranularity.DAY, id="week_daily"),
        pytest.param(PeriodFilterMode.MONTH, -1, None, None, None, RecapGranularity.WEEK, id="month_weekly"),
        pytest.param(PeriodFilterMode.YEAR, -1, None, None, None, RecapGranularity.MONTH, id="year_monthly"),
        pytest.param(PeriodFilterMode.DAY, 10, None, None, None, RecapGranularity.DAY, id="10d_daily"),
        pytest.param(PeriodFilterMode.MONTH, 3, None, None, None, RecapGranularity.WEEK, id="3mo_weekly"),
        pytest.param(PeriodFilterMode.YEAR, 2, None, None, None, RecapGranularity.YEAR, id="2y_yearly"),
        pytest.param(
            PeriodFilterMode.DATE_RANGE,
            -1,
            datetime(2025, 1, 1),
            datetime(2025, 1, 10),
            None,
            RecapGranularity.DAY,
            id="range_9d_daily",
        ),
        pytest.param(
            PeriodFilterMode.YEAR,
            -1,
            None,
            None,
            RecapGranularity.WEEK,
            RecapGranularity.WEEK,
            id="override_wins",
        ),
    ],
)
def test_resolve_recap_granularity(period_mode, period_time, start_dt, end_dt, override, expected):
    args = CommandArgs(period_mode=period_mode, period_time=period_time, start_dt=start_dt, end_dt=end_dt)
    assert resolve_recap_granularity(args, pd.DataFrame(), override=override) == expected


def test_resolve_recap_granularity_total_uses_df_span():
    args = CommandArgs(period_mode=PeriodFilterMode.TOTAL)
    df = pd.DataFrame(
        {
            "timestamp": [
                pd.Timestamp("2022-01-01", tz=TIMEZONE),
                pd.Timestamp("2025-06-01", tz=TIMEZONE),
            ]
        }
    )
    assert resolve_recap_granularity(args, df) == RecapGranularity.YEAR


@pytest.mark.parametrize(
    "tab, text_filter, expected_ids",
    [
        pytest.param(RecapTab.ALL, None, [1, 2, 3, 4, 7, 8], id="all_non_zero"),
        pytest.param(RecapTab.TEXT, None, [1], id="text_only"),
        pytest.param(RecapTab.IMAGES, None, [2], id="images_only"),
        pytest.param(RecapTab.VIDEOS, None, [3, 4], id="videos_and_video_notes"),
        pytest.param(RecapTab.GIFS, None, [7], id="gifs_only"),
        pytest.param(RecapTab.AUDIO, None, [8], id="audio_only"),
        pytest.param(RecapTab.IMAGES, "ocr", [2], id="images_ocr_filter"),
        pytest.param(RecapTab.ALL, "hello", [1], id="text_filter_matches_caption"),
        pytest.param(RecapTab.ALL, "none", [], id="text_filter_ignores_null_fields"),
    ],
)
def test_filter_df_for_tab(tab, text_filter, expected_ids):
    df = _make_df(
        [
            (1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "user_a", "hello world", None, ["👍"], 1, "text"),
            (2, pd.Timestamp("2025-01-11 10:00", tz=TIMEZONE), "user_b", "", "funny OCR meme", ["😂", "😂"], 2, "image"),
            (3, pd.Timestamp("2025-01-12 10:00", tz=TIMEZONE), "user_c", "vid", None, ["🔥"], 1, "video"),
            (4, pd.Timestamp("2025-01-13 10:00", tz=TIMEZONE), "user_a", "", None, ["❤️"], 1, "video_note"),
            (5, pd.Timestamp("2025-01-14 10:00", tz=TIMEZONE), "user_a", "zero", None, [], 0, "text"),
            (6, pd.Timestamp("2025-01-15 10:00", tz=TIMEZONE), "user_a", "", None, ["👍"], 1, "text"),
            (7, pd.Timestamp("2025-01-16 10:00", tz=TIMEZONE), "user_b", "", None, ["😂"], 1, "gif"),
            (8, pd.Timestamp("2025-01-17 10:00", tz=TIMEZONE), "user_c", "", None, ["🎵"], 1, "audio"),
        ]
    )
    filtered = filter_df_for_tab(df, tab, text_filter=text_filter)
    assert filtered["message_id"].tolist() == expected_ids


def test_build_recap_items_picks_winner_per_bucket_with_newest_tiebreak_and_skips_empty():
    df = _make_df(
        [
            (10, pd.Timestamp("2025-01-05 10:00", tz=TIMEZONE), "user_a", "older tie", None, ["👍", "👍"], 2, "text"),
            (11, pd.Timestamp("2025-01-20 10:00", tz=TIMEZONE), "user_b", "newer tie", None, ["🔥", "👍"], 2, "text"),
            (12, pd.Timestamp("2025-02-01 10:00", tz=TIMEZONE), "user_c", "zero feb", None, [], 0, "text"),
            (13, pd.Timestamp("2025-03-15 12:00", tz=TIMEZONE), "user_a", "mar winner", None, ["❤️"], 1, "text"),
        ]
    )
    items = build_recap_items(df, RecapGranularity.MONTH)
    assert [i.message_id for i in items] == [11, 13]
    assert [i.bucket_label for i in items] == ["Jan 2025", "Mar 2025"]


def test_sort_recap_items_chrono_vs_top():
    df = _make_df(
        [
            (1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "user_a", "jan", None, ["👍"], 1, "text"),
            (2, pd.Timestamp("2025-02-10 10:00", tz=TIMEZONE), "user_b", "feb", None, ["🔥", "🔥", "🔥"], 3, "text"),
            (3, pd.Timestamp("2025-03-10 10:00", tz=TIMEZONE), "user_c", "mar", None, ["😂", "😂"], 2, "text"),
        ]
    )
    items = build_recap_items(df, RecapGranularity.MONTH)
    assert [i.message_id for i in sort_recap_items(items, RecapSortOrder.CHRONOLOGICAL)] == [1, 2, 3]
    assert [i.message_id for i in sort_recap_items(items, RecapSortOrder.TOP_REACTIONS)] == [2, 3, 1]


def test_render_recap_page_escapes_html_and_paginates():
    df = _make_df(
        [
            (
                i + 1,
                pd.Timestamp(f"2025-01-{i + 1:02d} 12:00", tz=TIMEZONE),
                "user_<x>",
                f"<script>alert({i})</script> [Kamil Valetudowicz](tg://user?id=1652077322)",
                None,
                ["👍"] * (i + 1),
                i + 1,
                "text",
            )
            for i in range(15)
        ]
    )
    session = build_recap_session(
        filtered_df=df,
        headline="Top Recap (past month)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.DAY,
        chat_id=-1001234567890,
    )
    page0, p_idx, total_pages = render_recap_page(session, page=0)
    assert p_idx == 0
    assert total_pages == 2
    assert "&lt;script&gt;" in page0
    assert "&lt;x&gt;" in page0
    assert "Kamil Valetudowicz" in page0
    assert "tg://user" not in page0
    assert "<blockquote>" in page0
    assert "💬" not in page0
    assert "https://t.me/c/1234567890/1" in page0
    assert "Page 1/2" in page0
    assert page0.count("<blockquote>") == 8

    page1, p1_idx, _ = render_recap_page(session, page=99)
    assert p1_idx == 1
    assert "Page 2/2" in page1
    assert page1.count("<blockquote>") == 7


def test_keyboards_and_media_helpers(tmp_path, mocker):
    img = tmp_path / "1.jpg"
    vid = tmp_path / "2.mp4"
    gif = tmp_path / "3.mp4"
    aud = tmp_path / "4.ogg"
    for p in (img, vid, gif, aud):
        p.write_bytes(b"fake")

    path_map = {
        ("1", MessageType.IMAGE): str(img),
        ("2", MessageType.VIDEO): str(vid),
        ("3", MessageType.GIF): str(gif),
        ("4", MessageType.AUDIO): str(aud),
    }
    mocker.patch(
        "src.models.data.recap.core_utils.message_id_to_path",
        side_effect=lambda mid, mtype: path_map.get((mid, mtype)),
    )

    df = _make_df(
        [
            (1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "user_a", "meme caption [Bob](tg://user?id=42)", None, ["👍"], 1, "image"),
            (2, pd.Timestamp("2025-02-10 10:00", tz=TIMEZONE), "user_b", "vid", None, ["🔥"], 1, "video"),
            (3, pd.Timestamp("2025-03-10 10:00", tz=TIMEZONE), "user_c", "", None, ["😂"], 1, "gif"),
            (4, pd.Timestamp("2025-04-10 10:00", tz=TIMEZONE), "user_a", "", None, ["❤️"], 1, "audio"),
        ]
    )
    session = build_recap_session(
        filtered_df=df,
        headline="Top Recap (past year)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.MONTH,
        chat_id=-100999,
    )
    list_kb = build_recap_list_keyboard(session, page=0, total_pages=1)
    flat_callbacks = [btn.callback_data for row in list_kb.inline_keyboard for btn in row if btn.callback_data]
    assert any(":tab:gifs" in cb for cb in flat_callbacks)
    assert any(":tab:audio" in cb for cb in flat_callbacks)
    assert not any(":browse:" in cb for cb in flat_callbacks)

    media_items = get_media_items(session)
    assert len(media_items) == 4
    assert should_render_media_view(session) is False
    session.active_tab = RecapTab.IMAGES
    assert should_render_media_view(session) is True

    caption = build_recap_media_caption(media_items[0], 0, len(media_items), session)
    assert "Top Recap (past year)" in caption
    assert "1/4 · Jan 2025" in caption
    assert "<blockquote>meme caption Bob</blockquote>" in caption
    assert "tg://user" not in caption
    assert "(🖼 Meme)" not in caption
    assert len(caption) <= TELEGRAM_CAPTION_MAX_LENGTH

    captionless = build_recap_media_caption(media_items[2], 2, len(media_items), session)
    assert "<blockquote>" not in captionless
    assert "(🎞 GIF)" not in captionless

    media_kb = build_recap_media_keyboard(session, media_items[0], 0, len(media_items))
    media_callbacks = [btn.callback_data for row in media_kb.inline_keyboard for btn in row if btn.callback_data]
    assert any(btn.url == "https://t.me/c/999/1" for row in media_kb.inline_keyboard for btn in row)
    assert any(":tab:all" in cb for cb in media_callbacks)
    assert any(":sort:top" in cb for cb in media_callbacks)
    assert any(":media:1" in cb for cb in media_callbacks)
    assert not any(":close:" in cb for cb in media_callbacks)

    assert isinstance(build_input_media(media_items[0], caption), InputMediaPhoto)
    assert isinstance(build_input_media(media_items[1], caption), InputMediaVideo)
    assert isinstance(build_input_media(media_items[2], caption), InputMediaAnimation)
    assert isinstance(build_input_media(media_items[3], caption), InputMediaAudio)


@pytest.mark.parametrize(
    "raw, expected",
    [
        pytest.param("recap:abcd1234:tab:images", ("abcd1234", "tab", "images"), id="valid_tab"),
        pytest.param("recap:abcd1234:media:3", ("abcd1234", "media", "3"), id="valid_media"),
        pytest.param("other:abcd1234:tab:images", None, id="wrong_prefix"),
        pytest.param("recap:onlytwo", None, id="missing_parts"),
        pytest.param(None, None, id="none"),
    ],
)
def test_parse_recap_callback_data(raw, expected):
    assert parse_recap_callback_data(raw) == expected


def test_build_input_media_missing_file_raises():
    item = RecapItem(
        bucket_key="2025-01",
        bucket_label="Jan 2025",
        bucket_start=pd.Timestamp("2025-01-01"),
        message_id=99,
        message_type=MessageType.IMAGE,
        final_username="user_a",
        timestamp=datetime(2025, 1, 1),
        text="",
        reactions_num=1,
        reaction_emojis=["👍"],
        media_path="/nonexistent/99.jpg",
    )
    with pytest.raises(FileNotFoundError):
        build_input_media(item, "caption")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param("plain text", "plain text", id="no_mentions"),
        pytest.param(
            "A co uważa [Kamil Valetudowicz](tg://user?id=1652077322)",
            "A co uważa Kamil Valetudowicz",
            id="single_mention",
        ),
        pytest.param(
            "[Alice](tg://user?id=1) and [Bob](tg://user?id=2)!",
            "Alice and Bob!",
            id="multiple_mentions",
        ),
        pytest.param("[link](https://example.com)", "[link](https://example.com)", id="non_user_link_kept"),
    ],
)
def test_clean_markdown_mentions(raw, expected):
    assert _clean_markdown_mentions(raw) == expected


@pytest.mark.parametrize(
    ("text", "max_len", "expected"),
    [
        pytest.param("short message", 50, "short message", id="under_limit"),
        pytest.param("hello world again", 12, "hello world…", id="exact_word_boundary"),
        pytest.param("one two three four", 13, "one two…", id="backs_off_to_word_boundary"),
        pytest.param("abcdefghijklmno", 10, "abcdefghi…", id="no_space_hard_cut"),
        pytest.param("hi superlongwordwithoutspaces", 10, "hi superl…", id="early_space_falls_back_to_hard_cut"),
        pytest.param("hello", 0, "", id="zero_limit"),
        pytest.param("hello", 1, "…", id="one_char_limit"),
    ],
)
def test_truncate_text(text, max_len, expected):
    assert _truncate_text(text, max_len) == expected


@pytest.mark.parametrize(
    ("msg_type", "text", "expect_icon", "expect_blockquote"),
    [
        pytest.param(MessageType.TEXT, "Hello world", None, True, id="text_message_no_icon"),
        pytest.param(MessageType.IMAGE, "Funny caption", "🖼", True, id="image_with_caption"),
        pytest.param(MessageType.IMAGE, "", "🖼", False, id="image_without_caption_no_placeholder"),
        pytest.param(MessageType.VIDEO, "   ", "🎬", False, id="video_whitespace_caption_omitted"),
    ],
)
def test_format_recap_row_layout(msg_type, text, expect_icon, expect_blockquote):
    session = build_recap_session(
        filtered_df=pd.DataFrame(),
        headline="Top Recap (yesterday)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.HOUR,
        chat_id=-1001234567890,
    )
    item = RecapItem(
        bucket_key="2025-01-01 11:00",
        bucket_label="01 Jan 11:00",
        bucket_start=pd.Timestamp("2025-01-01 11:00"),
        message_id=42,
        message_type=msg_type,
        final_username="alice",
        timestamp=datetime(2025, 1, 1, 11, 0),
        text=text,
        reactions_num=3,
        reaction_emojis=["❤️", "❤️", "👍"],
    )
    row = _format_recap_row(item, session)
    first_line = row.splitlines()[0]
    assert "↗" in first_line
    assert "💬" not in row
    assert "[Meme]" not in row
    assert "[Video]" not in row
    if expect_icon:
        assert first_line.startswith(f"{expect_icon} ")
    else:
        assert first_line.startswith("<b>")
    assert ("<blockquote>" in row) is expect_blockquote


def test_render_recap_header_and_long_media_caption_stays_within_telegram_limit():
    session = build_recap_session(
        filtered_df=pd.DataFrame(),
        headline="Top Recap (yesterday)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.HOUR,
        chat_id=-100123,
    )
    session.active_tab = RecapTab.IMAGES
    session.sort_order = RecapSortOrder.TOP_REACTIONS
    header = _render_recap_header(session)
    assert "<b>Top Recap (yesterday)</b>" in header
    assert "🖼 Images · by hourly · Top first" in header

    item = RecapItem(
        bucket_key="2025-01-01 11:00",
        bucket_label="01 Jan 11:00",
        bucket_start=pd.Timestamp("2025-01-01 11:00"),
        message_id=1,
        message_type=MessageType.IMAGE,
        final_username="alice",
        timestamp=datetime(2025, 1, 1, 11, 0),
        text="word " * 400,
        reactions_num=5,
        reaction_emojis=["❤️"],
    )
    caption = build_recap_media_caption(item, 0, 1, session)
    assert len(caption) <= TELEGRAM_CAPTION_MAX_LENGTH
    assert caption.endswith("…</blockquote>")


@pytest.mark.parametrize(
    ("tab", "file_exists", "expected"),
    [
        pytest.param(RecapTab.ALL, True, False, id="all_tab_is_text"),
        pytest.param(RecapTab.TEXT, True, False, id="messages_tab_is_text"),
        pytest.param(RecapTab.IMAGES, True, True, id="images_tab_with_file_is_media"),
        pytest.param(RecapTab.IMAGES, False, False, id="images_tab_missing_file_falls_back_to_text"),
        pytest.param(RecapTab.VIDEOS, True, False, id="empty_media_tab_is_text"),
    ],
)
def test_should_render_media_view(tmp_path, mocker, tab, file_exists, expected):
    img = tmp_path / "1.jpg"
    if file_exists:
        img.write_bytes(b"img")
    mocker.patch("src.models.data.recap.core_utils.message_id_to_path", return_value=str(img))
    df = _make_df([(1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "alice", "hi", None, ["👍"], 1, "image")])
    session = build_recap_session(df, "Top Recap", EmojiType.ALL, RecapGranularity.MONTH)
    session.active_tab = tab
    assert should_render_media_view(session) is expected


@pytest.mark.parametrize(
    ("action", "index", "total", "expected_callbacks"),
    [
        pytest.param("page", 0, 1, None, id="single_page_returns_none"),
        pytest.param("page", 0, 0, None, id="zero_total_returns_none"),
        pytest.param(
            "page",
            0,
            3,
            [("◀ Prev", "recap:sid:page:2"), ("1/3", "recap:sid:page:0"), ("Next ▶", "recap:sid:page:1")],
            id="first_page_wraps_prev",
        ),
        pytest.param(
            "media",
            2,
            3,
            [("◀ Prev", "recap:sid:media:1"), ("3/3", "recap:sid:media:2"), ("Next ▶", "recap:sid:media:0")],
            id="last_media_wraps_next",
        ),
    ],
)
def test_build_nav_row(action, index, total, expected_callbacks):
    row = _build_nav_row("sid", action, index, total)
    if expected_callbacks is None:
        assert row is None
    else:
        assert row is not None
        assert [(btn.text, btn.callback_data) for btn in row] == expected_callbacks


@pytest.mark.parametrize(
    ("page", "total_pages", "expect_nav_on_top"),
    [
        pytest.param(0, 1, False, id="single_page_has_no_nav_row"),
        pytest.param(0, 3, True, id="multi_page_puts_nav_row_first"),
    ],
)
def test_build_recap_list_keyboard_nav_row_position(page, total_pages, expect_nav_on_top):
    df = _make_df([(1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "alice", "hi", None, ["👍"], 1, "text")])
    session = build_recap_session(df, "Top Recap", EmojiType.ALL, RecapGranularity.MONTH)

    kb = build_recap_list_keyboard(session, page=page, total_pages=total_pages)
    first_row_texts = [btn.text for btn in kb.inline_keyboard[0]]
    if expect_nav_on_top:
        assert first_row_texts == ["◀ Prev", f"{page + 1}/{total_pages}", "Next ▶"]
        assert len(kb.inline_keyboard) == 4
        assert kb.inline_keyboard[1][0].callback_data.endswith(":tab:all")
        assert kb.inline_keyboard[3][0].callback_data.startswith(f"recap:{session.session_id}:sort:")
    else:
        assert len(kb.inline_keyboard) == 3
        assert kb.inline_keyboard[0][0].callback_data.endswith(":tab:all")


@pytest.mark.parametrize(
    ("index", "total", "expect_nav_on_top"),
    [
        pytest.param(0, 1, False, id="single_media_has_no_nav_row"),
        pytest.param(1, 3, True, id="multi_media_puts_nav_row_first"),
    ],
)
def test_build_recap_media_keyboard_nav_row_position(index, total, expect_nav_on_top):
    df = _make_df([(1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "alice", "hi", None, ["👍"], 1, "image")])
    session = build_recap_session(df, "Top Recap", EmojiType.ALL, RecapGranularity.MONTH, chat_id=-100999)
    item = session.items_by_tab[RecapTab.ALL][0]

    kb = build_recap_media_keyboard(session, item, index=index, total=total)
    first_row_texts = [btn.text for btn in kb.inline_keyboard[0]]
    if expect_nav_on_top:
        assert first_row_texts == ["◀ Prev", f"{index + 1}/{total}", "Next ▶"]
        assert len(kb.inline_keyboard) == 4
        assert kb.inline_keyboard[1][0].callback_data.endswith(":tab:all")
        assert kb.inline_keyboard[3][0].callback_data.startswith(f"recap:{session.session_id}:sort:")
    else:
        assert len(kb.inline_keyboard) == 3
        assert kb.inline_keyboard[0][0].callback_data.endswith(":tab:all")


@pytest.mark.parametrize("active_tab", list(RecapTab), ids=[tab.value for tab in RecapTab])
def test_build_tab_rows_marks_active_tab_with_bullet(active_tab):
    df = _make_df([(1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "alice", "hi", None, ["👍"], 1, "text")])
    session = build_recap_session(df, "Top Recap", EmojiType.ALL, RecapGranularity.MONTH)
    session.active_tab = active_tab

    rows = _build_tab_rows(session)
    assert [len(row) for row in rows] == [3, 3]
    texts = [btn.text for row in rows for btn in row]
    expected = [f"• {TAB_LABELS[tab]}" if tab == active_tab else TAB_LABELS[tab] for tab in RecapTab]
    assert texts == expected
    assert "🖼 Images" in TAB_LABELS.values()
    assert all("[" not in text and "]" not in text and "Memes" not in text for text in texts)

import random

import pytest

from src.models.db.db import DB
from src.models.quizzes.quiz_history import QuizHistorySelector


@pytest.fixture()
def temp_db(tmp_path, monkeypatch):
    db_path = tmp_path / "quiz_history_test.db"
    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)
    return DB()


@pytest.mark.parametrize(
    ("quiz_type", "items"),
    [
        ("flag", ["PL", "DE", "FR", "ES", "IT"]),
        ("capital", ["PL", "DE", "FR"]),
        ("quiz", ["101", "102", "103", "104"]),
    ],
)
def test_pick_key_cycles_without_repeats_before_exhaustion(temp_db, quiz_type, items):
    selector = QuizHistorySelector(temp_db, user_id=42, rng=random.Random(7))

    picked = [selector.pick_key(quiz_type, items) for _ in items]

    assert len(set(picked)) == len(items)
    assert set(picked) == set(items)


def test_history_is_isolated_per_user_and_quiz_type(temp_db):
    user1_flag = QuizHistorySelector(temp_db, user_id=1, rng=random.Random(1))
    user2_flag = QuizHistorySelector(temp_db, user_id=2, rng=random.Random(1))
    user1_capital = QuizHistorySelector(temp_db, user_id=1, rng=random.Random(1))

    seen_u1_flag = {user1_flag.pick_key("flag", ["PL", "DE"]) for _ in range(2)}
    assert seen_u1_flag == {"PL", "DE"}

    # User 2 and user 1's capital quiz still have both items unseen
    seen_u2_flag = {user2_flag.pick_key("flag", ["PL", "DE"]) for _ in range(2)}
    seen_u1_cap = {user1_capital.pick_key("capital", ["PL", "DE"]) for _ in range(2)}
    assert seen_u2_flag == {"PL", "DE"}
    assert seen_u1_cap == {"PL", "DE"}


def test_subset_reset_preserves_other_items_and_avoids_immediate_repeat(temp_db):
    selector = QuizHistorySelector(temp_db, user_id=10, rng=random.Random(3))

    # Play C first, then exhaust subset {A, B}
    selector.mark_seen("topcities", "C")
    first_ab = selector.pick_key("topcities", ["A", "B"])
    second_ab = selector.pick_key("topcities", ["A", "B"])
    assert {first_ab, second_ab} == {"A", "B"}

    # Exhausting {A, B} resets {A, B} only, keeps C seen, and must not deal `second_ab` immediately
    third_ab = selector.pick_key("topcities", ["A", "B"])
    assert third_ab == first_ab
    assert "C" in temp_db.get_quiz_history_order(10, "topcities")


def test_single_item_subset_repeats_cleanly(temp_db):
    selector = QuizHistorySelector(temp_db, user_id=99, rng=random.Random(5))

    assert selector.pick_key("topcities", ["world:World"]) == "world:World"
    assert selector.pick_key("topcities", ["world:World"]) == "world:World"


def test_preferred_filter_avoids_match_when_possible_and_falls_back(temp_db):
    selector = QuizHistorySelector(temp_db, user_id=7, rng=random.Random(11))

    # Avoid 'Europa:*' when 'Azja:population' is available
    chosen = selector.pick_key(
        "topcountries",
        ["continent:Europa:area", "continent:Azja:population"],
        preferred_filter=lambda k: not k.startswith("continent:Europa:"),
    )
    assert chosen == "continent:Azja:population"

    # Only 'Europa:*' remains -> falls back cleanly instead of failing
    fallback = selector.pick_key(
        "topcountries",
        ["continent:Europa:area"],
        preferred_filter=lambda k: not k.startswith("continent:Europa:"),
    )
    assert fallback == "continent:Europa:area"


def test_record_advances_sequence_and_chunked_reset(temp_db):
    keys = [f"k{i}" for i in range(600)]
    for k in keys:
        temp_db.record_quiz_history_item(5, "wordle", k, "2026-01-01T00:00:00+00:00")

    order_before = temp_db.get_quiz_history_order(5, "wordle")
    assert len(order_before) == 600

    # Re-recording k0 advances its sequence id past k599
    temp_db.record_quiz_history_item(5, "wordle", "k0", "2026-01-01T00:01:00+00:00")
    order_after_rerecord = temp_db.get_quiz_history_order(5, "wordle")
    assert order_after_rerecord["k0"] > order_after_rerecord["k599"]

    temp_db.reset_quiz_history_subset(5, "wordle", keys[:550])
    remaining = temp_db.get_quiz_history_order(5, "wordle")
    assert set(remaining.keys()) == set(keys[550:])


def test_selector_without_db_falls_back_to_random():
    selector = QuizHistorySelector(db=None, user_id=None, rng=random.Random(1))
    picked = selector.pick_item("flag", ["PL", "DE", "FR"], str)
    assert picked in {"PL", "DE", "FR"}


def test_countries_pop_random_country_cycles_separately_for_flag_and_capital(temp_db):
    import pandas as pd

    from src.models.data.countries import Countries

    df = pd.DataFrame(
        [
            {
                "country_name": "Polska",
                "country_name_en": "Poland",
                "country_code": "PL",
                "continent": "Europa",
                "population": 38_000_000,
                "area_sq_km": 312_000,
                "capital": "Warszawa",
                "colors": "white,red",
            },
            {
                "country_name": "Niemcy",
                "country_name_en": "Germany",
                "country_code": "DE",
                "continent": "Europa",
                "population": 83_000_000,
                "area_sq_km": 357_000,
                "capital": "Berlin",
                "colors": "black,red,gold",
            },
            {
                "country_name": "Francja",
                "country_name_en": "France",
                "country_code": "FR",
                "continent": "Europa",
                "population": 67_000_000,
                "area_sq_km": 551_000,
                "capital": "Paryż",
                "colors": "blue,white,red",
            },
        ]
    )
    countries = Countries(df)
    selector = QuizHistorySelector(temp_db, user_id=31, rng=random.Random(2))

    flag_codes = [countries.pop_random_country(selector=selector, quiz_type="flag")["country_code"] for _ in range(3)]
    capital_codes = [countries.pop_random_country(selector=selector, quiz_type="capital")["country_code"] for _ in range(3)]

    assert set(flag_codes) == {"PL", "DE", "FR"}
    assert set(capital_codes) == {"PL", "DE", "FR"}


def test_wordle_get_random_word_cycles_with_selector(temp_db, monkeypatch):
    from src.models.quizzes.wordle_game import WordleDatasetLoader

    fake_pools = {
        "bible": {
            5: [
                ("słowo", "q1", "a1"),
                ("niebo", "q2", "a2"),
                ("ziemia", "q3", "a3"),
            ]
        }
    }
    monkeypatch.setattr(WordleDatasetLoader, "load_words", classmethod(lambda cls, assets=None: fake_pools))
    selector = QuizHistorySelector(temp_db, user_id=44, rng=random.Random(8))

    words = [WordleDatasetLoader.get_random_word(dataset="bible", length=5, selector=selector)[0] for _ in range(3)]
    assert set(words) == {"słowo", "niebo", "ziemia"}


def test_map_quiz_guess_random_person_cycles_with_selector(temp_db, monkeypatch):
    import pandas as pd

    from src.models.quizzes.map_quiz import MapQuiz

    df = pd.DataFrame(
        [
            {"name_en": "Marie Curie", "name_pl": "Maria Curie"},
            {"name_en": "Nicolaus Copernicus", "name_pl": "Mikołaj Kopernik"},
            {"name_en": "Frederic Chopin", "name_pl": "Fryderyk Chopin"},
        ]
    )
    quiz = MapQuiz()
    monkeypatch.setattr(quiz, "get_image_path", lambda _person: "dummy.jpg")
    selector = QuizHistorySelector(temp_db, user_id=61, rng=random.Random(9))

    names = [quiz.guess_random_person_on_map(df, selector=selector)[1]["name_en"] for _ in range(3)]
    assert set(names) == {"Marie Curie", "Nicolaus Copernicus", "Frederic Chopin"}

MAX_USERNAME_LENGTH = 20
MAX_NICKNAMES_NUM = 5
MATCHING_USERNAME_THRESHOLD = 5
MAX_REMINDERS_DAILY_USAGE = 10
MAX_CWEL_USAGE_DAILY = 25
MAX_GET_CREDITS_DAILY = 1
MAX_STEAL_CREDITS_DAILY = 3
MAX_POKER_MULTIPLIER_DAILY = 1
LONG_MESSAGE_LIMIT = 1
STOPWORD_RATIO_THRESHOLD = 0.59
MIN_QUIZ_TIME_TO_ANSWER_SECONDS = 10
MAP_QUIZ_CREDIT_REWARD = 1000
MAP_QUIZ_TIMEOUT_SECONDS = 60
FLAG_QUIZ_TIMEOUT_SECONDS = 60
CAPITAL_QUIZ_TIMEOUT_SECONDS = 60
TOP_COUNTRIES_TIMEOUT_SECONDS = 90
TOP_CITIES_TIMEOUT_SECONDS = 90
CITY_QUIZ_TIMEOUT_SECONDS = 90
WORDLE_TIMEOUT_SECONDS = 180
WORDLE_SURRENDER_CALLBACK_PREFIX = "wordlesurrender:"
WORDLE_TIP_CALLBACK_PREFIX = "wordletip:"
CITY_QUIZ_SUPER_TIP_OPTIONS = 4
TOP_COUNTRIES_MAX_STRIKES = 3
TOP_CITIES_MAX_STRIKES = 3
TOP_COUNTRIES_MAX_TIPS = 5
TOP_CITIES_MAX_TIPS = 5
TOP_COUNTRIES_MIN_BUFFER = 2
TOP_CITIES_MIN_BUFFER = 2
TOP_COUNTRIES_BASE_REWARDS = {10: 75_000, 5: 30_000, 3: 10_000}
TOP_CITIES_BASE_REWARDS = {10: 75_000, 5: 30_000, 3: 10_000}
TOP_COUNTRIES_TIP_MULTIPLIER = 0.93
TOP_CITIES_TIP_MULTIPLIER = 0.93
TOP_COUNTRIES_STRIKE_MULTIPLIER = 0.90
TOP_CITIES_STRIKE_MULTIPLIER = 0.90
TOP_COUNTRIES_COMPLETION_EXPONENT = 1.5
TOP_CITIES_COMPLETION_EXPONENT = 1.5
TOP_COUNTRIES_TIP_CALLBACK_PREFIX = "toptip:"
TOP_CITIES_TIP_CALLBACK_PREFIX = "topcitytip:"
QUIZ_TIP_CALLBACK_PREFIX = "quiztip:"
QUIZ_REPLAY_CALLBACK_PREFIX = "quizreplay:"
QUIZ_REPLAY_BUTTON_TEXT = "🔄 Play Again"
TELEGRAM_CAPTION_MAX_LENGTH = 1024
TELEGRAM_MESSAGE_MAX_LENGTH = 4096
CRITICAL_FAILURE_CHANCE = 0.05
CRITICAL_SUCCESS_CHANCE = 0.05
MAX_INT = 2147483647
EXCLUDED_USER_IDS = [6455867316, 6455867316, 1660481027, 1626698260, 1653222205, 1626673718, 2103796402]
BOT_MESSAGE_RETENION_IN_MINUTES = 5
negative_emojis = ["👎", "😢", "😭", "🤬", "🤡", "💩", "😫", "😩", "🥶", "🤨", "🧐", "🙃", "😒", "😠", "😣", "🗿"]
CREDIT_HISTORY_COLUMNS = ["timestamp", "user_id", "target_user_id", "credit_change", "action_type", "bet_type", "success", "metadata"]
COMMAND_ALIAS_MAP: dict[str, str] = {
    "guess_city": "guesscity",
    "guess_flag": "guessflag",
    "guess_capital": "guesscapital",
    "guess_top_countries": "guesstopcountries",
    "guess_top_cities": "guesstopcities",
    "topcities": "guesstopcities",
    "rewind": "recap",
    "relationshipgraph": "relgraph",
}
COMMAND_PARAMS_ALLOWLIST: frozenset[str] = frozenset(
    {
        "bet",
        "steal",
        "gift",
        "quiz",
        "guesscity",
        "guessperson",
        "guessflag",
        "guesscapital",
        "guesstopcountries",
        "guesstopcities",
        "wordle",
        "poker",
        "tournament",
        "cwel",
    }
)
TIMEZONE = "Europe/Warsaw"
SQLITE_IN_CHUNK_SIZE = 900
INCREMENTAL_RELOAD_THRESHOLD = 10_000
BACKFILL_TOPICS_BUFFER_DAYS = 1

TOURNAMENT_JOIN_TIMEOUT_SECONDS = 120
TOURNAMENT_BET_TIMEOUT_SECONDS = 60
TOURNAMENT_SPIN_DELAY_SECONDS = 5
TOURNAMENT_DEFAULT_ROUNDS = 5
TOURNAMENT_MAX_ROUNDS = 50
MIN_TOURNAMENT_PLAYERS = 2
MAX_POKER_PLAYERS = 8
POKER_TURN_TIMEOUT_SECONDS = 60
POKER_NEXT_HAND_DELAY_SECONDS = 10
POKER_STREET_REVEAL_DELAY_SECONDS = 2.5
POKER_ALL_IN_RUNOUT_DELAY_SECONDS = 3.0
POKER_BOT_ACTION_DELAY_SECONDS = 1.2
POKER_ACTION_LOG_DISPLAY_COUNT = 6
POKER_CHAT_MESSAGES_BEFORE_REPOST = 5
POKER_MAX_CONSECUTIVE_TIMEOUTS = 2
POKER_INITIAL_SB_RATIO = 0.025
POKER_INITIAL_BB_RATIO = 0.05
POKER_INITIAL_ANTE_RATIO = 0.0
POKER_BLIND_ESCALATION_FACTOR = 1.5
POKER_BLIND_ESCALATION_INTERVAL = 2
POKER_CALLBACK_PREFIX = "poker:"
TOURNAMENT_LOBBY_CALLBACK_PREFIX = "tourlobby:"
RECAP_CALLBACK_PREFIX = "recap:"
RECAP_CACHE_MAX_SIZE = 50
BETSTATS_CALLBACK_PREFIX = "betstats:"
BETSTATS_CACHE_MAX_SIZE = 50
ROULETTE_CALLBACK_PREFIX = "rl:"
ROULETTE_SESSION_TTL_SECONDS = 900
ROULETTE_SESSION_CACHE_MAX_SIZE = 256
POKER_BOT_NAMES = ("🤖 Ozjasz", "🤖 Boczek", "🤖 Bartosiak", "🤖 Wałęsa", "🤖 Ferdek", "🤖 Paździoch", "🤖 Tusk")

ROULETTE_NUMBERS = range(37)
ROULETTE_COLORS = [
    "green",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
    "black",
    "red",
]

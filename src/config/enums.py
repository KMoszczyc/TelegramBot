from enum import Enum, IntEnum

from src.models.events.random_event import RandomFailureEvent, RandomSuccessEvent


class PeriodFilterMode(Enum):
    TODAY = "today"
    SECOND = "second"
    MINUTE = "minute"
    HOUR = "hour"
    DAY = "day"
    YESTERDAY = "yesterday"
    WEEK = "week"
    WEEKS = "weeks"
    MONTH = "month"
    YEAR = "year"
    TOTAL = "total"
    DATE = "date"
    DATE_RANGE = "date_range"
    ERROR = "error"

    @classmethod
    def _missing_(cls, value):
        return PeriodFilterMode.ERROR


class DatetimeFormat(Enum):
    DATE = "%d-%m-%Y"
    HOUR = "%d-%m-%Y:%H"
    MINUTE = "%d-%m-%Y:%H:%M"
    SECOND = "%d-%m-%Y:%H:%M:%S"


class EmojiType(Enum):
    ALL = "all"
    POSITIVE = "positive"
    NEGATIVE = "negative"


class ArgType(Enum):
    USER = "user"
    USERS = "users"
    PERIOD = "period"
    TEXT = "text"
    TEXT_MULTISPACED = "text_multispaced"
    REGEX = "regex"
    NUMBER = "number"
    STRING = "string"
    OPTIONAL_STRING = "optional_string"
    POSITIVE_INT = "positive_int"
    CREDIT_AMOUNT = "credit_amount"
    NONE = "none"


class MessageType(Enum):
    TEXT = "text"
    MARKDOWN_TEXT = "markdown_text"
    GIF = "gif"
    VIDEO = "video"
    VIDEO_NOTE = "video_note"
    IMAGE = "image"
    AUDIO = "audio"
    VOICE = "voice"
    NONE = "none"


class ErrorMessage(str, Enum):
    NO_SUCH_PHRASE = "Nie ma takiej wypowiedzi :("
    NO_SUCH_HEADLINE = "Nie ma takiego nagłówka :("
    NO_SUCH_ITEM = "Nie ma takiego przedmiotu :("
    NO_SUCH_VERSE = "Nie ma takiego wersetu. Beduinom pustynnym weszło post-nut clarity po wyruchaniu kozy. :("
    NO_SUCH_EPISODE = "Nie ma takiego epizodu :("
    NO_DATA_FOR_PERIOD = "No data from that period, sorry :("
    TOO_MUCH_TEXT = "Too much text to display. Lower the number of messages."
    CWEL_NO_REPLY = "You have to reply to a message to cwel someone."
    CWEL_BOT = "You cannot cwel Ozjasz. Only Ozjasz can cwel you."
    CWEL_SELF = "You cannot cwel yourself."
    ROULETTE_NOT_ENOUGH_CREDITS = "You don't have enough credits for that bet, fuck off."
    ROULETTE_INVALID_BET = "Invalid bet type."


class NamedArgType(Enum):
    SHORT = "short"
    NORMAL = "normal"
    NONE = "none"


class ChartType(Enum):
    LINE = "line"
    BAR = "bar"
    MIXED = "mixed"


class ChartView(Enum):
    AUTO = "auto"
    STACKED = "stacked"
    GRID = "grid"
    LINE = "line"
    HEATMAP = "heatmap"


class MetricKind(Enum):
    COUNT = "count"
    RATIO = "ratio"


class HolyTextType(Enum):
    BIBLE = "bible"
    QURAN = "quran"


class SiglumType(Enum):
    FULL = "full"
    SHORT = "short"


class LuckyScoreType(Enum):
    VERY_UNLUCKY = "very unlucky"
    UNLUCKY = "unlucky"
    NEUTRAL = "neutral"
    LUCKY = "lucky"
    VERY_LUCKY = "very lucky"


class RouletteBetType(Enum):
    RED = "red"
    BLACK = "black"
    GREEN = "green"
    ODD = "odd"
    EVEN = "even"
    NONE = "none"
    HIGH = "high"
    LOW = "low"
    SINGLE_NUMBER = "single_number"
    DOZEN = "dozen"
    COLUMN = "column"
    MULTI = "multi"


class CreditActionType(Enum):
    GET = "get"
    BET = "bet"
    STEAL = "steal"
    QUIZ = "quiz"
    GIFT = "gift"
    TOURNAMENT = "tournament"


class TournamentType(Enum):
    ROULETTE = "roulette"
    POKER = "poker"


class TournamentState(Enum):
    JOINING = "joining"
    STARTING = "starting"
    BETTING = "betting"
    SPINNING = "spinning"
    ROUND_RESULT = "round_result"
    FINISHED = "finished"


class PokerStreet(Enum):
    PRE_FLOP = "Pre-Flop"
    FLOP = "Flop"
    TURN = "Turn"
    RIVER = "River"
    SHOWDOWN = "Showdown"


class PokerHandRank(IntEnum):
    HIGH_CARD = 1
    ONE_PAIR = 2
    TWO_PAIR = 3
    THREE_OF_A_KIND = 4
    STRAIGHT = 5
    FLUSH = 6
    FULL_HOUSE = 7
    FOUR_OF_A_KIND = 8
    STRAIGHT_FLUSH = 9
    ROYAL_FLUSH = 10


class PokerAction(Enum):
    FOLD = "fold"
    CHECK = "check"
    CALL = "call"
    RAISE = "raise"
    ALL_IN = "all_in"


class Table(Enum):
    USERS = "users"
    CHAT_HISTORY = "chat_history"
    CLEANED_CHAT_HISTORY = "cleaned_chat_history"
    CWEL = "cwel"
    CREDIT_HISTORY = "credit_history"
    COMMANDS_USAGE = "commands_usage"
    REACTIONS = "reactions"
    CREDITS = "credits"
    UPDATED_MESSAGE_IDS = "updated_message_ids"
    QUIZ_HISTORY = "quiz_history"
    TOPICS = "topics"
    QUIZ_RESULTS = "quiz_results"
    TOURNAMENT_RESULTS = "tournament_results"


class DBSaveMode(Enum):
    APPEND = "append"
    REPLACE = "replace"
    UPSERT = "upsert"
    FAIL = "fail"


class OCRStatus(str, Enum):
    PENDING = "pending"
    DONE = "done"
    MISSING = "missing"
    ERROR = "error"


# Events
STEAL_EVENTS = [
    RandomFailureEvent("A swarm of angry bees stole your credits mid-escape — half gone!", lambda amount: -amount // 2),
    RandomFailureEvent("The target turned into a dragon and breathed fire — you fled empty-handed!", lambda amount: -amount),
    RandomFailureEvent("Your shadow betrayed you and ate the credits — 75% vanished!", lambda amount: -(amount * 3 // 4)),
    RandomFailureEvent("Gravity reversed, credits floated away — quarter lost!", lambda amount: -amount // 4),
    RandomFailureEvent("Time looped, you stole from yourself — total paradox loss!", lambda amount: -amount),
    RandomSuccessEvent("You accidentally robbed a bank vault — bonus jackpot!", lambda amount: amount // 2),
    RandomSuccessEvent("The target's gold statue came to life and thanked you — extra gold!", lambda amount: amount),
    RandomSuccessEvent("You found a portal to a credit dimension — double reality!", lambda amount: amount * 2),
    RandomSuccessEvent("Aliens beamed down and upgraded your haul — triple cosmic bonus!", lambda amount: amount * 3),
    RandomSuccessEvent("Your evil twin helped — lucky twin credits!", lambda amount: amount // 3),
]

BET_EVENTS = [
    RandomFailureEvent("The roulette wheel turned into a black hole — sucked double losses!", lambda amount: -amount * 2),
    RandomFailureEvent("Your bet offended the casino ghost — table haunted you away!", lambda amount: -amount),
    RandomFailureEvent("The dealer was a vampire — drained your credits twice!", lambda amount: -amount * 2),
    RandomFailureEvent("Bad luck gremlin possessed you — lost all plus gremlin fee!", lambda amount: -amount - 50),
    RandomFailureEvent("The ball became sentient and rebelled — total anarchy wipeout!", lambda amount: -amount),
    RandomSuccessEvent("Lady Luck was actually a wizard — enchanted double winnings!", lambda amount: amount),
    RandomSuccessEvent("You summoned the jackpot demon — triple infernal payout!", lambda amount: amount * 3),
    RandomSuccessEvent("Stars formed a winning constellation — triple celestial bonus!", lambda amount: amount * 3),
    RandomSuccessEvent("Epic win? Nah, legendary streak — 5x mega bonus!", lambda amount: amount * 5),
    RandomSuccessEvent("Casino turned into a fairy tale — unbelievable 10x magic!", lambda amount: amount * 10),
]

QUIZ_EVENTS = [
    RandomFailureEvent("Distracted by a dancing squirrel — penalty for cuteness overload!", lambda: -10),
    RandomFailureEvent("Your brain turned into jelly — extra wobbly penalty!", lambda: -20),
    RandomFailureEvent("Wrong answer summoned a quiz troll — big oops penalty!", lambda: -30),
    RandomFailureEvent("Memory erased by time travelers — lost in history!", lambda: -15),
    RandomFailureEvent("Quiz apocalypse — severe cosmic fail penalty!", lambda: -50),
    RandomSuccessEvent("Your answer echoed through dimensions — bonus echo credits!", lambda: 15),
    RandomSuccessEvent("Quiz gods blessed you — divine knowledge payout!", lambda: 25),
    RandomSuccessEvent("Time froze for your brilliance — frozen time bonus!", lambda: 50),
    RandomSuccessEvent("You broke the quiz matrix — system crash payout!", lambda: 30),
    RandomSuccessEvent("Genius level: Expert — ultimate expert bonus!", lambda: 100),
]

from dataclasses import dataclass
from datetime import datetime

import pandera.pandas as pa
from pandera.engines import pandas_engine
from pydantic import BaseModel

from src.config.constants import TIMEZONE


class ChatMessageRow(BaseModel):
    """Per-row model for validating chat messages before DataFrame construction."""

    message_id: int
    timestamp: datetime
    user_id: int
    first_name: str | None
    last_name: str | None
    username: str | None
    text: str | None
    image_text: str | None = ""
    ocr_status: str | None = None
    reaction_emojis: list = []
    reaction_user_ids: list = []
    message_type: str
    thread_id: int | None = None


@dataclass
class CreditHistoryRow:
    """Per-row model for credit history entries."""

    timestamp: datetime
    user_id: int
    target_user_id: int | None
    credit_change: int
    action_type: str
    bet_type: str | None
    success: bool
    metadata: str | None = None

    def to_list(self) -> list:
        return [
            self.timestamp,
            self.user_id,
            self.target_user_id,
            self.credit_change,
            self.action_type,
            self.bet_type,
            self.success,
            self.metadata,
        ]


chat_history_schema = pa.DataFrameSchema(
    {
        "message_id": pa.Column(int),  # int64
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),
        "user_id": pa.Column(int),  # object (string)
        "first_name": pa.Column(str, nullable=True),  # string
        "last_name": pa.Column(str, nullable=True),  # string
        "username": pa.Column(str, nullable=True),  # string
        "text": pa.Column(str, nullable=True),  # string
        "image_text": pa.Column(str, nullable=True),  # string (nullable)
        "ocr_status": pa.Column(str, nullable=True, required=False),  # string (nullable)
        "reaction_emojis": pa.Column(object, nullable=True),  # list (nullable)
        "reaction_user_ids": pa.Column(object, nullable=True),  # list (nullable)
        "message_type": pa.Column(str),  # string
        "thread_id": pa.Column("Int64", nullable=True, required=False, coerce=True),
    },
    name="chat_history",
)

# 1. Cleaned Chat History Schema
cleaned_chat_history_schema = pa.DataFrameSchema(
    {
        "message_id": pa.Column(int),  # int64
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),  # datetime64[ns]
        "user_id": pa.Column(int),  # string
        "final_username": pa.Column(str),  # string
        "text": pa.Column(str, nullable=True),  # string
        "image_text": pa.Column(str, nullable=True),
        "ocr_status": pa.Column(str, nullable=True, required=False),
        "reaction_emojis": pa.Column(object, nullable=True),  # list (nullable)
        "reaction_user_ids": pa.Column(object, nullable=True),  # list (nullable)
        "message_type": pa.Column(str),  # string
        "thread_id": pa.Column("Int64", nullable=True, required=False, coerce=True),
    },
    name="cleaned_chat_history",
)

# 2. Commands Usage Schema
commands_usage_schema = pa.DataFrameSchema(
    {
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),  # datetime64[ns]
        "user_id": pa.Column(int),  # string
        "command_name": pa.Column(str),  # string
        "params": pa.Column(str, nullable=True, required=False),
        "thread_id": pa.Column("Int64", nullable=True, required=False, coerce=True),
    },
    name="commands_usage",
)

# 3. Reactions Schema
reactions_schema = pa.DataFrameSchema(
    {
        "message_id": pa.Column(int),  # string
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),  # datetime64[ns]
        "reacted_to_username": pa.Column(str),  # string
        "reacting_username": pa.Column(str),  # string
        "text": pa.Column(str, nullable=True),  # string
        "emoji": pa.Column(str),  # string
    },
    name="reactions",
)

# 4. Users Schema
users_schema = pa.DataFrameSchema(
    {
        "first_name": pa.Column(str, nullable=True),  # string
        "last_name": pa.Column(str, nullable=True),  # string
        "username": pa.Column(str, nullable=True),  # string
        "final_username": pa.Column(str),  # string
        "nicknames": pa.Column(object, nullable=True),  # list (nullable)
    },
    index=pa.Index(int, name="user_id"),
    name="users",
)

# 5. Cwel schema
cwel_schema = pa.DataFrameSchema(
    {
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),  # datetime64[ns]
        "receiver_username": pa.Column(str),
        "giver_username": pa.Column(str),
        "reply_message_id": pa.Column(int),
        "value": pa.Column(int),  # string
    }
)

# 6. Credit History ['timestamp', 'user_id', 'robbed_user_id','credit_change', 'action_type', 'bet_type', 'success']
credit_history_schema = pa.DataFrameSchema(
    {
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),  # datetime64[ns]
        "user_id": pa.Column(int),
        "target_user_id": pa.Column(int),
        "credit_change": pa.Column(int),
        "action_type": pa.Column(str),
        "bet_type": pa.Column(str),
        "success": pa.Column(bool),
        "metadata": pa.Column(str, nullable=True, required=False),
    }
)

#  7. Trivia Schema
trivia_schema = pa.DataFrameSchema(
    {
        "quiz_id": pa.Column(int),
        "type": pa.Column(str),  # int64
        "difficulty": pa.Column(str),  # string
        "category": pa.Column(str),  # string boolean|multiple
        "question": pa.Column(str),  # string
        "answers": pa.Column(object),  # list
        "solution": pa.Column(str),  # abcd
        "correct_answer": pa.Column(str),  # string
    },
    name="trivia",
)

# 8. Topics Schema
topics_schema = pa.DataFrameSchema(
    {
        "thread_id": pa.Column(int),
        "title": pa.Column(str),
        "created_at": pa.Column(pandas_engine.DateTime(tz=TIMEZONE), nullable=True, required=False),
        "is_general": pa.Column(bool),
    },
    name="topics",
)

# 9. Quiz Results Schema
quiz_results_schema = pa.DataFrameSchema(
    {
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),
        "user_id": pa.Column(int),
        "quiz_type": pa.Column(str),
        "outcome": pa.Column(str),
        "difficulty": pa.Column(str, nullable=True),
        "tips_used": pa.Column(int),
        "attempts": pa.Column(int),
        "credit_change": pa.Column(int),
        "params": pa.Column(str, nullable=True, required=False),
        "thread_id": pa.Column("Int64", nullable=True, required=False, coerce=True),
    },
    name="quiz_results",
)

# 10. Tournament Results Schema
tournament_results_schema = pa.DataFrameSchema(
    {
        "tournament_id": pa.Column(str),
        "timestamp": pa.Column(pandas_engine.DateTime(tz=TIMEZONE)),
        "tournament_type": pa.Column(str),
        "user_id": pa.Column(int),
        "is_bot": pa.Column(bool),
        "place": pa.Column(int),
        "num_players": pa.Column(int),
        "num_humans": pa.Column(int),
        "buy_in": pa.Column(int),
        "payout": pa.Column(int),
        "net_profit": pa.Column(int),
        "rounds_played": pa.Column(int),
        "metadata": pa.Column(str, nullable=True, required=False),
        "thread_id": pa.Column("Int64", nullable=True, required=False, coerce=True),
    },
    name="tournament_results",
)

#
# chat_history_schema = {
#     'message_id': "int64",
#     'timestamp': "datetime64[ns]",
#     'user_id': "object",
#     'first_name': "string",
#     'last_name': "string",
#     'username': "string",
#     'text': "string",
#     'image_text': "string",
#     'reaction_emojis': "list",
#     'reaction_user_ids': "list",
#     'message_type': "string"
# }
#
# cleaned_chat_history_schema = {
#     'message_id': "int64",
#     'timestamp': "datetime64[ns]",
#     'user_id': "string",
#     'final_username': "string",
#     'text': "string",
#     'reaction_emojis': "list",
#     'reaction_user_ids': "list",
#     'message_type': "string"
# }
#
# commands_usage_schema = {
#     'timestamp': "datetime64[ns]",
#     'user_id': "string",
#     'command_name': "string"
# }
#
# reactions_schema = {
#     'message_id': "string",
#     'timestamp': "datetime64[ns]",
#     'reacted_to_username': "string",
#     'reacting_username': "string",
#     'text': "string",
#     'emoji': "string"
# }
#
# users_schema = {
#     'user_id': "string",
#     'first_name': "string",
#     'last_name': "string",
#     'username': "string",
#     'final_username': "string",
#     'nicknames': "list"
# }

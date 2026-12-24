-- =========================================================
-- SQLite schema for Telegram bot
-- =========================================================
-- Notes:
-- - All timestamps are stored as ISO-8601 TEXT
-- - Timezone: UTC (converted from Europe/Warsaw in app code)
-- - Lists are stored as JSON TEXT
-- - Designed for WAL mode and concurrent access
-- =========================================================

PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA synchronous=NORMAL;
PRAGMA temp_store=MEMORY;
-- ---------------------------------------------------------
-- 1. Chat History
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS chat_history (
    message_id INTEGER PRIMARY KEY,
    [timestamp] TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    first_name TEXT,
    last_name TEXT,
    username TEXT,
    text TEXT,
    image_text TEXT,
    ocr_status TEXT,
    reaction_emojis TEXT,        -- JSON array
    reaction_user_ids TEXT,      -- JSON array
    message_type TEXT NOT NULL,
    thread_id INTEGER
);

CREATE INDEX IF NOT EXISTS idx_chat_history_user_id
    ON chat_history(user_id);

CREATE INDEX IF NOT EXISTS idx_chat_history_timestamp
    ON chat_history([timestamp]);

CREATE INDEX IF NOT EXISTS idx_chat_history_ocr_status
    ON chat_history(message_type, ocr_status);

CREATE INDEX IF NOT EXISTS idx_chat_history_thread_id
    ON chat_history(thread_id);

-- ---------------------------------------------------------
-- 2. Cleaned Chat History
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS cleaned_chat_history (
    message_id INTEGER PRIMARY KEY,
    [timestamp] TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    final_username TEXT NOT NULL,
    text TEXT,
    image_text TEXT,
    ocr_status TEXT,
    reaction_emojis TEXT,        -- JSON array
    reaction_user_ids TEXT,      -- JSON array
    message_type TEXT NOT NULL,
    thread_id INTEGER
);

CREATE INDEX IF NOT EXISTS idx_cleaned_chat_user_id
    ON cleaned_chat_history(user_id);

CREATE INDEX IF NOT EXISTS idx_cleaned_chat_timestamp
    ON cleaned_chat_history([timestamp]);

CREATE INDEX IF NOT EXISTS idx_cleaned_chat_thread_id
    ON cleaned_chat_history(thread_id);

-- ---------------------------------------------------------
-- 3. Commands Usage
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS commands_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    [timestamp] TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    command_name TEXT NOT NULL,
    params TEXT,
    thread_id INTEGER,
    UNIQUE([timestamp], user_id, command_name)
);

CREATE INDEX IF NOT EXISTS idx_commands_usage_user_id
    ON commands_usage(user_id);

CREATE INDEX IF NOT EXISTS idx_commands_usage_timestamp
    ON commands_usage([timestamp]);

CREATE INDEX IF NOT EXISTS idx_commands_usage_thread_id
    ON commands_usage(thread_id);

-- ---------------------------------------------------------
-- 4. Reactions
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS reactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id INTEGER NOT NULL,
    [timestamp] TEXT NOT NULL,
    reacted_to_username TEXT NOT NULL,
    reacting_username TEXT NOT NULL,
    text TEXT,
    emoji TEXT NOT NULL,
    UNIQUE(message_id, reacted_to_username, reacting_username)
);

CREATE INDEX IF NOT EXISTS idx_reactions_message_id
    ON reactions(message_id);

CREATE INDEX IF NOT EXISTS idx_reactions_timestamp
    ON reactions([timestamp]);

-- ---------------------------------------------------------
-- 5. Users
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    first_name TEXT,
    last_name TEXT,
    username TEXT,
    final_username TEXT NOT NULL,
    nicknames TEXT              -- JSON array
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_final_username
    ON users(final_username);

-- ---------------------------------------------------------
-- 6. Cwel
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS cwel (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    [timestamp] TEXT NOT NULL,
    receiver_username TEXT NOT NULL,
    giver_username TEXT NOT NULL,
    reply_message_id INTEGER NOT NULL,
    [value] INTEGER NOT NULL,
    UNIQUE([timestamp], receiver_username, giver_username, reply_message_id)
);

CREATE INDEX IF NOT EXISTS idx_cwel_timestamp
    ON cwel(timestamp);

CREATE INDEX IF NOT EXISTS idx_cwel_receiver_username
    ON cwel(receiver_username);

-- ---------------------------------------------------------
-- 7. Credit History
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS credit_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    [timestamp] TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    target_user_id INTEGER,
    credit_change INTEGER NOT NULL,
    action_type TEXT NOT NULL,
    bet_type TEXT,
    success INTEGER NOT NULL,     -- 0 / 1
    metadata TEXT,                -- JSON object
    UNIQUE([timestamp], user_id, action_type)
);

CREATE INDEX IF NOT EXISTS idx_credit_history_user_id
    ON credit_history(user_id);

CREATE INDEX IF NOT EXISTS idx_credit_history_timestamp
    ON credit_history(timestamp);

-- ---------------------------------------------------------
-- 8. Credits
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS credits (
    user_id INTEGER PRIMARY KEY,
    credits INTEGER NOT NULL
);

-- ---------------------------------------------------------
-- 9. Updated Message IDs (incremental update tracking)
-- ---------------------------------------------------------
-- Written by ChatETL after each run; read+cleared by the bot.
CREATE TABLE IF NOT EXISTS updated_message_ids (
    message_id INTEGER PRIMARY KEY
);

-- ---------------------------------------------------------
-- 10. Quiz History (per-user non-repeating shuffle bag)
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS quiz_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    quiz_type TEXT NOT NULL,
    item_key TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    UNIQUE(user_id, quiz_type, item_key)
);

CREATE INDEX IF NOT EXISTS idx_quiz_history_user_quiz
    ON quiz_history(user_id, quiz_type);

-- ---------------------------------------------------------
-- 11. Topics (Telegram forum threads)
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS topics (
    thread_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    created_at TEXT,
    is_general INTEGER NOT NULL DEFAULT 0
);

-- ---------------------------------------------------------
-- 12. Quiz Results
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS quiz_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    [timestamp] TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    quiz_type TEXT NOT NULL,
    outcome TEXT NOT NULL,
    difficulty TEXT,
    tips_used INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    credit_change INTEGER NOT NULL DEFAULT 0,
    params TEXT,                  -- JSON object
    thread_id INTEGER,
    UNIQUE([timestamp], user_id, quiz_type)
);

CREATE INDEX IF NOT EXISTS idx_quiz_results_user_id
    ON quiz_results(user_id);

CREATE INDEX IF NOT EXISTS idx_quiz_results_timestamp
    ON quiz_results([timestamp]);

CREATE INDEX IF NOT EXISTS idx_quiz_results_quiz_type
    ON quiz_results(quiz_type);

-- ---------------------------------------------------------
-- 13. Tournament Results
-- ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS tournament_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tournament_id TEXT NOT NULL,
    [timestamp] TEXT NOT NULL,
    tournament_type TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    is_bot INTEGER NOT NULL DEFAULT 0,
    place INTEGER NOT NULL,
    num_players INTEGER NOT NULL,
    num_humans INTEGER NOT NULL,
    buy_in INTEGER NOT NULL,
    payout INTEGER NOT NULL,
    net_profit INTEGER NOT NULL,
    rounds_played INTEGER NOT NULL DEFAULT 0,
    metadata TEXT,                -- JSON object
    thread_id INTEGER,
    UNIQUE(tournament_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_tournament_results_user_id
    ON tournament_results(user_id);

CREATE INDEX IF NOT EXISTS idx_tournament_results_timestamp
    ON tournament_results([timestamp]);

CREATE INDEX IF NOT EXISTS idx_tournament_results_type
    ON tournament_results(tournament_type);

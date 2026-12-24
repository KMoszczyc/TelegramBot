import json
from functools import wraps

import pandas as pd
from telegram import Update
from telegram.ext import ContextTypes

from src.config.constants import COMMAND_ALIAS_MAP, COMMAND_PARAMS_ALLOWLIST, TIMEZONE
from src.config.enums import DBSaveMode, Table
from src.models.data.command_args import CommandArgs
from src.stats.utils import filter_by_time_df, get_dt_now

COMMANDS_USAGE_COLUMNS = ["timestamp", "user_id", "command_name", "params", "thread_id"]


def canonicalize_command_name(command_name: str) -> str:
    """Normalize a command name by stripping leading '/', lowercasing, and resolving aliases."""
    cleaned = command_name.strip().lstrip("/").lower()
    return COMMAND_ALIAS_MAP.get(cleaned, cleaned)


def serialize_command_params(command_name: str, args: list[str] | None) -> str | None:
    """Serialize allowlisted command arguments as JSON, or return None if not tracked or empty."""
    canonical = canonicalize_command_name(command_name)
    if canonical not in COMMAND_PARAMS_ALLOWLIST or not args:
        return None
    return json.dumps({"args": [str(a) for a in args]}, ensure_ascii=False)


class CommandLogger:
    def __init__(self, bot_state, db):
        self.bot_state = bot_state
        self.db = db
        self.commands: list[str] = []
        self.command_usage_df = self.load_data()

    def count_command(self, command_name: str):
        """Decorator to log command executions, timestamps, allowlisted params, and thread_id."""
        canonical_name = canonicalize_command_name(command_name)

        def decorator(func):
            @wraps(func)
            async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
                result = await func(update, context, *args, **kwargs)

                user_id = update.effective_user.id
                timestamp = get_dt_now()
                thread_id = update.message.message_thread_id if update.message is not None else None
                params = serialize_command_params(canonical_name, getattr(context, "args", None))

                new_entry = pd.DataFrame(
                    [
                        {
                            "timestamp": timestamp,
                            "user_id": user_id,
                            "command_name": canonical_name,
                            "params": params,
                            "thread_id": thread_id,
                        }
                    ]
                )
                new_entry["timestamp"] = pd.to_datetime(new_entry["timestamp"], format="ISO8601", utc=True).dt.tz_convert(TIMEZONE)
                new_entry["thread_id"] = pd.to_numeric(new_entry["thread_id"], errors="coerce").astype("Int64")

                self.db.save_dataframe(new_entry, Table.COMMANDS_USAGE, DBSaveMode.APPEND)
                if self.command_usage_df.empty:
                    self.command_usage_df = new_entry.copy()
                else:
                    self.command_usage_df = pd.concat([self.command_usage_df, new_entry], ignore_index=True)
                if canonical_name not in self.commands:
                    self.commands.append(canonical_name)
                return result

            return wrapper

        return decorator

    def load_data(self) -> pd.DataFrame:
        commands_usage_df = self.db.load_table(Table.COMMANDS_USAGE)
        if commands_usage_df is None or commands_usage_df.empty:
            commands_usage_df = pd.DataFrame(columns=COMMANDS_USAGE_COLUMNS)
            commands_usage_df["timestamp"] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
            commands_usage_df["thread_id"] = pd.Series(dtype="Int64")
            self.commands = []
            return commands_usage_df

        for col in ("params", "thread_id"):
            if col not in commands_usage_df.columns:
                commands_usage_df[col] = None

        commands_usage_df["timestamp"] = pd.to_datetime(commands_usage_df["timestamp"], format="ISO8601", utc=True).dt.tz_convert(TIMEZONE)
        commands_usage_df["thread_id"] = pd.to_numeric(commands_usage_df["thread_id"], errors="coerce").astype("Int64")
        self.commands = [canonicalize_command_name(c) for c in commands_usage_df["command_name"].dropna().unique().tolist()]
        self.commands = list(dict.fromkeys(self.commands))
        return commands_usage_df

    def preprocess_data(self, users_df, command_args: CommandArgs) -> pd.DataFrame:
        filtered_df = self.command_usage_df.copy().reset_index(drop=True)
        if filtered_df.empty:
            filtered_df["username"] = pd.Series(dtype="object")
            return filtered_df

        filtered_df["command_name"] = filtered_df["command_name"].map(canonicalize_command_name)
        users_lookup = users_df[["final_username"]].copy()
        merged = filtered_df.merge(users_lookup, left_on="user_id", right_index=True, how="left")
        filtered_df["username"] = merged["final_username"].to_numpy()
        filtered_df["timestamp"] = pd.to_datetime(filtered_df["timestamp"], format="ISO8601", utc=True).dt.tz_convert(TIMEZONE)
        filtered_df = filter_by_time_df(filtered_df, command_args)

        selected_users = command_args.selected_users
        if isinstance(selected_users, list) and selected_users:
            filtered_df = filtered_df[filtered_df["username"].isin(selected_users)]

        if "command" in command_args.named_args and command_args.named_args["command"]:
            target_command = canonicalize_command_name(command_args.named_args["command"])
            filtered_df = filtered_df[filtered_df["command_name"] == target_command]
        return filtered_df

    def parse_command(self, command: str) -> tuple[bool, str]:
        if command is None:
            return False, ""

        canonical = canonicalize_command_name(command)
        if canonical in self.get_commands():
            return True, canonical
        return False, f"Command {command} does not exist."

    def get_commands(self) -> list[str]:
        if self.command_usage_df.empty:
            return []
        canonical_names = [canonicalize_command_name(c) for c in self.command_usage_df["command_name"].dropna().unique().tolist()]
        return list(dict.fromkeys(canonical_names))

from datetime import datetime
from functools import wraps

import pandas as pd
from telegram import Update
from telegram.ext import ContextTypes

from src.config.constants import TIMEZONE
from src.config.enums import DBSaveMode, Table
from src.models.data.command_args import CommandArgs
from src.stats.utils import filter_by_time_df


class CommandLogger:
    def __init__(self, bot_state, db):
        self.bot_state = bot_state
        self.db = db
        self.command_usage_df = self.load_data()
        self.commands = []

    def count_command(self, command_name):
        """Decorator to log command executions and timestamps."""

        def decorator(func):
            @wraps(func)
            async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
                result = await func(update, context, *args, **kwargs)

                user_id = update.effective_user.id
                timestamp = datetime.now()
                new_entry = pd.DataFrame([{"timestamp": timestamp, "user_id": user_id, "command_name": command_name}])
                new_entry["timestamp"] = pd.to_datetime(new_entry["timestamp"], utc=True).dt.tz_convert(TIMEZONE)

                # self.command_usage_df = pd.concat([self.command_usage_df, new_entry], ignore_index=True)
                # save_df(self.command_usage_df, COMMANDS_USAGE_PATH)
                self.db.save_dataframe(new_entry, Table.COMMANDS_USAGE, DBSaveMode.APPEND)
                return result

            return wrapper

        return decorator

    def load_data(self):
        commands_usage_df = self.db.load_table(Table.COMMANDS_USAGE)
        if commands_usage_df is None:
            commands_usage_df = pd.DataFrame(columns=["timestamp", "user_id", "command_name"])

        commands_usage_df["timestamp"] = pd.to_datetime(commands_usage_df["timestamp"], utc=True).dt.tz_convert(TIMEZONE)
        self.commands = commands_usage_df["command_name"].unique().tolist()
        return commands_usage_df

    def preprocess_data(self, users_df, command_args: CommandArgs):
        filtered_df = self.command_usage_df.copy()
        filtered_df["username"] = filtered_df.merge(users_df[["final_username"]], on="user_id", how="left")["final_username"]
        filtered_df = filter_by_time_df(filtered_df, command_args)
        filtered_df["timestamp"] = pd.to_datetime(filtered_df["timestamp"], utc=True).dt.tz_convert(TIMEZONE)

        selected_users = command_args.selected_users
        if isinstance(selected_users, list) and selected_users:
            filtered_df = filtered_df[filtered_df["username"].isin(selected_users)]

        if "command" in command_args.named_args and command_args.named_args["command"]:
            filtered_df = filtered_df[filtered_df["command_name"] == command_args.named_args["command"]]
        return filtered_df

    def parse_command(self, command: str) -> tuple[bool, str]:
        if command is None:
            return False, ""

        if command in self.commands:
            return True, command
        return False, f"Command {command} does not exist."

    def get_commands(self) -> list:
        return self.command_usage_df["command_name"].unique().tolist()

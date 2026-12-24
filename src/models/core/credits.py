import json
import random

import pandas as pd

import src.core.utils as core_utils
import src.stats.utils as stats_utils
from src.config.constants import CREDIT_HISTORY_COLUMNS
from src.config.enums import CreditActionType, DBSaveMode, LuckyScoreType, RouletteBetType, Table
from src.core.credit_amount import CreditAmount
from src.models.data.command_args import CommandArgs
from src.models.data.schemas import CreditHistoryRow


class Credits:
    def __init__(self, db):
        self.db = db
        self.credits = core_utils.df_to_dict(self.db.load_table(Table.CREDITS), "user_id", "credits", int)
        self.credit_history_df = self.db.load_table(Table.CREDIT_HISTORY)

    def save_credits(self, new_entry):
        credits_df = pd.DataFrame(self.credits.items(), columns=["user_id", "credits"])
        self.db.save_dataframe(credits_df, Table.CREDITS, DBSaveMode.REPLACE)
        self.db.save_dataframe(new_entry, Table.CREDIT_HISTORY, DBSaveMode.APPEND)

    def get_daily_credits(self, user_id):
        lucky_score_type, _ = core_utils.are_you_lucky(user_id, with_args=False)
        match lucky_score_type:
            case LuckyScoreType.VERY_UNLUCKY:
                new_credits = 5000
            case LuckyScoreType.UNLUCKY:
                new_credits = 20000
            case LuckyScoreType.NEUTRAL:
                new_credits = 50000
            case LuckyScoreType.LUCKY:
                new_credits = 100000
            case LuckyScoreType.VERY_LUCKY:
                new_credits = 1000000
            case _:
                new_credits = 0
        self.credits[user_id] += new_credits
        self.update_credit_history(user_id, new_credits, CreditActionType.GET, None, True, None)
        message = (
            f"Your luck today is: *{lucky_score_type.value}*, StaraBaba gives you "
            f"*{CreditAmount.format_credit_amount(new_credits)} credits* today :). Now in total you have "
            f"*{CreditAmount.format_credit_amount(self.credits[user_id])} credits*."
        )

        return stats_utils.escape_special_characters(message)

    def update_credits(self, user_id, credit_change, action_type, bet_type=None, success=True, target_user_id=None, metadata=None):
        if self.credits[user_id] + credit_change < 0:
            return 0, False
        self.credits[user_id] += credit_change
        self.update_credit_history(user_id, credit_change, action_type, bet_type, success, target_user_id, metadata=metadata)

        return self.credits[user_id], True

    def show_credit_leaderboard(self, users_map) -> str:
        sorted_credits = sorted(self.credits.items(), key=lambda kv: kv[1], reverse=True)
        text = "``` Credit score leaderboard: \n"
        if sorted_credits:
            max_len_username = max(len(users_map[user_id]) for user_id, _ in sorted_credits)
            for i, (user_id, credit) in enumerate(sorted_credits):
                username = users_map[user_id]
                text += f"\n{i + 1}.".ljust(4) + f" {username}:".ljust(max_len_username + 5) + CreditAmount.format_credit_amount(credit)
        text += "```"
        return stats_utils.escape_special_characters(text)

    def update_credit_history(
        self,
        user_id: int,
        credit_change: int,
        action_type: CreditActionType | None,
        bet_type: RouletteBetType | None = None,
        success: bool | None = True,
        target_user_id=None,
        metadata: dict | None = None,
    ):
        if success is None:
            success = True
        bet_type = bet_type.value if bet_type is not None else None
        metadata_json = json.dumps(metadata, ensure_ascii=False) if metadata else None
        row = CreditHistoryRow(
            timestamp=stats_utils.get_dt_now(),
            user_id=user_id,
            target_user_id=target_user_id,
            credit_change=credit_change,
            action_type=action_type.value,
            bet_type=bet_type,
            success=success,
            metadata=metadata_json,
        )
        new_entry = pd.DataFrame(columns=CREDIT_HISTORY_COLUMNS, data=[row.to_list()])
        self.save_credits(new_entry)

    def preprocess_credit_history(self, command_args):
        self.credit_history_df = self.db.load_table(Table.CREDIT_HISTORY)
        filtered_credit_history_df = self.credit_history_df.copy(deep=True)
        filtered_credit_history_df = stats_utils.filter_by_time_df(filtered_credit_history_df, command_args, "timestamp")
        if command_args.user_id is not None:
            filtered_credit_history_df = filtered_credit_history_df[filtered_credit_history_df["user_id"] == command_args.user_id]

        return filtered_credit_history_df

    def show_top_bet_leaderboard(self, users_map, command_args: CommandArgs):
        filtered_credit_history_df = self.preprocess_credit_history(command_args)
        bet_history_df = filtered_credit_history_df[filtered_credit_history_df["action_type"] == CreditActionType.BET.value]
        bet_amounts = sorted(
            (
                (int(user_id), abs(int(credit_change)))
                for user_id, credit_change in zip(bet_history_df["user_id"], bet_history_df["credit_change"], strict=False)
            ),
            key=lambda item: item[1],
            reverse=True,
        )
        text = "``` TOP bet leaderboard: \n"
        max_len_username = core_utils.max_str_length_in_list(users_map.values())
        for i, (user_id, amount) in enumerate(bet_amounts[:10]):
            username = users_map[user_id]
            text += f"\n{i + 1}.".ljust(4) + f" {username}:".ljust(max_len_username + 5) + CreditAmount.format_credit_amount(amount)
        text += "```"
        return stats_utils.escape_special_characters(text)

    def show_steal_leaderboard(self, users_map, command_args: CommandArgs):
        filtered_credit_history_df = self.preprocess_credit_history(command_args)
        steal_history_df = filtered_credit_history_df.loc[
            (filtered_credit_history_df["action_type"] == CreditActionType.STEAL.value) & filtered_credit_history_df["success"].astype(bool)
        ]

        grouping_user_col = "target_user_id" if command_args.user_id else "user_id"
        steal_amounts: dict[int, int] = {}
        for user_id, credit_change in zip(steal_history_df[grouping_user_col], steal_history_df["credit_change"], strict=False):
            user_id = int(user_id)
            steal_amounts[user_id] = steal_amounts.get(user_id, 0) + abs(int(credit_change))
        sorted_steal_amounts = sorted(steal_amounts.items(), key=lambda item: item[1], reverse=True)

        if command_args.user_id:
            text = core_utils.generate_response_headline(command_args, label="``` People robbed", text_before_user="by")
        else:
            text = core_utils.generate_response_headline(command_args, label="``` Steal leaderboard")
        max_len_username = core_utils.max_str_length_in_list(users_map.values())
        for i, (user_id, amount) in enumerate(sorted_steal_amounts[:10]):
            username = users_map[user_id]
            text += f"\n{i + 1}.".ljust(4) + f" {username}:".ljust(max_len_username + 5) + CreditAmount.format_credit_amount(amount)
        text += "```"
        return stats_utils.escape_special_characters(text)

    def gift_credits(self, source_user_id, target_user_id, amount, users_map):
        if self.credits[source_user_id] - amount < 0:
            return "You don't have enough credits to gift this amount."

        self.credits[source_user_id] -= amount
        self.credits[target_user_id] += amount
        self.update_credit_history(source_user_id, amount, CreditActionType.GIFT, None, True, target_user_id)

        gifter_username = users_map[source_user_id]
        target_username = users_map[target_user_id]
        if amount > 1000:
            return f"{gifter_username} gifted *{CreditAmount.format_credit_amount(amount)} credits* to *{target_username}*! A HUUUGE gift!"
        elif amount > 300:
            return f"{gifter_username} gifted *{CreditAmount.format_credit_amount(amount)} credits* to *{target_username}*! A really nice gift."
        elif amount > 100:
            return f"{gifter_username} gifted *{CreditAmount.format_credit_amount(amount)} credits* to *{target_username}*! A decent gift, could be better though."
        elif amount > 20:
            return f"{gifter_username} gifted only *{CreditAmount.format_credit_amount(amount)} credits* to *{target_username}*. This much credits lie on the street in Berlin and nobody picks it up."
        else:
            return "A pathetic amount. You call that a gift? You should be ashamed of yourself."

    def give_credits_to_all(self, amount):
        for user_id in self.credits:
            self.update_credits(user_id, amount, CreditActionType.GIFT, None, True, None)
        return

    def steal_credits(self, user_id, target_user_id, amount, users_map) -> tuple[str, str]:
        robbed_username = users_map[target_user_id]

        p = self.calculate_steal_chance(target_user_id, amount)
        if random.random() < p:
            self.credits[user_id] += amount
            self.credits[target_user_id] -= amount
            self.update_credit_history(user_id, amount, CreditActionType.STEAL, None, True, target_user_id)
            return f"You've *successfully* stolen {CreditAmount.format_credit_amount(amount)} credits from *{robbed_username}*!!", True
        else:
            self.update_credit_history(user_id, amount, CreditActionType.STEAL, None, False, target_user_id)
            return f"You've *failed* to steal {CreditAmount.format_credit_amount(amount)} credits from *{robbed_username}*.", False

    def validate_steal(self, target_user_id, amount, users_map):
        robbed_username = users_map[target_user_id]
        if self.credits[target_user_id] == 0:
            return False, f"*{robbed_username}* doesn't have any credits left."

        if amount > self.credits[target_user_id]:
            return False, f"*{robbed_username}* doesn't have that much credits. Steal less!"

        return True, ""

    def calculate_steal_chance(self, target_user_id, amount):
        target_credits = self.credits[target_user_id]
        return core_utils.calculate_skewed_probability(amount, target_credits)

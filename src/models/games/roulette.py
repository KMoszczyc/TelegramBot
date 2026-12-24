import random

import pandas as pd

from src.config.constants import ROULETTE_COLORS, ROULETTE_NUMBERS
from src.config.enums import CreditActionType, ErrorMessage, RouletteBetType
from src.core.credit_amount import CreditAmount

pd.options.mode.chained_assignment = None
pd.set_option("display.max_columns", None)
pd.set_option("display.max_rows", None)
pd.set_option("display.width", 1000)


class Roulette:
    def __init__(self, credits_obj):
        self.all_numbers = ROULETTE_NUMBERS
        self.roulette_colors = ROULETTE_COLORS
        self.credits = credits_obj
        self.last_roll: tuple[int, str] | None = None

    def play(
        self,
        user_id,
        bet_size,
        bet_type_arg: str,
        *,
        all_in: bool = False,
        record_history: bool = True,
    ) -> tuple[int, str, bool]:
        self.last_roll = None
        if user_id not in self.credits.credits or self.credits.credits[user_id] < bet_size:
            return 0, ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS, False

        bet_type = self.parse_bet(bet_type_arg)
        if bet_type == RouletteBetType.NONE:
            return 0, ErrorMessage.ROULETTE_INVALID_BET, False

        message = ""
        success = False
        credit_change = 0
        match bet_type:
            case RouletteBetType.RED | RouletteBetType.BLACK | RouletteBetType.GREEN:
                credit_change, message, success = self.play_red_black(
                    user_id, bet_size, bet_type, all_in=all_in, record_history=record_history
                )
            case RouletteBetType.ODD | RouletteBetType.EVEN:
                credit_change, message, success = self.play_odd_even(
                    user_id, bet_size, bet_type, all_in=all_in, record_history=record_history
                )
            case RouletteBetType.HIGH | RouletteBetType.LOW:
                credit_change, message, success = self.play_high_low(
                    user_id, bet_size, bet_type, all_in=all_in, record_history=record_history
                )
            case RouletteBetType.NONE | _:
                credit_change, message, success = "Invalid bet type.", False
        return credit_change, message, success

    def play_red_black(
        self,
        user_id,
        bet_size,
        bet_type,
        *,
        all_in: bool = False,
        record_history: bool = True,
    ) -> tuple[int, str, bool]:
        n = random.choice(self.all_numbers)
        result = RouletteBetType(self.roulette_colors[n])

        rule = bet_type == result
        special_rule = bet_type == result and result == RouletteBetType.GREEN
        return self.apply_bet(
            n, result, user_id, bet_size, rule, bet_type, special_rule, payout_multiplier=35, all_in=all_in, record_history=record_history
        )

    def play_odd_even(
        self,
        user_id,
        bet_size,
        bet_type,
        *,
        all_in: bool = False,
        record_history: bool = True,
    ) -> tuple[int, str, bool]:
        n = random.choice(self.all_numbers)
        is_even = n % 2 == 0
        result = RouletteBetType.EVEN if is_even else RouletteBetType.ODD
        winning_rule = bet_type == result and n != 0
        return self.apply_bet(n, result, user_id, bet_size, winning_rule, bet_type, all_in=all_in, record_history=record_history)

    def play_high_low(
        self,
        user_id,
        bet_size,
        bet_type,
        *,
        all_in: bool = False,
        record_history: bool = True,
    ) -> tuple[int, str, bool]:
        n = random.choice(self.all_numbers)
        result = RouletteBetType.HIGH if n > 18 else RouletteBetType.LOW
        if n == 0:
            result = RouletteBetType.NONE
        winning_rule = bet_type == result
        return self.apply_bet(n, result, user_id, bet_size, winning_rule, bet_type, all_in=all_in, record_history=record_history)

    def apply_bet(
        self,
        n,
        result,
        user_id,
        bet_size,
        winning_rule,
        bet_type,
        special_rule=False,
        payout_multiplier=1,
        *,
        all_in: bool = False,
        record_history: bool = True,
    ) -> tuple[int, str, bool]:
        if special_rule:
            credit_change = bet_size * payout_multiplier
            message = (
                f"The ball fell on *{n}*, which is *{result.value}*. Congrats! You won "
                f"*{CreditAmount.format_credit_amount(credit_change)} credits* 🔥"
            )
        elif winning_rule:
            credit_change = bet_size
            message = (
                f"The ball fell on *{n}*, which is *{result.value}*. Congrats! You won "
                f"*{CreditAmount.format_credit_amount(bet_size)} credits* 🔥"
            )
        else:
            credit_change = -bet_size
            message = (
                f"The ball fell on *{n}*, which is *{result.value}*. You lose your "
                f"*{CreditAmount.format_credit_amount(bet_size)} credits* 🖕"
            )

        self.credits.credits[user_id] += credit_change
        self.last_roll = (n, result.value)
        if record_history:
            metadata = {"bet_size": bet_size, "all_in": all_in, "rolled_number": n, "rolled_result": result.value}
            self.credits.update_credit_history(user_id, credit_change, CreditActionType.BET, bet_type, winning_rule, metadata=metadata)
        success = credit_change > 0
        return credit_change, message, success

    def apply_critical_event(
        self,
        user_id: int,
        base_credit_change: int,
        success: bool,
        event,
    ) -> tuple[int, str]:
        """Apply a critical success/failure event to the user's wallet, clamping losses at 0.

        Returns (applied_credit_change, formatted_suffix_message).
        """
        event_amount = base_credit_change if success else abs(base_credit_change)
        effect = event.apply_effect(amount=event_amount)
        delta = int(effect.credit_change)

        current_balance = self.credits.credits.get(user_id, 0)
        if delta < 0 and current_balance + delta < 0:
            delta = -current_balance

        self.credits.credits[user_id] = current_balance + delta
        label = "Critical Success!" if success else "Critical Failure!"
        return delta, f"\n\n**{label}** {effect.message}"

    def record_bet_history(
        self,
        user_id: int,
        bet_type_arg: str,
        bet_size: int,
        base_credit_change: int,
        success: bool,
        *,
        all_in: bool = False,
        critical_event: str | None = None,
        critical_change: int = 0,
    ) -> int:
        """Write a single combined credit_history row for a completed bet."""
        bet_type = self.parse_bet(bet_type_arg)
        total_credit_change = base_credit_change + critical_change
        metadata: dict = {"bet_size": bet_size, "all_in": all_in}
        if self.last_roll is not None:
            metadata["rolled_number"], metadata["rolled_result"] = self.last_roll
        if critical_event is not None:
            metadata["event"] = critical_event
            metadata["base_change"] = base_credit_change
            metadata["critical_change"] = critical_change

        self.credits.update_credit_history(
            user_id,
            total_credit_change,
            CreditActionType.BET,
            bet_type,
            success,
            metadata=metadata,
        )
        return total_credit_change

    def parse_bet(self, bet_type_arg: str) -> RouletteBetType:
        exists = bet_type_arg in [bet_type.value for bet_type in list(RouletteBetType)]
        return RouletteBetType(bet_type_arg) if exists else RouletteBetType.NONE

import asyncio
import contextlib
import logging
import os

import telegram
from telegram import Update
from telegram.ext import ContextTypes

import src.core.utils as core_utils
import src.stats.utils as stats_utils
from src.commands.quiz_commands import QuizCommands
from src.commands.tournament_commands import TournamentCommands
from src.config.assets import Assets
from src.config.constants import (
    CRITICAL_FAILURE_CHANCE,
    CRITICAL_SUCCESS_CHANCE,
)
from src.config.enums import (
    BET_EVENTS,
    STEAL_EVENTS,
    ArgType,
    CreditActionType,
    MessageType,
    Table,
)
from src.core.command_logger import CommandLogger
from src.core.credit_amount import CreditAmount, CreditAmountAll
from src.core.job_persistance import JobPersistance
from src.models.core.bot_state import BotState
from src.models.core.credits import Credits
from src.models.data import bet_stats
from src.models.data.command_args import CommandArgs
from src.models.db.db import DB
from src.models.events.event_manager import EventManager
from src.models.games.roulette import Roulette
from src.stats import charts

log = logging.getLogger(__name__)


class CreditCommands(QuizCommands, TournamentCommands):
    """Handles credit-based gambling, theft, gifting, and leaderboard operations.

    Inherits from QuizCommands and TournamentCommands to maintain unified command
    compatibility across bot configurations and legacy test suites.
    """

    def __init__(
        self,
        command_logger: CommandLogger,
        job_persistance: JobPersistance,
        bot_state: BotState,
        credits: Credits,
        db: DB,
        assets: Assets,
    ):
        self.command_logger = command_logger
        self.job_persistance = job_persistance
        self.bot_state = bot_state
        self.credits = credits
        self.db = db
        self.assets = assets
        self.users_df = self.db.load_table(Table.USERS)
        self.users_map = stats_utils.get_users_map(self.users_df)
        self.roulette = Roulette(self.credits)
        self.event_manager = EventManager()

        for event in STEAL_EVENTS:
            self.event_manager.add_event("steal", event)
        for event in BET_EVENTS:
            self.event_manager.add_event("bet", event)

        QuizCommands.__init__(self, command_logger, job_persistance, bot_state, credits, db, assets)
        TournamentCommands.__init__(self, command_logger, job_persistance, bot_state, credits, db, assets)

    async def cmd_get_credits(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.effective_user.id
        can_get_credits = self.bot_state.update_get_credits_limits(user_id)
        if not can_get_credits:
            message = stats_utils.escape_special_characters("You already got your credits today :)")
            await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)
            return

        message = self.credits.get_daily_credits(user_id)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_show_credit_leaderboard(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        message = self.credits.show_credit_leaderboard(self.users_map)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_show_top_bet_leaderboard(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(args=context.args, expected_args=[ArgType.USER, ArgType.PERIOD], optional=[True, True])
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        message = self.credits.show_top_bet_leaderboard(self.users_map, command_args)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_show_steal_leaderboard(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(args=context.args, expected_args=[ArgType.USER, ArgType.PERIOD], optional=[True, True])
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        message = self.credits.show_steal_leaderboard(self.users_map, command_args)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_bet(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.TEXT, ArgType.CREDIT_AMOUNT],
            optional=[False, False],
            allow_all_amount=True,
            max_string_length=1000,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        try:
            bet_size = CreditAmount.resolve_credit_amount(
                command_args.number,
                all_amount=self.credits.credits.get(update.effective_user.id, 0),
            )
        except ValueError as error:
            await core_utils.send_message(update, context, MessageType.TEXT, str(error))
            return

        bet_type_arg = command_args.string
        is_all_in = isinstance(command_args.number, CreditAmountAll)

        message = stats_utils.escape_special_characters("The roulette is spinning...")
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)
        await asyncio.sleep(5)

        base_credit_change, message, success = self.roulette.play(
            update.effective_user.id, bet_size, bet_type_arg, all_in=is_all_in, record_history=False
        )
        if base_credit_change != 0:
            critical_event = None
            critical_change = 0
            if success and core_utils.roll(CRITICAL_SUCCESS_CHANCE) and (event := self.event_manager.get_random_event("bet", "success")):
                critical_event = "critical_success"
                critical_change, suffix = self.roulette.apply_critical_event(update.effective_user.id, base_credit_change, True, event)
                message += suffix
            elif (
                not success
                and core_utils.roll(CRITICAL_FAILURE_CHANCE)
                and (event := self.event_manager.get_random_event("bet", "failure"))
            ):
                critical_event = "critical_failure"
                critical_change, suffix = self.roulette.apply_critical_event(update.effective_user.id, base_credit_change, False, event)
                message += suffix

            self.roulette.record_bet_history(
                update.effective_user.id,
                bet_type_arg,
                bet_size,
                base_credit_change,
                success,
                all_in=is_all_in,
                critical_event=critical_event,
                critical_change=critical_change,
            )

        message = stats_utils.escape_special_characters(message)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_steal_credits(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(args=context.args, expected_args=[ArgType.USER, ArgType.CREDIT_AMOUNT], allow_all_amount=False)
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        try:
            amount = CreditAmount.resolve_credit_amount(command_args.number)
        except ValueError as error:
            await core_utils.send_message(update, context, MessageType.TEXT, str(error))
            return

        user_id = update.effective_user.id
        if user_id == command_args.user_id:
            message = "You want to steal from yourself? lol xd"
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        can_steal = self.bot_state.update_steal_credits_limits(user_id)
        if not can_steal:
            message = stats_utils.escape_special_characters("You have reached your daily steal quota, no more thieving today :(")
            await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)
            return

        success, message = self.credits.validate_steal(target_user_id=command_args.user_id, amount=amount, users_map=self.users_map)
        if not success:
            await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)
            return

        p = self.credits.calculate_steal_chance(target_user_id=command_args.user_id, amount=amount)
        robbed_username = self.users_map[command_args.user_id]
        waiting_message = stats_utils.escape_special_characters(
            f"Attempting to steal *{CreditAmount.format_credit_amount(amount)}* credits from *{robbed_username}* [*{p * 100:.1f}%* chance].."
        )
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, waiting_message)
        await asyncio.sleep(5)

        message, success = self.credits.steal_credits(
            user_id=user_id, target_user_id=command_args.user_id, amount=amount, users_map=self.users_map
        )
        if success and core_utils.roll(CRITICAL_SUCCESS_CHANCE) and (event := self.event_manager.get_random_event("steal", "success")):
            effect = event.apply_effect(amount=amount)
            self.credits.update_credits(user_id, effect.credit_change, CreditActionType.STEAL)
            message += f"\n\n**Critical Success!** {effect.message}"
        elif (
            not success and core_utils.roll(CRITICAL_FAILURE_CHANCE) and (event := self.event_manager.get_random_event("steal", "failure"))
        ):
            effect = event.apply_effect(amount=amount)
            self.credits.update_credits(user_id, effect.credit_change, CreditActionType.STEAL)
            message += f"\n\n**Critical Failure!** {effect.message}"

        message = stats_utils.escape_special_characters(message)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_gift_credits(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.USER, ArgType.CREDIT_AMOUNT],
            allow_all_amount=True,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        source_user_id = update.effective_user.id
        target_user_id = command_args.user_id
        if source_user_id == command_args.user_id:
            message = "You can't gift credits to yourself!"
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        try:
            amount = CreditAmount.resolve_credit_amount(
                command_args.number,
                all_amount=self.credits.credits.get(source_user_id, 0),
            )
        except ValueError as error:
            await core_utils.send_message(update, context, MessageType.TEXT, str(error))
            return

        result = self.credits.gift_credits(
            source_user_id=source_user_id, target_user_id=target_user_id, amount=amount, users_map=self.users_map
        )
        message = stats_utils.escape_special_characters(result)
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)

    async def cmd_steal_graph(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            available_named_args={"all_attempts": ArgType.NONE, "credits": ArgType.NONE},
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        filtered_credits_df = self.credits.credit_history_df[self.credits.credit_history_df["action_type"] == CreditActionType.STEAL.value]
        filtered_credits_df = stats_utils.filter_by_time_df(filtered_credits_df, command_args, "timestamp")
        if "all_attempts" not in command_args.named_args:
            filtered_credits_df = filtered_credits_df[filtered_credits_df["success"]]

        filtered_credits_df["robbing_username"] = filtered_credits_df["user_id"].apply(lambda x: self.users_map[x])
        filtered_credits_df["robbed_username"] = filtered_credits_df["target_user_id"].apply(lambda x: self.users_map[x])

        text = core_utils.generate_response_headline(command_args, label="Steal Graph")
        path = charts.create_bidirectional_relationship_graph(
            filtered_credits_df,
            "robbing_username",
            "robbed_username",
            "Steal Network",
        )
        current_message_type = MessageType.IMAGE
        await core_utils.send_message(update, context, current_message_type, text, path)

    async def cmd_bet_stats(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Show roulette betting stats with interactive [Stats] / [Chart] view toggling."""
        command_args = CommandArgs(
            args=context.args,
            expected_args=[ArgType.USER, ArgType.PERIOD],
            optional=[True, True],
            available_named_args={"chart": ArgType.NONE},
            available_named_args_aliases={"c": "chart"},
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        credit_history_df = self.credits.db.load_table(Table.CREDIT_HISTORY)
        self.credits.credit_history_df = credit_history_df
        commands_usage_df = self.command_logger.command_usage_df if self.command_logger is not None else None
        normalized_df = bet_stats.normalize_bet_history(credit_history_df, commands_usage_df)
        report = bet_stats.build_bet_stats_report(normalized_df, command_args)
        if report.total_bets == 0:
            await core_utils.send_message(update, context, MessageType.TEXT, "No bets found for the selected filters.")
            return

        headline = core_utils.generate_response_headline(command_args, label="Bet Stats").rstrip(":")
        initial_view = bet_stats.BetStatsView.CHART if "chart" in command_args.named_args else bet_stats.BetStatsView.STATS
        session = bet_stats.build_betstats_session(
            headline=headline,
            show_usernames=command_args.user_id is None,
            users_map=self.users_map,
            report=report,
            active_view=initial_view,
        )
        self.bot_state.save_betstats_session(session)
        await self._send_betstats_view(update, context, session, query=None)

    async def _send_betstats_view(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        session: bet_stats.BetStatsSession,
        query=None,
    ) -> None:
        """Render the active /betstats view (Rich HTML table or PNG chart) and update the message."""
        keyboard = bet_stats.build_betstats_keyboard(session)
        if session.active_view == bet_stats.BetStatsView.CHART:
            if not session.chart_path or not os.path.exists(session.chart_path):
                session.chart_path = charts.generate_betstats_chart(session.report, session.headline)
            caption = bet_stats.render_betstats_chart_caption(session)
            await core_utils.send_message(
                update,
                context,
                MessageType.IMAGE,
                caption,
                path=session.chart_path,
                reply_markup=keyboard,
                parse_mode=telegram.constants.ParseMode.HTML,
            )
            if query and query.message:
                with contextlib.suppress(telegram.error.TelegramError):
                    await query.message.delete()
            session.is_media_message = True
            return

        rich_html = bet_stats.render_betstats_rich_html(session)
        fallback_html = bet_stats.render_betstats_html(session)
        if query and query.message and not session.is_media_message:
            await core_utils.edit_rich_message(
                context,
                query.message.chat_id,
                query.message.message_id,
                rich_html,
                fallback_html,
                reply_markup=keyboard,
            )
            return

        await core_utils.send_rich_message(
            update,
            context,
            rich_html,
            fallback_html,
            reply_markup=keyboard,
        )
        if query and query.message:
            with contextlib.suppress(telegram.error.TelegramError):
                await query.message.delete()
        session.is_media_message = False

    async def btn_betstats_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle inline [Stats] / [Chart] tab callbacks for /betstats."""
        query = update.callback_query
        if not query:
            return

        parsed = bet_stats.parse_betstats_callback_data(query.data)
        if parsed is None:
            await query.answer()
            return

        session_id, target_view = parsed
        session = self.bot_state.get_betstats_session(session_id)
        if session is None:
            await query.answer("This bet stats view has expired. Run /betstats again.")
            return

        if session.active_view == target_view:
            await query.answer()
            return

        session.active_view = target_view
        await self._send_betstats_view(update, context, session, query=query)
        await query.answer()

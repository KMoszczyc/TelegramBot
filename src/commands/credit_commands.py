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
    ErrorMessage,
    MessageType,
    Table,
    TournamentState,
)
from src.core.command_logger import CommandLogger
from src.core.credit_amount import CreditAmount
from src.core.job_persistance import JobPersistance
from src.models.core.bot_state import BotState
from src.models.core.credits import Credits
from src.models.data import bet_stats
from src.models.data.command_args import CommandArgs
from src.models.db.db import DB
from src.models.events.event_manager import EventManager
from src.models.games.roulette import (
    Roulette,
    RoulettePlacement,
    RouletteSession,
    RouletteSessionPhase,
    build_roulette_keyboard,
    parse_bet_invocation,
    parse_roulette_callback_data,
    render_roulette_result_html,
    render_roulette_slip_html,
    render_roulette_spinning_html,
)
from src.models.tournaments.poker_tournament import PokerTournament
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
        self._roulette_locks: dict[int, asyncio.Lock] = {}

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

    def _get_roulette_lock(self, user_id: int) -> asyncio.Lock:
        if not hasattr(self, "_roulette_locks"):
            self._roulette_locks = {}
        lock = self._roulette_locks.get(user_id)
        if lock is None:
            lock = asyncio.Lock()
            self._roulette_locks[user_id] = lock
        return lock

    async def _close_previous_roulette_slip(self, context: ContextTypes.DEFAULT_TYPE, chat_id: int, user_id: int) -> None:
        previous = self.bot_state.close_active_roulette_session(chat_id, user_id)
        if previous is not None and previous.message_id is not None:
            with contextlib.suppress(telegram.error.TelegramError):
                await context.bot.edit_message_reply_markup(
                    chat_id=previous.chat_id,
                    message_id=previous.message_id,
                    reply_markup=None,
                )

    def _roll_multi_spin_critical(
        self,
        user_id: int,
        base_credit_change: int,
    ) -> tuple[str | None, int, tuple[str, str] | None]:
        """Roll once per spin for critical success/failure on net profit/loss (skip net 0)."""
        if base_credit_change == 0:
            return None, 0, None

        if base_credit_change > 0 and core_utils.roll(CRITICAL_SUCCESS_CHANCE):
            event = self.event_manager.get_random_event("bet", "success")
            if event is not None:
                delta, _ = self.roulette.apply_critical_event(user_id, base_credit_change, True, event)
                return "critical_success", delta, ("Critical Success!", event.message)
        elif base_credit_change < 0 and core_utils.roll(CRITICAL_FAILURE_CHANCE):
            event = self.event_manager.get_random_event("bet", "failure")
            if event is not None:
                delta, _ = self.roulette.apply_critical_event(user_id, base_credit_change, False, event)
                return "critical_failure", delta, ("Critical Failure!", event.message)
        return None, 0, None

    async def _execute_multi_spin_onto_message(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        session: RouletteSession,
        stakes: list[tuple[RoulettePlacement, int]],
        *,
        chat_id: int,
        message_id: int,
    ) -> None:
        """Execute a multi-placement spin, record 1 history row, and edit the target message."""
        spin_result = self.roulette.play_multi(session.user_id, stakes, record_history=False)
        if not spin_result.ok:
            session.phase = RouletteSessionPhase.CLOSED
            self.bot_state.save_roulette_session(session)
            with contextlib.suppress(telegram.error.TelegramError):
                await context.bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=message_id,
                    text=spin_result.error_message,
                    reply_markup=None,
                )
            return

        crit_event, crit_change, crit_text = self._roll_multi_spin_critical(
            session.user_id,
            spin_result.base_credit_change,
        )
        self.roulette.record_multi_bet_history(
            session.user_id,
            spin_result,
            critical_event=crit_event,
            critical_change=crit_change,
        )

        session.phase = RouletteSessionPhase.FINISHED
        session.last_stakes = list(stakes)
        session.message_id = message_id
        session.touch()
        self.bot_state.save_roulette_session(session)

        new_balance = self.credits.credits.get(session.user_id, 0)
        result_html = render_roulette_result_html(session.username, spin_result, new_balance, crit_text)
        keyboard = build_roulette_keyboard(session, new_balance)
        with contextlib.suppress(telegram.error.BadRequest):
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=result_html,
                parse_mode=telegram.constants.ParseMode.HTML,
                reply_markup=keyboard,
            )

    async def cmd_bet(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.effective_user.id
        balance = self.credits.credits.get(user_id, 0)
        invocation = parse_bet_invocation(list(context.args or []), balance)
        if invocation.error:
            await core_utils.send_message(update, context, MessageType.TEXT, invocation.error)
            return

        if invocation.kind == "open_slip":
            chat_id = update.effective_chat.id
            msg = update.message or update.effective_message
            thread_id = msg.message_thread_id if msg else None
            username = core_utils.get_username(update.effective_user.first_name, update.effective_user.last_name)
            await self._close_previous_roulette_slip(context, chat_id, user_id)

            session = RouletteSession.create(
                chat_id=chat_id,
                thread_id=thread_id,
                user_id=user_id,
                username=username,
                mode=invocation.mode,
                pool_amount=invocation.pool_amount,
                pool_is_all_in=invocation.pool_is_all_in,
            )
            slip_html = render_roulette_slip_html(session, balance)
            keyboard = build_roulette_keyboard(session, balance)
            sent_msg = await core_utils.send_message(
                update,
                context,
                MessageType.TEXT,
                slip_html,
                reply_markup=keyboard,
                parse_mode=telegram.constants.ParseMode.HTML,
            )
            if sent_msg is not None:
                session.message_id = sent_msg.message_id
            self.bot_state.save_roulette_session(session)
            return

        bet_size = invocation.bet_size
        bet_type_arg = invocation.raw_bet_type
        is_all_in = invocation.is_all_in

        message = stats_utils.escape_special_characters("The roulette is spinning...")
        await core_utils.send_message(update, context, MessageType.MARKDOWN_TEXT, message)
        await asyncio.sleep(5)

        base_credit_change, message, success = self.roulette.play(user_id, bet_size, bet_type_arg, all_in=is_all_in, record_history=False)
        if base_credit_change != 0:
            critical_event = None
            critical_change = 0
            if success and core_utils.roll(CRITICAL_SUCCESS_CHANCE) and (event := self.event_manager.get_random_event("bet", "success")):
                critical_event = "critical_success"
                critical_change, suffix = self.roulette.apply_critical_event(user_id, base_credit_change, True, event)
                message += suffix
            elif (
                not success
                and core_utils.roll(CRITICAL_FAILURE_CHANCE)
                and (event := self.event_manager.get_random_event("bet", "failure"))
            ):
                critical_event = "critical_failure"
                critical_change, suffix = self.roulette.apply_critical_event(user_id, base_credit_change, False, event)
                message += suffix

            self.roulette.record_bet_history(
                user_id,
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

    async def btn_roulette_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle inline button callbacks for interactive /bet roulette slips."""
        query = update.callback_query
        if not query:
            return

        parsed = parse_roulette_callback_data(query.data)
        if parsed is None:
            await query.answer()
            return

        session_id, action, payload = parsed
        session = self.bot_state.get_roulette_session(session_id)
        if session is None or session.phase == RouletteSessionPhase.CLOSED:
            with contextlib.suppress(telegram.error.TelegramError):
                await query.edit_message_reply_markup(reply_markup=None)
            await query.answer("This roulette slip has expired. Run /bet again.")
            return

        if query.from_user.id != session.user_id:
            await query.answer("This is not your roulette slip! Run /bet to open your own.")
            return

        async with self._get_roulette_lock(session.user_id):
            wallet_balance = self.credits.credits.get(session.user_id, 0)

            if action == "cancel" and session.phase == RouletteSessionPhase.BETTING:
                session.phase = RouletteSessionPhase.CLOSED
                self.bot_state.save_roulette_session(session)
                with contextlib.suppress(telegram.error.TelegramError):
                    await query.edit_message_text("❌ Roulette slip cancelled.", reply_markup=None)
                await query.answer()
                return

            if action in {"tab", "mode", "ch", "p", "undo", "clear"} and session.phase == RouletteSessionPhase.BETTING:
                changed, toast = session.handle_betting_action(action, payload, wallet_balance)
                session.touch()
                self.bot_state.save_roulette_session(session)
                if changed:
                    slip_html = render_roulette_slip_html(session, wallet_balance)
                    keyboard = build_roulette_keyboard(session, wallet_balance)
                    with contextlib.suppress(telegram.error.BadRequest):
                        await query.edit_message_text(
                            text=slip_html,
                            parse_mode=telegram.constants.ParseMode.HTML,
                            reply_markup=keyboard,
                        )
                await query.answer(toast)
                return

            if action == "spin" and session.phase == RouletteSessionPhase.BETTING:
                stakes = session.get_resolved_stakes(wallet_balance)
                if not stakes:
                    await query.answer("Select at least one bet placement first!", show_alert=True)
                    return
                total_staked = sum(amt for _, amt in stakes)
                if total_staked <= 0 or wallet_balance < total_staked:
                    await query.answer(ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value, show_alert=True)
                    return

                session.phase = RouletteSessionPhase.SPINNING
                session.last_stakes = list(stakes)
                session.touch()
                self.bot_state.save_roulette_session(session)
                await query.answer()

                with contextlib.suppress(telegram.error.BadRequest):
                    await query.edit_message_text(
                        text=render_roulette_spinning_html(session.username, stakes),
                        parse_mode=telegram.constants.ParseMode.HTML,
                        reply_markup=None,
                    )
                await asyncio.sleep(5)
                await self._execute_multi_spin_onto_message(
                    context,
                    session,
                    stakes,
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                )
                return

            if action == "rebet" and session.phase == RouletteSessionPhase.FINISHED:
                stakes = list(session.last_stakes)
                total_staked = sum(amt for _, amt in stakes)
                if not stakes or total_staked <= 0 or wallet_balance < total_staked:
                    await query.answer(ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value, show_alert=True)
                    return

                session.phase = RouletteSessionPhase.CLOSED
                self.bot_state.save_roulette_session(session)
                with contextlib.suppress(telegram.error.TelegramError):
                    await query.edit_message_reply_markup(reply_markup=None)
                await self._close_previous_roulette_slip(context, session.chat_id, session.user_id)
                await query.answer()

                new_session = session.clone_for_edit(wallet_balance)
                new_session.phase = RouletteSessionPhase.SPINNING
                new_session.last_stakes = stakes
                sent_msg = await context.bot.send_message(
                    chat_id=session.chat_id,
                    message_thread_id=session.thread_id,
                    text=render_roulette_spinning_html(new_session.username, stakes),
                    parse_mode=telegram.constants.ParseMode.HTML,
                )
                new_session.message_id = sent_msg.message_id
                self.bot_state.save_roulette_session(new_session)
                await asyncio.sleep(5)
                await self._execute_multi_spin_onto_message(
                    context,
                    new_session,
                    stakes,
                    chat_id=session.chat_id,
                    message_id=sent_msg.message_id,
                )
                return

            if action == "edit" and session.phase == RouletteSessionPhase.FINISHED:
                session.phase = RouletteSessionPhase.CLOSED
                self.bot_state.save_roulette_session(session)
                with contextlib.suppress(telegram.error.TelegramError):
                    await query.edit_message_reply_markup(reply_markup=None)
                await self._close_previous_roulette_slip(context, session.chat_id, session.user_id)
                await query.answer()

                new_session = session.clone_for_edit(wallet_balance)
                slip_html = render_roulette_slip_html(new_session, wallet_balance)
                keyboard = build_roulette_keyboard(new_session, wallet_balance)
                sent_msg = await context.bot.send_message(
                    chat_id=session.chat_id,
                    message_thread_id=session.thread_id,
                    text=slip_html,
                    parse_mode=telegram.constants.ParseMode.HTML,
                    reply_markup=keyboard,
                )
                new_session.message_id = sent_msg.message_id
                self.bot_state.save_roulette_session(new_session)
                return

        await query.answer()

    async def handle_roulette_custom_amount_message(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Capture direct replies or armed custom amount messages for an open /bet slip."""
        if not update.message or not update.message.text or not update.effective_user or not update.effective_chat:
            return

        chat_id = update.effective_chat.id
        user_id = update.effective_user.id
        raw_text = update.message.text.strip()
        is_direct_reply = False
        session: RouletteSession | None = None

        reply = update.message.reply_to_message
        if reply is not None:
            candidate = self.bot_state.get_roulette_session_by_message(chat_id, reply.message_id)
            if candidate is not None and candidate.user_id == user_id and candidate.phase == RouletteSessionPhase.BETTING:
                session = candidate
                is_direct_reply = True

        if session is None:
            active = self.bot_state.get_active_roulette_session(chat_id, user_id)
            if active is None or not active.awaiting_custom_amount or active.thread_id != update.message.message_thread_id:
                return

            active_tournaments = getattr(self, "active_tournaments", {})
            tournament = active_tournaments.get(chat_id)
            if (
                isinstance(tournament, PokerTournament)
                and tournament.is_active
                and tournament.state == TournamentState.BETTING
                and tournament.current_turn_user_id == user_id
                and tournament.thread_id == update.message.message_thread_id
            ):
                return

            if not raw_text.startswith("-") and raw_text != "0":
                try:
                    CreditAmount.parse_credit_amount(raw_text, allow_all=True)
                except ValueError:
                    return
            session = active

        async with self._get_roulette_lock(user_id):
            if session.phase != RouletteSessionPhase.BETTING:
                return
            wallet_balance = self.credits.credits.get(user_id, 0)
            ok, feedback = session.apply_custom_amount(raw_text, wallet_balance)
            if not ok:
                if is_direct_reply or raw_text.startswith("-") or raw_text == "0":
                    await core_utils.send_message(update, context, MessageType.TEXT, feedback)
                return

            session.touch()
            self.bot_state.save_roulette_session(session)
            if session.message_id is not None:
                slip_html = render_roulette_slip_html(session, wallet_balance)
                keyboard = build_roulette_keyboard(session, wallet_balance)
                with contextlib.suppress(telegram.error.BadRequest):
                    await context.bot.edit_message_text(
                        chat_id=chat_id,
                        message_id=session.message_id,
                        text=slip_html,
                        parse_mode=telegram.constants.ParseMode.HTML,
                        reply_markup=keyboard,
                    )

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

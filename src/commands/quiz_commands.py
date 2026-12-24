import asyncio
import contextlib
import copy
import logging
from typing import Any

import telegram
from telegram import InlineKeyboardButton, Update
from telegram.ext import ContextTypes

import src.commands.helpers.quiz_helpers as quiz_helpers
import src.core.utils as core_utils
import src.stats.utils as stats_utils
from src.config.assets import Assets
from src.config.constants import (
    CAPITAL_QUIZ_TIMEOUT_SECONDS,
    CITY_QUIZ_SUPER_TIP_OPTIONS,
    CITY_QUIZ_TIMEOUT_SECONDS,
    CRITICAL_FAILURE_CHANCE,
    FLAG_QUIZ_TIMEOUT_SECONDS,
    MAP_QUIZ_TIMEOUT_SECONDS,
    MIN_QUIZ_TIME_TO_ANSWER_SECONDS,
    TELEGRAM_CAPTION_MAX_LENGTH,
    TOP_CITIES_TIMEOUT_SECONDS,
    TOP_COUNTRIES_TIMEOUT_SECONDS,
    WORDLE_SURRENDER_CALLBACK_PREFIX,
    WORDLE_TIMEOUT_SECONDS,
    WORDLE_TIP_CALLBACK_PREFIX,
)
from src.config.enums import QUIZ_EVENTS, ArgType, CreditActionType, MessageType, Table
from src.core.command_logger import CommandLogger
from src.core.credit_amount import CreditAmount
from src.core.job_persistance import JobPersistance
from src.models.core.bot_state import BotState
from src.models.core.credits import Credits
from src.models.core.game_results import GameResultsLogger
from src.models.data.command_args import CommandArgs
from src.models.db.db import DB
from src.models.events.event_manager import EventManager
from src.models.quizzes import tip_message, top_cities_quiz, top_countries_quiz
from src.models.quizzes.base_top_list_quiz import GuessResult
from src.models.quizzes.capital_quiz import CapitalQuiz
from src.models.quizzes.city_map_renderer import render_post_solve_map
from src.models.quizzes.city_quiz import CityQuiz, generate_diagram, select_hint_cities
from src.models.quizzes.flag_quiz import FlagQuiz
from src.models.quizzes.map_quiz import MapQuiz
from src.models.quizzes.quiz_history import QuizHistorySelector
from src.models.quizzes.quiz_model import QuizModel
from src.models.quizzes.quiz_replay import (
    ReplayUpdateProxy,
    build_replay_keyboard,
    format_replay_command_name,
    parse_replay_callback_data,
)
from src.models.quizzes.top_cities_quiz import TopCitiesGame
from src.models.quizzes.top_countries_quiz import TopCountriesGame
from src.models.quizzes.wordle_game import DATASET_NAMES, WordleDatasetLoader, WordleGame
from src.models.quizzes.wordle_presenter import WordlePresenter
from src.models.quizzes.wordle_renderer import render_wordle_board

log = logging.getLogger(__name__)


class QuizCommands:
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
        self.game_results = GameResultsLogger(db)
        self.assets = assets
        self.users_df = self.db.load_table(Table.USERS)
        self.users_map = stats_utils.get_users_map(self.users_df)
        if not hasattr(self, "event_manager"):
            self.event_manager = EventManager()

        for event in QUIZ_EVENTS:
            self.event_manager.add_event("quiz", event)

    def _quiz_selector(self, user_id: int) -> QuizHistorySelector:
        return QuizHistorySelector(self.db, user_id)

    async def _remove_tip_button(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict):
        await quiz_helpers.remove_tip_button(context, cached_quiz)

    async def _update_quiz_message(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, text: str, reply_markup):
        await quiz_helpers.update_quiz_message(context, cached_quiz, text, reply_markup)

    async def _show_tip(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        cached_quiz: dict,
        user_id: int,
        quiz_class,
        quiz_instance,
        tip_line: str,
        fallback_reply_to: int | None = None,
    ):
        await quiz_helpers.show_quiz_tip(
            context, cached_quiz, user_id, quiz_class, quiz_instance, tip_line, fallback_reply_to=fallback_reply_to
        )

    def _has_active_guess_quiz(self, user_id: int) -> bool:
        """Check if *user_id* currently has an active guess quiz session."""
        has_method = getattr(self.bot_state, "has_active_guess_quiz", None)
        if callable(has_method) and not hasattr(has_method, "assert_called"):
            return bool(has_method(user_id))
        return (
            user_id in getattr(self.bot_state, "map_quiz_cache", {})
            or user_id in getattr(self.bot_state, "flag_quiz_cache", {})
            or user_id in getattr(self.bot_state, "capital_quiz_cache", {})
            or user_id in getattr(self.bot_state, "top_countries_quiz_cache", {})
            or user_id in getattr(self.bot_state, "top_cities_quiz_cache", {})
            or user_id in getattr(self.bot_state, "city_quiz_cache", {})
            or user_id in getattr(self.bot_state, "wordle_cache", {})
        )

    def _find_active_guess_quiz(self, user_id: int):
        """Return the (cache, quiz class) pair holding *user_id*'s active quiz, or None."""
        find_method = getattr(self.bot_state, "find_active_guess_quiz", None)
        if callable(find_method) and not hasattr(find_method, "assert_called"):
            return find_method(user_id)
        for cache_dict, quiz_class in (
            (getattr(self.bot_state, "map_quiz_cache", {}), MapQuiz),
            (getattr(self.bot_state, "flag_quiz_cache", {}), FlagQuiz),
            (getattr(self.bot_state, "capital_quiz_cache", {}), CapitalQuiz),
            (getattr(self.bot_state, "city_quiz_cache", {}), CityQuiz),
        ):
            if user_id in cache_dict:
                return cache_dict, quiz_class
        return None

    def _set_quiz_replay_args(self, user_id: int, quiz_type: str, args: list[str] | None = None) -> None:
        set_method = getattr(self.bot_state, "set_quiz_replay_args", None)
        if callable(set_method) and not hasattr(set_method, "assert_called"):
            set_method(user_id, quiz_type, args)
            return
        self.bot_state.quiz_replay_cache.setdefault(user_id, {})[quiz_type] = list(args) if args else []

    def _get_quiz_replay_args(self, user_id: int, quiz_type: str) -> list[str]:
        get_method = getattr(self.bot_state, "get_quiz_replay_args", None)
        if callable(get_method) and not hasattr(get_method, "assert_called"):
            return list(get_method(user_id, quiz_type))
        return list(self.bot_state.quiz_replay_cache.get(user_id, {}).get(quiz_type, []))

    async def cmd_quiz(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args, available_named_args={"category": ArgType.STRING, "type": ArgType.STRING, "difficulty": ArgType.STRING}
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        self._set_quiz_replay_args(user_id, "quiz", context.args)

        filtered_quiz_df = copy.deepcopy(self.assets.quiz_df)
        if "category" in command_args.named_args:
            filtered_quiz_df = filtered_quiz_df[filtered_quiz_df["category"].str.contains(command_args.named_args["category"], case=False)]
        if "difficulty" in command_args.named_args:
            filtered_quiz_df = filtered_quiz_df[filtered_quiz_df["difficulty"].str.contains(command_args.named_args["difficulty"])]
        if "type" in command_args.named_args:
            filtered_quiz_df = filtered_quiz_df[filtered_quiz_df["type"].str.contains(command_args.named_args["type"])]

        if filtered_quiz_df.empty:
            message = "No questions in database with these parameters. :["
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        random_quiz_id = self._quiz_selector(user_id).pick_item("quiz", filtered_quiz_df["quiz_id"].tolist(), str)

        random_quiz = filtered_quiz_df[filtered_quiz_df["quiz_id"] == random_quiz_id].iloc[0]
        buttons = []
        for answer in random_quiz["answers"]:
            buttons.append(InlineKeyboardButton(answer, callback_data=answer))

        buttons = [buttons] if random_quiz["type"] == "boolean" else [[buttons[0], buttons[1]], [buttons[2], buttons[3]]]
        reply_markup = telegram.InlineKeyboardMarkup(buttons)
        message = stats_utils.escape_special_characters(
            f"*[{random_quiz['category']}, {random_quiz['difficulty']}]*\n\n{random_quiz['question']}"
        )
        reply = await update.message.reply_text(
            message,
            reply_markup=reply_markup,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            message_thread_id=update.message.message_thread_id,
        )

        seconds_to_answer = MIN_QUIZ_TIME_TO_ANSWER_SECONDS + len(random_quiz["question"].split())
        quiz = QuizModel(
            quiz_id=random_quiz_id,
            user_id=update.effective_user.id,
            question=random_quiz["question"],
            difficulty=random_quiz["difficulty"],
            type=random_quiz["type"],
            correct_answer=random_quiz["correct_answer"],
            display_answer=random_quiz["display_answer"],
            start_dt=core_utils.get_dt_now(),
            seconds_to_answer=seconds_to_answer,
        )
        self.bot_state.quiz_cache[reply.message_id] = quiz

    async def btn_quiz_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Parses the CallbackQuery and updates the message text."""
        query = update.callback_query
        cached_quiz = self.bot_state.quiz_cache[query.message.message_id]

        if query.from_user.id != cached_quiz.user_id:
            return
        await query.edit_message_reply_markup(reply_markup=None)

        time_elapsed = (core_utils.get_dt_now() - cached_quiz.start_dt).total_seconds()
        quiz_thread_id = query.message.message_thread_id if query.message is not None else None
        quiz_difficulty = getattr(cached_quiz, "difficulty", None)
        quiz_category = getattr(cached_quiz, "category", None)
        quiz_params = {"category": quiz_category} if quiz_category else None

        if time_elapsed > cached_quiz.seconds_to_answer:
            self.game_results.record_quiz_result(
                user_id=cached_quiz.user_id,
                quiz_type="trivia",
                outcome="timeout",
                difficulty=quiz_difficulty,
                attempts=1,
                credit_change=0,
                params=quiz_params,
                thread_id=quiz_thread_id,
            )
            message = stats_utils.escape_special_characters(
                f"Time's out! You've had *{int(cached_quiz.seconds_to_answer)}s* to answer, yet it took you *{time_elapsed:.2f}s*, lol."
            )
            await core_utils.send_message(
                update,
                context,
                MessageType.MARKDOWN_TEXT,
                message,
                reply_markup=build_replay_keyboard("quiz", cached_quiz.user_id),
            )
            return

        if cached_quiz.correct_answer != query.data:
            credit_penalty = cached_quiz.get_credit_penalty()
            user_credits, success = self.credits.update_credits(
                user_id=cached_quiz.user_id, credit_change=credit_penalty, action_type=CreditActionType.QUIZ
            )
            total_change = credit_penalty if success else 0
            message = (
                f"Answer: *{query.data}* is incorrect. The correct answer was *{cached_quiz.correct_answer}*. You lose *{CreditAmount.format_credit_amount(abs(credit_penalty))}* credits [*{CreditAmount.format_credit_amount(user_credits)}* left] :["
                if success
                else f"Answer: *{query.data}* is incorrect. The correct answer was *{cached_quiz.correct_answer}*, but because you're so poor you won't lose any credits for it :]"
            )
            if core_utils.roll(CRITICAL_FAILURE_CHANCE) and (event := self.event_manager.get_random_event("quiz", "failure")):
                effect = event.apply_effect(amount=credit_penalty)
                self.credits.update_credits(cached_quiz.user_id, effect.credit_change, CreditActionType.QUIZ)
                total_change += effect.credit_change
                message += f"\n\n**Critical Failure!** {effect.message}"
            self.game_results.record_quiz_result(
                user_id=cached_quiz.user_id,
                quiz_type="trivia",
                outcome="loss",
                difficulty=quiz_difficulty,
                attempts=1,
                credit_change=total_change,
                params=quiz_params,
                thread_id=quiz_thread_id,
            )
            message = stats_utils.escape_special_characters(message)
            await core_utils.send_message(
                update,
                context,
                MessageType.MARKDOWN_TEXT,
                message,
                reply_markup=build_replay_keyboard("quiz", cached_quiz.user_id),
            )
            return

        credit_payout = cached_quiz.get_credit_payout()
        user_credits, _ = self.credits.update_credits(
            user_id=cached_quiz.user_id, credit_change=credit_payout, action_type=CreditActionType.QUIZ
        )
        total_change = credit_payout
        message = f"Answer: *{query.data}* is correct! You receive *{CreditAmount.format_credit_amount(credit_payout)}* credits! [*{CreditAmount.format_credit_amount(user_credits)}* in total]"
        if core_utils.roll(CRITICAL_FAILURE_CHANCE) and (event := self.event_manager.get_random_event("quiz", "success")):
            effect = event.apply_effect(amount=credit_payout)
            self.credits.update_credits(cached_quiz.user_id, effect.credit_change, CreditActionType.QUIZ)
            total_change += effect.credit_change
            message += f"\n\n**Critical Success!** {effect.message}"

        self.game_results.record_quiz_result(
            user_id=cached_quiz.user_id,
            quiz_type="trivia",
            outcome="win",
            difficulty=quiz_difficulty,
            attempts=1,
            credit_change=total_change,
            params=quiz_params,
            thread_id=quiz_thread_id,
        )

        message = stats_utils.escape_special_characters(message)
        await core_utils.send_message(
            update,
            context,
            MessageType.MARKDOWN_TEXT,
            message,
            reply_markup=build_replay_keyboard("quiz", cached_quiz.user_id),
        )

    async def cmd_guess_person_on_a_map(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            available_named_args={"category": ArgType.STRING, "difficulty": ArgType.STRING, "extended_description": ArgType.NONE},
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        if self._has_active_guess_quiz(user_id):
            message = "You already have an active quiz! Answer it first or wait for the timeout."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        self._set_quiz_replay_args(user_id, "map", context.args)

        famous_people_trivia_df = copy.deepcopy(self.assets.famous_people_trivia_df)
        if "category" in command_args.named_args:
            filtered_df = famous_people_trivia_df[
                famous_people_trivia_df["category"].str.contains(command_args.named_args["category"], case=False)
            ]
        else:
            filtered_df = famous_people_trivia_df

        available_difficulties = []
        for diff, (start_idx, end_idx) in MapQuiz.DIFFICULTY_INDEX_RANGES.items():
            if not filtered_df[(filtered_df.index >= start_idx) & (filtered_df.index < end_idx)].empty:
                available_difficulties.append(diff)

        if not available_difficulties:
            if "category" in command_args.named_args:
                categories = sorted(famous_people_trivia_df["category"].dropna().unique().tolist())
                cats_str = ", ".join(categories)
                message = f"No persons found for the specified category.\nAvailable categories:\n{cats_str}"
            else:
                message = "No persons found."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        if "difficulty" in command_args.named_args:
            difficulty = command_args.named_args["difficulty"].lower()
            if difficulty not in MapQuiz.DIFFICULTY_INDEX_RANGES:
                message = f"Invalid difficulty. Available: {', '.join(MapQuiz.DIFFICULTY_INDEX_RANGES.keys())}"
                await core_utils.send_message(update, context, MessageType.TEXT, message)
                return
            if difficulty not in available_difficulties:
                message = "No persons found for the specified category and difficulty."
                await core_utils.send_message(update, context, MessageType.TEXT, message)
                return
            chosen_diff = difficulty
        else:
            import random

            chosen_diff = random.choice(available_difficulties)

        start_idx, end_idx = MapQuiz.DIFFICULTY_INDEX_RANGES[chosen_diff]
        filtered_df = filtered_df[(filtered_df.index >= start_idx) & (filtered_df.index < end_idx)]

        map_quiz = MapQuiz()
        image_path, person = map_quiz.guess_random_person_on_map(filtered_df, selector=self._quiz_selector(user_id))

        category_specified = "category" in command_args.named_args
        caption = map_quiz.build_quiz_prompt_text(person, chosen_diff, MAP_QUIZ_TIMEOUT_SECONDS, category_specified)
        total_tips = len(map_quiz.get_tips(person, continent_specified=category_specified))
        keyboard = tip_message.build_initial_tip_keyboard(MapQuiz, user_id, chosen_diff, category_specified, total_tips)
        escaped_caption = stats_utils.escape_special_characters(caption)

        try:
            sent = await update.message.reply_photo(
                photo=image_path,
                caption=escaped_caption,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                reply_markup=keyboard,
                message_thread_id=update.message.message_thread_id,
                read_timeout=60,
                write_timeout=60,
            )
        except (telegram.error.TimedOut, telegram.error.NetworkError) as e:
            log.warning(f"Network error/timeout while sending map quiz photo: {e}")
            raise

        self.bot_state.map_quiz_cache[user_id] = {
            "chat_id": update.effective_chat.id,
            "thread_id": update.message.message_thread_id,
            "person": person,
            "difficulty": chosen_diff,
            "category_specified": category_specified,
            "continent_specified": category_specified,
            "extended_description": "extended_description" in command_args.named_args,
            "tips_given": 0,
            "tip_lines": [],
            "message_id": sent.message_id,
            "has_photo": True,
            "base_text": caption,
            "job": context.job_queue.run_once(self.map_quiz_timeout, MAP_QUIZ_TIMEOUT_SECONDS, data=user_id),
        }

    async def map_quiz_timeout(self, context: ContextTypes.DEFAULT_TYPE):
        user_id = context.job.data
        if user_id in self.bot_state.map_quiz_cache:
            cached_quiz = self.bot_state.map_quiz_cache[user_id]
            chat_id = cached_quiz.get("chat_id")
            thread_id = cached_quiz.get("thread_id")
            person = cached_quiz.get("person")

            self.bot_state.map_quiz_cache.pop(user_id, None)
            await self._remove_tip_button(context, cached_quiz)

            if chat_id is not None and person is not None:
                self.game_results.record_quiz_result(
                    user_id=user_id,
                    quiz_type="map",
                    outcome="timeout",
                    difficulty=cached_quiz.get("difficulty"),
                    tips_used=cached_quiz.get("tips_given", 0),
                    attempts=0,
                    credit_change=0,
                    thread_id=thread_id,
                )
                quiz_instance = MapQuiz()
                extended = cached_quiz.get("extended_description", False)
                message = stats_utils.escape_special_characters(quiz_instance.format_timeout_message(person, extended=extended))
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=message,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    message_thread_id=thread_id,
                    reply_markup=build_replay_keyboard("map", user_id),
                )

    async def handle_map_quiz_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not update.message or not update.message.text:
            return

        user_id = update.effective_user.id
        if user_id not in self.bot_state.map_quiz_cache:
            log.debug(f"handle_map_quiz_answer: user {user_id} not in cache")
            return

        cached_quiz = self.bot_state.map_quiz_cache[user_id]
        if update.message.message_thread_id != cached_quiz["thread_id"]:
            log.info(
                f"handle_map_quiz_answer: thread_id mismatch. Msg: {update.message.message_thread_id}, Cache: {cached_quiz['thread_id']}"
            )
            return

        person = cached_quiz["person"]
        valid_answers = MapQuiz().get_valid_answers(person)
        user_answer = update.message.text.lower().strip()
        extended = cached_quiz.get("extended_description", False)
        log.info(f"handle_map_quiz_answer: answer={user_answer}, extended={extended}, valid={valid_answers}")

        if user_answer == "!tip":
            tip_line = tip_message.reveal_next_tip(cached_quiz, MapQuiz(), MapQuiz, person)
            if tip_line is None:
                await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    reply_to_message_id=update.message.message_id,
                    text=stats_utils.escape_special_characters("No more tips available for this person!"),
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    message_thread_id=update.message.message_thread_id,
                )
            else:
                await self._show_tip(
                    context, cached_quiz, user_id, MapQuiz, MapQuiz(), tip_line, fallback_reply_to=update.message.message_id
                )
            return

        cached_quiz["job"].schedule_removal()
        self.bot_state.map_quiz_cache.pop(user_id, None)
        await self._remove_tip_button(context, cached_quiz)

        quiz_instance = MapQuiz()
        is_correct = MapQuiz.is_answer_correct(user_answer, valid_answers)

        if is_correct:
            reward, _ = MapQuiz.get_reward(
                cached_quiz.get("difficulty", "crazy"), cached_quiz.get("category_specified", False), cached_quiz.get("tips_given", 0)
            )

            user_credits, _ = self.credits.update_credits(user_id=user_id, credit_change=reward, action_type=CreditActionType.QUIZ)
            message = quiz_instance.format_correct_message(person, reward, total_credits=user_credits, extended=extended)
            credit_change = reward
            outcome = "win"
        else:
            message = quiz_instance.format_wrong_message(person, extended=extended)
            credit_change = 0
            outcome = "loss"

        self.game_results.record_quiz_result(
            user_id=user_id,
            quiz_type="map",
            outcome=outcome,
            difficulty=cached_quiz.get("difficulty"),
            tips_used=cached_quiz.get("tips_given", 0),
            attempts=1,
            credit_change=credit_change,
            thread_id=update.message.message_thread_id,
        )

        message = stats_utils.escape_special_characters(message)
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            reply_to_message_id=update.message.message_id,
            text=message,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            message_thread_id=update.message.message_thread_id,
            reply_markup=build_replay_keyboard("map", user_id),
        )

    async def _cmd_guess_country_generic(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        quiz_class,
        cache_dict: dict,
        timeout_seconds: int,
        timeout_callback,
        title: str,
    ):
        command_args = CommandArgs(
            args=context.args,
            available_named_args={"continent": ArgType.STRING, "difficulty": ArgType.STRING},
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        if self._has_active_guess_quiz(user_id):
            message = "You already have an active quiz! Answer it first or wait for the timeout."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        self._set_quiz_replay_args(user_id, quiz_class.QUIZ_TYPE, context.args)

        continent_specified = "continent" in command_args.named_args
        if continent_specified:
            raw_continent = command_args.named_args["continent"]
            countries_df = self.assets.countries.get_countries(continent=raw_continent)
        else:
            countries_df = self.assets.countries.df

        if countries_df.empty:
            if continent_specified:
                continents = sorted(self.assets.countries.df["continent"].dropna().unique().tolist())
                conts_str = ", ".join(continents)
                message = f"No countries found for the specified continent.\nAvailable continents:\n{conts_str}"
            else:
                message = "No countries found."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        available_difficulties = [
            diff for diff in ["easy", "medium", "hard", "crazy"] if not countries_df[countries_df["difficulty"] == diff].empty
        ]
        if not available_difficulties:
            message = "No countries found."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        if "difficulty" in command_args.named_args:
            difficulty = command_args.named_args["difficulty"].lower()
            if difficulty not in ["easy", "medium", "hard", "crazy"]:
                message = "Invalid difficulty. Available: easy, medium, hard, crazy"
                await core_utils.send_message(update, context, MessageType.TEXT, message)
                return
            if difficulty not in available_difficulties:
                message = "No countries found for the specified continent and difficulty."
                await core_utils.send_message(update, context, MessageType.TEXT, message)
                return
            filtered_countries = countries_df[countries_df["difficulty"] == difficulty]
            country = self.assets.countries.pop_random_country(
                filtered_df=filtered_countries,
                selector=self._quiz_selector(user_id),
                quiz_type=quiz_class.QUIZ_TYPE,
            )
            chosen_diff = difficulty
        else:
            filter_df = countries_df if continent_specified else None
            country = self.assets.countries.pop_random_country(
                filtered_df=filter_df,
                selector=self._quiz_selector(user_id),
                quiz_type=quiz_class.QUIZ_TYPE,
            )
            chosen_diff = country["difficulty"]

        quiz_instance = quiz_class()
        image_path = quiz_instance.get_image_path(country)

        base_text = quiz_instance.build_quiz_prompt_text(country, chosen_diff, timeout_seconds, continent_specified, title=title)
        total_tips = len(quiz_instance.get_tips(country, continent_specified=continent_specified))
        keyboard = tip_message.build_initial_tip_keyboard(quiz_class, user_id, chosen_diff, continent_specified, total_tips)
        escaped_text = stats_utils.escape_special_characters(base_text)

        try:
            if image_path:
                sent = await update.message.reply_photo(
                    photo=image_path,
                    caption=escaped_text,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    reply_markup=keyboard,
                    message_thread_id=update.message.message_thread_id,
                    read_timeout=60,
                    write_timeout=60,
                )
            else:
                sent = await update.message.reply_text(
                    text=escaped_text,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    reply_markup=keyboard,
                    message_thread_id=update.message.message_thread_id,
                    read_timeout=60,
                    write_timeout=60,
                )
        except (telegram.error.TimedOut, telegram.error.NetworkError) as e:
            log.warning(f"Network error/timeout while sending {title} quiz: {e}")
            raise

        cache_dict[user_id] = {
            "chat_id": update.effective_chat.id,
            "thread_id": update.message.message_thread_id,
            "country": country,
            "difficulty": chosen_diff,
            "continent_specified": continent_specified,
            "tips_given": 0,
            "tip_lines": [],
            "message_id": sent.message_id,
            "has_photo": bool(image_path),
            "base_text": base_text,
            "job": context.job_queue.run_once(timeout_callback, timeout_seconds, data=user_id),
        }

    async def btn_quiz_tip_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle a press of the tip button attached to a flag/capital/person/city quiz message."""
        query = update.callback_query
        owner_id = tip_message.parse_tip_callback_data(query.data)
        if owner_id is None or query.from_user.id != owner_id:
            await query.answer("This isn't your quiz!")
            return

        active_quiz = self._find_active_guess_quiz(owner_id)
        if active_quiz is None or active_quiz[0][owner_id].get("message_id") != query.message.message_id:
            await query.answer("This quiz is already over.")
            return

        cache_dict, quiz_class = active_quiz
        cached_quiz = cache_dict[owner_id]
        quiz_instance = quiz_class()

        if quiz_class == CityQuiz:
            await self._city_quiz_give_tip(update, context, cached_quiz, owner_id, cached_quiz["city"], quiz_instance)
            return

        item = cached_quiz.get("country") or cached_quiz.get("person") or cached_quiz.get("city")
        tip_line = tip_message.reveal_next_tip(cached_quiz, quiz_instance, quiz_class, item)
        if tip_line is None:
            await query.answer("No more tips available!")
            return

        await query.answer()
        await self._show_tip(context, cached_quiz, owner_id, quiz_class, quiz_instance, tip_line)

    async def btn_quiz_replay_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle a press of the Play Again button attached to a quiz answer message."""
        query = update.callback_query
        if not query:
            return

        parsed = parse_replay_callback_data(query.data)
        if not parsed:
            await query.answer()
            return

        quiz_type, owner_id = parsed
        caller_id = query.from_user.id if query.from_user else None
        if caller_id != owner_id:
            cmd_name = format_replay_command_name(quiz_type)
            await query.answer(f"Start your own quiz with /{cmd_name}!")
            return

        await query.answer()

        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except telegram.error.TelegramError as e:
            log.warning(f"Could not remove replay button: {e}")

        cached_args = self._get_quiz_replay_args(owner_id, quiz_type)
        context.args = list(cached_args)
        replay_update = ReplayUpdateProxy(update, query.message, query.from_user)

        try:
            match quiz_type:
                case "quiz":
                    await self.cmd_quiz(replay_update, context)
                case "map":
                    await self.cmd_guess_person_on_a_map(replay_update, context)
                case "flag":
                    await self.cmd_guess_flag(replay_update, context)
                case "capital":
                    await self.cmd_guess_capital(replay_update, context)
                case "topcountries":
                    await self.cmd_guess_top_countries(replay_update, context)
                case "topcities":
                    await self.cmd_guess_top_cities(replay_update, context)
                case "city":
                    await self.cmd_guess_city(replay_update, context)
                case "wordle":
                    await self.cmd_wordle(replay_update, context)
                case _:
                    log.error(f"Unknown quiz_type for replay: {quiz_type}")
        except (telegram.error.TimedOut, telegram.error.NetworkError) as e:
            log.warning(f"Replay failed due to timeout/network error for {quiz_type}: {e}")
            with contextlib.suppress(telegram.error.TelegramError):
                await query.edit_message_reply_markup(reply_markup=build_replay_keyboard(quiz_type, owner_id))
            with contextlib.suppress(telegram.error.TelegramError):
                await core_utils.send_message(
                    update, context, MessageType.TEXT, "Request timed out while starting the quiz. Please try again."
                )
        except Exception as e:
            log.error(f"Unexpected error during replay for {quiz_type}: {e}", exc_info=True)
            with contextlib.suppress(telegram.error.TelegramError):
                await query.edit_message_reply_markup(reply_markup=build_replay_keyboard(quiz_type, owner_id))
            with contextlib.suppress(telegram.error.TelegramError):
                await core_utils.send_message(
                    update, context, MessageType.TEXT, "An error occurred while starting the quiz. Please try again."
                )

    async def _guess_country_timeout_generic(self, context: ContextTypes.DEFAULT_TYPE, cache_dict: dict, quiz_class):
        user_id = context.job.data
        if user_id in cache_dict:
            cached_quiz = cache_dict[user_id]
            chat_id = cached_quiz.get("chat_id")
            thread_id = cached_quiz.get("thread_id")
            country = cached_quiz.get("country")

            cache_dict.pop(user_id, None)
            await self._remove_tip_button(context, cached_quiz)

            if chat_id is not None and country is not None:
                self.game_results.record_quiz_result(
                    user_id=user_id,
                    quiz_type=quiz_class.QUIZ_TYPE,
                    outcome="timeout",
                    difficulty=cached_quiz.get("difficulty"),
                    tips_used=cached_quiz.get("tips_given", 0),
                    attempts=0,
                    credit_change=0,
                    params={"continent_specified": bool(cached_quiz.get("continent_specified", False))},
                    thread_id=thread_id,
                )
                quiz_instance = quiz_class()
                message = stats_utils.escape_special_characters(quiz_instance.format_timeout_message(country))
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=message,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    message_thread_id=thread_id,
                    reply_markup=build_replay_keyboard(quiz_class.QUIZ_TYPE, user_id),
                )

    async def _handle_guess_country_answer_generic(self, update: Update, context: ContextTypes.DEFAULT_TYPE, cache_dict: dict, quiz_class):
        if not update.message or not update.message.text:
            return

        user_id = update.effective_user.id
        if user_id not in cache_dict:
            return

        cached_quiz = cache_dict[user_id]
        if update.message.message_thread_id != cached_quiz["thread_id"]:
            return

        country = cached_quiz["country"]
        quiz_instance = quiz_class()
        valid_answers = quiz_instance.get_valid_answers(country)
        user_answer = update.message.text.lower().strip()

        if user_answer == "!tip":
            tip_line = tip_message.reveal_next_tip(cached_quiz, quiz_instance, quiz_class, country)
            if tip_line is None:
                type_name = "flag" if quiz_class.QUIZ_TYPE == "flag" else "quiz"
                await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    reply_to_message_id=update.message.message_id,
                    text=stats_utils.escape_special_characters(f"No more tips available for this {type_name}!"),
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    message_thread_id=update.message.message_thread_id,
                )
            else:
                await self._show_tip(
                    context, cached_quiz, user_id, quiz_class, quiz_instance, tip_line, fallback_reply_to=update.message.message_id
                )
            return

        cached_quiz["job"].schedule_removal()
        cache_dict.pop(user_id, None)
        await self._remove_tip_button(context, cached_quiz)

        is_correct = quiz_class.is_answer_correct(user_answer, valid_answers)

        if is_correct:
            reward, _ = quiz_class.get_reward(
                cached_quiz.get("difficulty", "crazy"), cached_quiz.get("continent_specified", False), cached_quiz.get("tips_given", 0)
            )

            user_credits, _ = self.credits.update_credits(user_id=user_id, credit_change=reward, action_type=CreditActionType.QUIZ)
            message = quiz_instance.format_correct_message(country, reward, total_credits=user_credits)
            credit_change = reward
            outcome = "win"
        else:
            message = quiz_instance.format_wrong_message(country)
            credit_change = 0
            outcome = "loss"

        self.game_results.record_quiz_result(
            user_id=user_id,
            quiz_type=quiz_class.QUIZ_TYPE,
            outcome=outcome,
            difficulty=cached_quiz.get("difficulty"),
            tips_used=cached_quiz.get("tips_given", 0),
            attempts=1,
            credit_change=credit_change,
            params={"continent_specified": bool(cached_quiz.get("continent_specified", False))},
            thread_id=update.message.message_thread_id,
        )

        message = stats_utils.escape_special_characters(message)
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            reply_to_message_id=update.message.message_id,
            text=message,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            message_thread_id=update.message.message_thread_id,
            reply_markup=build_replay_keyboard(quiz_class.QUIZ_TYPE, user_id),
        )

    async def cmd_guess_flag(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._cmd_guess_country_generic(
            update, context, FlagQuiz, self.bot_state.flag_quiz_cache, FLAG_QUIZ_TIMEOUT_SECONDS, self.flag_quiz_timeout, "Flag"
        )

    async def flag_quiz_timeout(self, context: ContextTypes.DEFAULT_TYPE):
        await self._guess_country_timeout_generic(context, self.bot_state.flag_quiz_cache, FlagQuiz)

    async def handle_flag_quiz_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._handle_guess_country_answer_generic(update, context, self.bot_state.flag_quiz_cache, FlagQuiz)

    async def cmd_guess_capital(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._cmd_guess_country_generic(
            update,
            context,
            CapitalQuiz,
            self.bot_state.capital_quiz_cache,
            CAPITAL_QUIZ_TIMEOUT_SECONDS,
            self.capital_quiz_timeout,
            "Guess the Capital",
        )

    async def capital_quiz_timeout(self, context: ContextTypes.DEFAULT_TYPE):
        await self._guess_country_timeout_generic(context, self.bot_state.capital_quiz_cache, CapitalQuiz)

    async def handle_capital_quiz_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._handle_guess_country_answer_generic(update, context, self.bot_state.capital_quiz_cache, CapitalQuiz)

    # ── Top List Quiz Generic Lifecycle Helpers ───────────────────────────────

    async def _refresh_top_quiz_message(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        cached_quiz: dict,
        user_id: int,
        schedule_fn: Any,
    ) -> None:
        job = cached_quiz.get("job")
        if job:
            try:
                job.schedule_removal()
            except Exception as e:
                log.debug(f"Could not remove top quiz job: {e}")
        cached_quiz["job"] = schedule_fn(context, user_id)
        game = cached_quiz["game"]
        text = stats_utils.escape_special_characters(game.render())
        await quiz_helpers.update_quiz_message(context, cached_quiz, text, game.build_keyboard(user_id))

    async def _finish_top_quiz(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        cache_dict: dict,
        cached_quiz: dict,
        user_id: int,
        quiz_type: str,
    ) -> None:
        if cache_dict.pop(user_id, None) is None:
            return
        job = cached_quiz.get("job")
        if job:
            try:
                job.schedule_removal()
            except Exception as e:
                log.debug(f"Could not remove top quiz job: {e}")
        game = cached_quiz["game"]
        total_credits = None
        if game.reward > 0:
            total_credits, _ = self.credits.update_credits(user_id=user_id, credit_change=game.reward, action_type=CreditActionType.QUIZ)
        found_count = len(getattr(game, "guessed", set()))
        total_count = getattr(game, "limit", None) or getattr(game, "target_count", 0)
        tips_used = int(getattr(game, "tips_used", 0))
        attempts = found_count + int(getattr(game, "strikes", 0))
        is_complete = bool(total_count and found_count >= total_count)
        self.game_results.record_quiz_result(
            user_id=user_id,
            quiz_type=quiz_type,
            outcome="win" if is_complete else ("loss" if found_count == 0 else "timeout"),
            difficulty=getattr(game, "difficulty", None),
            tips_used=tips_used,
            attempts=attempts,
            credit_change=int(game.reward),
            params={"found": found_count, "total": total_count},
            thread_id=cached_quiz.get("thread_id"),
        )
        text = stats_utils.escape_special_characters(game.render(game.format_result_line(total_credits)))
        await quiz_helpers.update_quiz_message(context, cached_quiz, text, build_replay_keyboard(quiz_type, user_id))

    async def _top_quiz_timeout_generic(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        cache_dict: dict,
        finish_fn: Any,
    ) -> None:
        user_id = context.job.data
        cached_quiz = cache_dict.get(user_id)
        if cached_quiz is None:
            return
        cached_quiz["game"].timed_out = True
        await finish_fn(context, cached_quiz, user_id)

    async def _apply_top_quiz_tip_generic(
        self,
        context: ContextTypes.DEFAULT_TYPE,
        cached_quiz: dict,
        user_id: int,
        refresh_fn: Any,
    ) -> bool:
        if cached_quiz["game"].reveal_tip() is None:
            return False
        await refresh_fn(context, cached_quiz, user_id)
        return True

    async def _handle_top_quiz_answer_generic(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        cache_dict: dict,
        refresh_fn: Any,
        finish_fn: Any,
        apply_tip_fn: Any,
        log_tag: str,
    ) -> None:
        if not update.message or not update.message.text:
            return

        user_id = update.effective_user.id
        cached_quiz = cache_dict.get(user_id)
        if cached_quiz is None:
            return

        if update.effective_chat.id != cached_quiz["chat_id"]:
            return

        reply_to = getattr(update.message, "reply_to_message", None)
        is_reply = reply_to is not None and reply_to.message_id == cached_quiz["message_id"]

        cached_thread = cached_quiz.get("thread_id")
        msg_thread = update.message.message_thread_id
        if cached_thread != msg_thread:
            log.info(f"{log_tag}: thread mismatch. Msg: {msg_thread}, Cache: {cached_thread}")
            return

        text = update.message.text.strip()
        log.info(f"{log_tag}: user={user_id}, text={text!r}, is_reply={is_reply}")
        if text.lower() == "!tip":
            await quiz_helpers.delete_quiz_answer(update)
            await apply_tip_fn(context, cached_quiz, user_id)
            return

        game = cached_quiz["game"]
        results = game.submit_guesses(text)
        log.info(f"{log_tag}: results={results}")
        await quiz_helpers.delete_quiz_answer(update)
        if not results or all(r == GuessResult.DUPLICATE for r in results):
            return

        if game.is_over:
            await finish_fn(context, cached_quiz, user_id)
        else:
            await refresh_fn(context, cached_quiz, user_id)

    async def _btn_top_quiz_tip_callback_generic(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        parse_fn: Any,
        cache_dict: dict,
        apply_tip_fn: Any,
    ) -> None:
        query = update.callback_query
        owner_id = parse_fn(query.data)
        if owner_id is None or query.from_user.id != owner_id:
            await query.answer("This isn't your quiz!")
            return

        cached_quiz = cache_dict.get(owner_id)
        if cached_quiz is None or cached_quiz.get("message_id") != query.message.message_id:
            await query.answer("This quiz is already over.")
            return

        if not await apply_tip_fn(context, cached_quiz, owner_id):
            await query.answer("No more tips available!")
            return
        await query.answer()

    def _schedule_top_countries_timeout(self, context: ContextTypes.DEFAULT_TYPE, user_id: int):
        return context.job_queue.run_once(self.top_countries_timeout, TOP_COUNTRIES_TIMEOUT_SECONDS, data=user_id)

    async def _refresh_top_countries_message(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, user_id: int):
        await self._refresh_top_quiz_message(context, cached_quiz, user_id, self._schedule_top_countries_timeout)

    async def _finish_top_countries(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, user_id: int):
        await self._finish_top_quiz(context, self.bot_state.top_countries_quiz_cache, cached_quiz, user_id, top_countries_quiz.QUIZ_TYPE)

    async def cmd_guess_top_countries(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            available_named_args={"by": ArgType.STRING, "language": ArgType.STRING, "lang": ArgType.STRING},
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        if self._has_active_guess_quiz(user_id):
            message = "You already have an active quiz! Answer it first or wait for the timeout."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        metric = None
        if "by" in command_args.named_args:
            metric = top_countries_quiz.parse_metric(command_args.named_args["by"])
            if metric is None:
                await core_utils.send_message(update, context, MessageType.TEXT, "Invalid --by value. Available: population, area")
                return

        language = top_countries_quiz.Language.EN
        raw_lang = command_args.named_args.get("language") or command_args.named_args.get("lang")
        if raw_lang:
            language = top_countries_quiz.parse_language(raw_lang)
            if language is None:
                await core_utils.send_message(
                    update, context, MessageType.TEXT, "Invalid --language value. Available: en, pl (or english, polish)"
                )
                return

        self._set_quiz_replay_args(user_id, top_countries_quiz.QUIZ_TYPE, context.args)

        game = TopCountriesGame.create(
            self.assets.countries.df,
            metric=metric,
            language=language,
            selector=self._quiz_selector(user_id),
        )
        sent = await update.message.reply_text(
            text=stats_utils.escape_special_characters(game.render()),
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            reply_markup=game.build_keyboard(user_id),
            message_thread_id=update.message.message_thread_id,
        )

        sent_thread_id = getattr(sent, "message_thread_id", None)
        effective_thread_id = sent_thread_id if isinstance(sent_thread_id, int) else update.message.message_thread_id
        self.bot_state.top_countries_quiz_cache[user_id] = {
            "chat_id": update.effective_chat.id,
            "thread_id": effective_thread_id,
            "message_id": sent.message_id,
            "has_photo": False,
            "game": game,
            "job": self._schedule_top_countries_timeout(context, user_id),
        }

    async def top_countries_timeout(self, context: ContextTypes.DEFAULT_TYPE):
        await self._top_quiz_timeout_generic(context, self.bot_state.top_countries_quiz_cache, self._finish_top_countries)

    async def _apply_top_countries_tip(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, user_id: int) -> bool:
        return await self._apply_top_quiz_tip_generic(context, cached_quiz, user_id, self._refresh_top_countries_message)

    async def handle_top_countries_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._handle_top_quiz_answer_generic(
            update,
            context,
            self.bot_state.top_countries_quiz_cache,
            self._refresh_top_countries_message,
            self._finish_top_countries,
            self._apply_top_countries_tip,
            "handle_top_countries_answer",
        )

    async def btn_top_countries_tip_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle a press of the tip button attached to a top countries quiz message."""
        await self._btn_top_quiz_tip_callback_generic(
            update,
            context,
            top_countries_quiz.parse_tip_callback_data,
            self.bot_state.top_countries_quiz_cache,
            self._apply_top_countries_tip,
        )

    # ══════════════════════════════════════════════════════════════════════════
    # /guesstopcities — top cities quiz
    # ══════════════════════════════════════════════════════════════════════════

    def _schedule_top_cities_timeout(self, context: ContextTypes.DEFAULT_TYPE, user_id: int):
        return context.job_queue.run_once(self.top_cities_timeout, TOP_CITIES_TIMEOUT_SECONDS, data=user_id)

    async def _refresh_top_cities_message(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, user_id: int):
        await self._refresh_top_quiz_message(context, cached_quiz, user_id, self._schedule_top_cities_timeout)

    async def _finish_top_cities(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, user_id: int):
        await self._finish_top_quiz(context, self.bot_state.top_cities_quiz_cache, cached_quiz, user_id, top_cities_quiz.QUIZ_TYPE)

    async def cmd_guess_top_cities(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        command_args = CommandArgs(
            args=context.args,
            available_named_args={
                "continent": ArgType.STRING,
                "country": ArgType.STRING,
                "district": ArgType.OPTIONAL_STRING,
                "region": ArgType.OPTIONAL_STRING,
                "province": ArgType.OPTIONAL_STRING,
                "voivodeship": ArgType.OPTIONAL_STRING,
                "letter": ArgType.OPTIONAL_STRING,
                "scope": ArgType.STRING,
            },
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error != "":
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        if self._has_active_guess_quiz(user_id):
            message = "You already have an active quiz! Answer it first or wait for the timeout."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        district_raw = None
        for key in ("district", "region", "province", "voivodeship"):
            if key in command_args.named_args:
                district_raw = command_args.named_args[key]
                break

        pool, error = top_cities_quiz.resolve_top_cities_pool(
            cities=self.assets.cities,
            continent_raw=command_args.named_args.get("continent"),
            country_raw=command_args.named_args.get("country"),
            district_raw=district_raw,
            letter_raw=command_args.named_args.get("letter"),
            scope_raw=command_args.named_args.get("scope"),
            selector=self._quiz_selector(user_id),
        )
        if error:
            await core_utils.send_message(update, context, MessageType.TEXT, error)
            return

        self._set_quiz_replay_args(user_id, top_cities_quiz.QUIZ_TYPE, context.args)

        game = TopCitiesGame.create(self.assets.cities.df, pool=pool)
        sent = await update.message.reply_text(
            text=stats_utils.escape_special_characters(game.render()),
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            reply_markup=game.build_keyboard(user_id),
            message_thread_id=update.message.message_thread_id,
        )

        sent_thread_id = getattr(sent, "message_thread_id", None)
        effective_thread_id = sent_thread_id if isinstance(sent_thread_id, int) else update.message.message_thread_id
        self.bot_state.top_cities_quiz_cache[user_id] = {
            "chat_id": update.effective_chat.id,
            "thread_id": effective_thread_id,
            "message_id": sent.message_id,
            "has_photo": False,
            "game": game,
            "job": self._schedule_top_cities_timeout(context, user_id),
        }

    async def top_cities_timeout(self, context: ContextTypes.DEFAULT_TYPE):
        await self._top_quiz_timeout_generic(context, self.bot_state.top_cities_quiz_cache, self._finish_top_cities)

    async def _apply_top_cities_tip(self, context: ContextTypes.DEFAULT_TYPE, cached_quiz: dict, user_id: int) -> bool:
        return await self._apply_top_quiz_tip_generic(context, cached_quiz, user_id, self._refresh_top_cities_message)

    async def handle_top_cities_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        await self._handle_top_quiz_answer_generic(
            update,
            context,
            self.bot_state.top_cities_quiz_cache,
            self._refresh_top_cities_message,
            self._finish_top_cities,
            self._apply_top_cities_tip,
            "handle_top_cities_answer",
        )

    async def btn_top_cities_tip_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle a press of the tip button attached to a top cities quiz message."""
        await self._btn_top_quiz_tip_callback_generic(
            update,
            context,
            top_cities_quiz.parse_tip_callback_data,
            self.bot_state.top_cities_quiz_cache,
            self._apply_top_cities_tip,
        )

    # ══════════════════════════════════════════════════════════════════════════
    # /guesscity — compass-rose city quiz
    # ══════════════════════════════════════════════════════════════════════════

    async def cmd_guess_city(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle /guesscity [--country ISO2] [--continent NAME] [--district NAME] [--difficulty TIER]."""
        import random

        available_named_args = {
            "country": ArgType.STRING,
            "continent": ArgType.STRING,
            "difficulty": ArgType.STRING,
            "district": ArgType.OPTIONAL_STRING,
            "region": ArgType.OPTIONAL_STRING,
            "province": ArgType.OPTIONAL_STRING,
            "voivodeship": ArgType.OPTIONAL_STRING,
        }
        command_args = CommandArgs(
            args=context.args,
            available_named_args=available_named_args,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)
        if command_args.error:
            await core_utils.send_message(update, context, MessageType.TEXT, command_args.error)
            return

        user_id = update.effective_user.id
        if self._has_active_guess_quiz(user_id):
            await core_utils.send_message(
                update, context, MessageType.TEXT, "You already have an active quiz! Answer it first or wait for the timeout."
            )
            return

        self._set_quiz_replay_args(user_id, CityQuiz.QUIZ_TYPE, context.args)

        cities = self.assets.cities

        raw_country = command_args.named_args.get("country")
        country_iso2 = None
        country_name = None
        if raw_country:
            resolved = cities.resolve_country(raw_country)
            if not resolved:
                await core_utils.send_message(
                    update,
                    context,
                    MessageType.TEXT,
                    f"Could not find a country matching '{raw_country}'. Try full country names (e.g. 'Poland') or ISO codes (e.g. 'PL').",
                )
                return
            country_iso2, country_name = resolved

        continent = command_args.named_args.get("continent") or None
        difficulty_filter = command_args.named_args.get("difficulty", "").lower() or None
        district_raw = None
        for key in ("district", "region", "province", "voivodeship"):
            if key in command_args.named_args:
                district_raw = command_args.named_args[key]
                break

        district = None
        if district_raw is not None:
            if district_raw.strip():
                district = district_raw.strip()
                if not country_iso2:
                    inferred_country = cities.find_country_for_district(district)
                    if inferred_country:
                        country_iso2 = inferred_country
                        resolved_inf = cities.resolve_country(country_iso2)
                        if resolved_inf:
                            country_name = resolved_inf[1]
            else:
                if not country_iso2:
                    country_iso2 = "PL"
                    resolved_pl = cities.resolve_country("PL")
                    if resolved_pl:
                        country_name = resolved_pl[1]
                available_districts = cities.get_districts_for_country(country_iso2)
                if available_districts:
                    district = random.choice(available_districts)

        # ── Validate & filter ─────────────────────────────────────────────────
        available_difficulties = cities.get_available_difficulties(continent=continent, country_iso2=country_iso2, district=district)
        if not available_difficulties:
            msg = "No cities found for the specified filters."
            if district:
                msg += f"\nCheck the district name: '{district}'"
            elif continent:
                msg += "\nAvailable continents: Europa, Azja, Afryka, Ameryka Północna, Ameryka Południowa, Oceania"
            await core_utils.send_message(update, context, MessageType.TEXT, msg)
            return

        if difficulty_filter and difficulty_filter not in available_difficulties:
            await core_utils.send_message(
                update, context, MessageType.TEXT, f"No cities for that difficulty. Available: {', '.join(available_difficulties)}"
            )
            return

        # ── Sample mystery city ───────────────────────────────────────────────
        mystery, chosen_diff = cities.sample_mystery_city(
            difficulty=difficulty_filter,
            continent=continent,
            country_iso2=country_iso2,
            district=district,
            selector=self._quiz_selector(user_id),
        )

        # ── Select hint cities ────────────────────────────────────────────────
        hint_pool = cities.get_hint_pool(
            mystery_iso2=str(mystery.get("iso2", "")),
            continent=continent,
            country_iso2=country_iso2,
            district=district,
        )
        hints = select_hint_cities(mystery, hint_pool, difficulty=chosen_diff)
        if not hints:
            await core_utils.send_message(update, context, MessageType.TEXT, "Could not find enough hint cities. Try a different filter.")
            return

        # ── Generate diagram ──────────────────────────────────────────────────
        diagram_buf = generate_diagram(float(mystery["lng"]), float(mystery["lat"]), hints, show_distances=False)

        quiz_instance = CityQuiz()
        filter_specified = bool(continent or country_iso2 or district)
        if district and country_iso2:
            scope_label = f"District: {district} ({country_iso2})"
        elif district:
            scope_label = f"District: {district}"
        elif country_iso2:
            scope_label = f"Country: {country_name} ({country_iso2})" if country_name else f"Country: {country_iso2}"
        elif continent:
            scope_label = f"Continent: {continent.title()}"
        else:
            scope_label = "Global"
        caption = quiz_instance.build_quiz_prompt_text(
            mystery,
            chosen_diff,
            CITY_QUIZ_TIMEOUT_SECONDS,
            filter_specified,
            title=f"🌍 Guess the City — {scope_label}",
        )
        # One text tip available (first letter); distances + super tip handled separately
        keyboard = tip_message.build_initial_tip_keyboard(CityQuiz, user_id, chosen_diff, filter_specified, total_tips=CityQuiz.TOTAL_TIPS)
        escaped_caption = stats_utils.escape_special_characters(caption)

        try:
            sent = await update.message.reply_photo(
                photo=diagram_buf,
                caption=escaped_caption,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                reply_markup=keyboard,
                message_thread_id=update.message.message_thread_id,
                read_timeout=60,
                write_timeout=60,
                filename="city_quiz.jpg",
            )
        except (telegram.error.TimedOut, telegram.error.NetworkError) as e:
            log.warning(f"Network error/timeout while sending guess city diagram: {e}")
            raise

        self.bot_state.city_quiz_cache[user_id] = {
            "chat_id": update.effective_chat.id,
            "thread_id": update.message.message_thread_id,
            "city": mystery,
            "hints": hints,
            "difficulty": chosen_diff,
            "filter_specified": filter_specified,
            "district": district,
            "tips_given": 0,
            "dist_tip_given": False,
            "super_tip_given": False,
            "message_id": sent.message_id,
            "has_photo": True,
            "base_text": caption,
            "job": context.job_queue.run_once(self.city_quiz_timeout, CITY_QUIZ_TIMEOUT_SECONDS, data=user_id),
        }

    async def city_quiz_timeout(self, context: ContextTypes.DEFAULT_TYPE) -> None:
        user_id = context.job.data
        cached_quiz = self.bot_state.city_quiz_cache.pop(user_id, None)
        if cached_quiz is None:
            return
        await self._remove_tip_button(context, cached_quiz)
        city = cached_quiz.get("city")
        if city is None:
            return
        city_tips = (
            int(cached_quiz.get("tips_given", 0))
            + int(bool(cached_quiz.get("dist_tip_given", False)))
            + int(bool(cached_quiz.get("super_tip_given", False)))
        )
        self.game_results.record_quiz_result(
            user_id=user_id,
            quiz_type=CityQuiz.QUIZ_TYPE,
            outcome="timeout",
            difficulty=cached_quiz.get("difficulty"),
            tips_used=city_tips,
            attempts=0,
            credit_change=0,
            params={
                "filter_specified": bool(cached_quiz.get("filter_specified", False)),
                "district": cached_quiz.get("district"),
            },
            thread_id=cached_quiz.get("thread_id"),
        )
        quiz_instance = CityQuiz()
        message = stats_utils.escape_special_characters(quiz_instance.format_timeout_message(city))

        map_buf = await asyncio.to_thread(
            render_post_solve_map,
            city,
            cached_quiz.get("hints", []),
            district_mode=bool(cached_quiz.get("district")),
        )
        if map_buf:
            await context.bot.send_photo(
                chat_id=cached_quiz["chat_id"],
                photo=map_buf,
                caption=message,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                message_thread_id=cached_quiz["thread_id"],
                reply_markup=build_replay_keyboard(CityQuiz.QUIZ_TYPE, user_id),
            )
        else:
            await context.bot.send_message(
                chat_id=cached_quiz["chat_id"],
                text=message,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                message_thread_id=cached_quiz["thread_id"],
                reply_markup=build_replay_keyboard(CityQuiz.QUIZ_TYPE, user_id),
            )

    async def handle_city_quiz_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not update.message or not update.message.text:
            return

        user_id = update.effective_user.id
        cached_quiz = self.bot_state.city_quiz_cache.get(user_id)
        if cached_quiz is None:
            return
        if update.message.message_thread_id != cached_quiz["thread_id"]:
            return

        city = cached_quiz["city"]
        quiz_instance = CityQuiz()
        user_text = update.message.text.strip()

        # ── Tip commands ──────────────────────────────────────────────────────
        if user_text.lower() == "!tip":
            await self._city_quiz_give_tip(update, context, cached_quiz, user_id, city, quiz_instance)
            return

        # ── Answer evaluation ─────────────────────────────────────────────────
        cached_quiz["job"].schedule_removal()
        self.bot_state.city_quiz_cache.pop(user_id, None)
        await self._remove_tip_button(context, cached_quiz)

        valid_answers = quiz_instance.get_valid_answers(city)
        is_correct = CityQuiz.is_answer_correct(user_text.lower(), valid_answers)

        if is_correct:
            reward, _ = CityQuiz.get_reward(cached_quiz["difficulty"], cached_quiz["filter_specified"], cached_quiz["tips_given"])
            user_credits, _ = self.credits.update_credits(user_id=user_id, credit_change=reward, action_type=CreditActionType.QUIZ)
            message = quiz_instance.format_correct_message(city, reward, total_credits=user_credits)
            credit_change = reward
            outcome = "win"
        else:
            message = quiz_instance.format_wrong_message(city)
            credit_change = 0
            outcome = "loss"

        city_tips = (
            int(cached_quiz.get("tips_given", 0))
            + int(bool(cached_quiz.get("dist_tip_given", False)))
            + int(bool(cached_quiz.get("super_tip_given", False)))
        )
        self.game_results.record_quiz_result(
            user_id=user_id,
            quiz_type=CityQuiz.QUIZ_TYPE,
            outcome=outcome,
            difficulty=cached_quiz.get("difficulty"),
            tips_used=city_tips,
            attempts=1,
            credit_change=credit_change,
            params={
                "filter_specified": bool(cached_quiz.get("filter_specified", False)),
                "district": cached_quiz.get("district"),
            },
            thread_id=update.message.message_thread_id,
        )

        escaped_msg = stats_utils.escape_special_characters(message)
        map_buf = await asyncio.to_thread(
            render_post_solve_map,
            city,
            cached_quiz.get("hints", []),
            district_mode=bool(cached_quiz.get("district")),
        )
        if map_buf:
            await context.bot.send_photo(
                chat_id=update.effective_chat.id,
                reply_to_message_id=update.message.message_id,
                photo=map_buf,
                caption=escaped_msg,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                message_thread_id=update.message.message_thread_id,
                reply_markup=build_replay_keyboard(CityQuiz.QUIZ_TYPE, user_id),
            )
        else:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                reply_to_message_id=update.message.message_id,
                text=escaped_msg,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                message_thread_id=update.message.message_thread_id,
                reply_markup=build_replay_keyboard(CityQuiz.QUIZ_TYPE, user_id),
            )

    async def _city_quiz_give_tip(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        cached_quiz: dict,
        user_id: int,
        city: dict,
        quiz_instance: CityQuiz,
    ) -> None:
        """Cycle through the 4 progressive tips (km diagram → population → first letter → 4 choice buttons)."""
        query = update.callback_query
        tips_given = cached_quiz.get("tips_given", 0)

        if tips_given >= CityQuiz.TOTAL_TIPS:
            if query:
                await query.answer("No more tips available!", show_alert=True)
            else:
                await context.bot.send_message(
                    chat_id=cached_quiz["chat_id"],
                    text=stats_utils.escape_special_characters("No more tips available!"),
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    message_thread_id=cached_quiz.get("thread_id"),
                )
            return

        tips_given += 1
        cached_quiz["tips_given"] = tips_given
        reward, decrease = CityQuiz.get_reward(cached_quiz["difficulty"], cached_quiz["filter_specified"], tips_given)

        all_tips = quiz_instance.get_tips(city, continent_specified=cached_quiz["filter_specified"])
        tip_text = all_tips[tips_given - 1]
        tip_line = tip_message.format_tip_line(tips_given, CityQuiz.TOTAL_TIPS, reward, decrease, tip_text)
        cached_quiz.setdefault("tip_lines", []).append(tip_line)

        # Build next keyboard
        if tips_given < CityQuiz.TOTAL_TIPS:
            next_reward, _ = CityQuiz.get_reward(cached_quiz["difficulty"], cached_quiz["filter_specified"], tips_given + 1)
            if tips_given + 1 == CityQuiz.TOTAL_TIPS:
                next_label = f"🎯 Tip {tips_given + 1}/{CityQuiz.TOTAL_TIPS} (Choices → {CreditAmount.format_credit_amount(next_reward)})"
            else:
                next_label = f"💡 Tip {tips_given + 1}/{CityQuiz.TOTAL_TIPS} (reward → {CreditAmount.format_credit_amount(next_reward)})"
            reply_markup = tip_message.build_tip_keyboard(user_id, next_label)
        else:
            # Tip 4: 4 multiple-choice buttons
            options = CityQuiz.generate_mc_options(city, self.assets.cities, n=CITY_QUIZ_SUPER_TIP_OPTIONS)
            buttons = [[InlineKeyboardButton(opt, callback_data=f"cityanswer:{user_id}:{opt}")] for opt in options]
            reply_markup = telegram.InlineKeyboardMarkup(buttons)

        new_caption = tip_message.compose_quiz_text(cached_quiz["base_text"], cached_quiz.get("tip_lines", []), TELEGRAM_CAPTION_MAX_LENGTH)
        if not new_caption:
            new_caption = stats_utils.escape_special_characters(tip_line)

        chat_id = cached_quiz["chat_id"]
        message_id = cached_quiz.get("message_id")

        if query:
            await query.answer()

        try:
            if tips_given == 1 and message_id is not None:
                buf = generate_diagram(float(city["lng"]), float(city["lat"]), cached_quiz["hints"], show_distances=True)
                media = telegram.InputMediaPhoto(
                    media=buf,
                    caption=new_caption,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                )
                await context.bot.edit_message_media(
                    chat_id=chat_id,
                    message_id=message_id,
                    media=media,
                    reply_markup=reply_markup,
                )
            elif message_id is not None:
                await context.bot.edit_message_caption(
                    chat_id=chat_id,
                    message_id=message_id,
                    caption=new_caption,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    reply_markup=reply_markup,
                )
        except telegram.error.TelegramError as e:
            log.warning(f"Failed to edit city quiz message in-place: {e}")
            if tips_given == 1:
                buf = generate_diagram(float(city["lng"]), float(city["lat"]), cached_quiz["hints"], show_distances=True)
                await context.bot.send_photo(
                    chat_id=chat_id,
                    photo=buf,
                    caption=new_caption,
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    reply_markup=reply_markup,
                    message_thread_id=cached_quiz.get("thread_id"),
                )
            else:
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=stats_utils.escape_special_characters(tip_line),
                    parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                    reply_markup=reply_markup,
                    message_thread_id=cached_quiz.get("thread_id"),
                )

    async def btn_city_super_tip_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle the 🎯 Super Tip inline button — send 4 multiple-choice city buttons."""
        import random

        query = update.callback_query
        if not query:
            return

        # Parse owner_id from callback data "citysuptertip:<user_id>"
        data = query.data or ""
        if not data.startswith("citysuprtip:"):
            return
        try:
            owner_id = int(data.split(":")[1])
        except (IndexError, ValueError):
            await query.answer("Invalid callback.")
            return

        if query.from_user.id != owner_id:
            await query.answer("This isn't your quiz!")
            return

        cached_quiz = self.bot_state.city_quiz_cache.get(owner_id)
        if cached_quiz is None:
            await query.answer("This quiz is already over.")
            return
        if cached_quiz.get("super_tip_given"):
            await query.answer("Super Tip already used!")
            return

        cached_quiz["super_tip_given"] = True
        cached_quiz["tips_given"] = cached_quiz.get("tips_given", 0) + 1

        city = cached_quiz["city"]
        correct_name = str(city.get("city", city.get("city_ascii", "")))

        # Build 4 options: correct + 3 random same-difficulty cities
        all_cities = self.assets.cities.get_cities(difficulty=cached_quiz["difficulty"])
        other_names = [str(r["city"]) for _, r in all_cities.iterrows() if str(r.get("city", "")) != correct_name]
        options = random.sample(other_names, min(CITY_QUIZ_SUPER_TIP_OPTIONS - 1, len(other_names)))
        options.append(correct_name)
        random.shuffle(options)

        buttons = [[InlineKeyboardButton(opt, callback_data=f"cityanswer:{owner_id}:{opt}")] for opt in options]
        await query.answer()
        await context.bot.send_message(
            chat_id=cached_quiz["chat_id"],
            text=stats_utils.escape_special_characters("🎯 *Super Tip!* Choose the correct city:"),
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            reply_markup=telegram.InlineKeyboardMarkup(buttons),
            message_thread_id=cached_quiz["thread_id"],
        )

    async def btn_city_answer_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle a city multiple-choice button press."""
        query = update.callback_query
        if not query:
            return

        data = query.data or ""
        if not data.startswith("cityanswer:"):
            return
        try:
            _, owner_id_str, chosen = data.split(":", 2)
            owner_id = int(owner_id_str)
        except (ValueError, IndexError):
            await query.answer("Invalid callback.")
            return

        if query.from_user.id != owner_id:
            await query.answer("This isn't your quiz!")
            return

        cached_quiz = self.bot_state.city_quiz_cache.pop(owner_id, None)
        if cached_quiz is None:
            await query.answer("This quiz is already over.")
            return

        await query.answer()
        cached_quiz["job"].schedule_removal()
        await self._remove_tip_button(context, cached_quiz)
        with contextlib.suppress(telegram.error.TelegramError):
            await query.edit_message_reply_markup(reply_markup=None)

        city = cached_quiz["city"]
        quiz_instance = CityQuiz()
        valid_answers = quiz_instance.get_valid_answers(city)
        is_correct = CityQuiz.is_answer_correct(chosen.lower(), valid_answers)

        if is_correct:
            reward, _ = CityQuiz.get_reward(cached_quiz["difficulty"], cached_quiz["filter_specified"], cached_quiz["tips_given"])
            user_credits, _ = self.credits.update_credits(user_id=owner_id, credit_change=reward, action_type=CreditActionType.QUIZ)
            message = quiz_instance.format_correct_message(city, reward, total_credits=user_credits)
            credit_change = reward
            outcome = "win"
        else:
            message = quiz_instance.format_wrong_message(city)
            credit_change = 0
            outcome = "loss"

        city_tips = (
            int(cached_quiz.get("tips_given", 0))
            + int(bool(cached_quiz.get("dist_tip_given", False)))
            + int(bool(cached_quiz.get("super_tip_given", False)))
        )
        self.game_results.record_quiz_result(
            user_id=owner_id,
            quiz_type=CityQuiz.QUIZ_TYPE,
            outcome=outcome,
            difficulty=cached_quiz.get("difficulty"),
            tips_used=city_tips,
            attempts=1,
            credit_change=credit_change,
            params={
                "filter_specified": bool(cached_quiz.get("filter_specified", False)),
                "district": cached_quiz.get("district"),
                "via_multiple_choice": True,
            },
            thread_id=cached_quiz.get("thread_id"),
        )

        escaped_msg = stats_utils.escape_special_characters(message)
        map_buf = await asyncio.to_thread(
            render_post_solve_map,
            city,
            cached_quiz.get("hints", []),
            district_mode=bool(cached_quiz.get("district")),
        )
        if map_buf:
            await context.bot.send_photo(
                chat_id=cached_quiz["chat_id"],
                photo=map_buf,
                caption=escaped_msg,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                message_thread_id=cached_quiz["thread_id"],
                reply_markup=build_replay_keyboard(CityQuiz.QUIZ_TYPE, owner_id),
            )
        else:
            await context.bot.send_message(
                chat_id=cached_quiz["chat_id"],
                text=escaped_msg,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                message_thread_id=cached_quiz["thread_id"],
                reply_markup=build_replay_keyboard(CityQuiz.QUIZ_TYPE, owner_id),
            )

    @staticmethod
    def _build_wordle_surrender_keyboard(user_id: int) -> telegram.InlineKeyboardMarkup:
        return WordlePresenter.build_surrender_keyboard(user_id)

    @staticmethod
    def _build_wordle_keyboard(user_id: int, game: WordleGame) -> telegram.InlineKeyboardMarkup:
        return WordlePresenter.build_keyboard(user_id, game)

    @staticmethod
    def _build_tip_block(game: WordleGame) -> str:
        return WordlePresenter.build_tip_block(game)

    @staticmethod
    def _build_quote_block(game: WordleGame) -> str:
        return WordlePresenter.build_quote_block(game)

    async def cmd_wordle(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Starts a Wordle game guessing a word from existing project datasets."""
        user_id = update.effective_user.id
        if self._has_active_guess_quiz(user_id):
            message = "You already have an active quiz session! Finish it before starting another."
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        available_named_args = {
            "length": ArgType.POSITIVE_INT,
            "len": ArgType.POSITIVE_INT,
            "letters": ArgType.POSITIVE_INT,
            "name": ArgType.POSITIVE_INT,
            "dataset": ArgType.STRING,
        }
        available_named_args_aliases = {
            "l": "length",
            "d": "dataset",
        }
        command_args = CommandArgs(
            args=context.args,
            available_named_args=available_named_args,
            available_named_args_aliases=available_named_args_aliases,
        )
        command_args = core_utils.parse_args(self.users_df, command_args)

        target_length = (
            command_args.named_args.get("length")
            or command_args.named_args.get("len")
            or command_args.named_args.get("letters")
            or command_args.named_args.get("name")
        )
        target_dataset = command_args.named_args.get("dataset")

        for arg in command_args.args:
            arg_clean = arg.strip().lower()
            if arg_clean.isdigit():
                val = int(arg_clean)
                if 4 <= val <= 8 and target_length is None:
                    target_length = val
            else:
                for ds_k, ds_name in DATASET_NAMES.items():
                    if (arg_clean in (ds_k, ds_name.lower()) or ds_k.startswith(arg_clean)) and target_dataset is None:
                        target_dataset = ds_k
                        break

        # Default word length is 5
        if target_length is None:
            target_length = 5
        elif target_length < 4 or target_length > 8:
            message = "Word length must be between 4 and 8 letters!"
            await core_utils.send_message(update, context, MessageType.TEXT, message)
            return

        self._set_quiz_replay_args(user_id, "wordle", context.args)
        target_word, source_quote, dataset_key, source_attribution = WordleDatasetLoader.get_random_word(
            dataset=target_dataset,
            length=target_length,
            assets=self.assets,
            selector=self._quiz_selector(user_id),
        )
        game = WordleGame(
            target_word=target_word,
            dataset_key=dataset_key,
            source_quote=source_quote,
            source_attribution=source_attribution,
        )
        buf = render_wordle_board(game)

        escaped_caption = WordlePresenter.build_initial_caption(game)
        reply_markup = WordlePresenter.build_keyboard(user_id, game)

        reply = await update.message.reply_photo(
            photo=buf,
            caption=escaped_caption,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
            reply_markup=reply_markup,
            message_thread_id=update.message.message_thread_id,
        )

        job = None
        if context.job_queue:
            job = context.job_queue.run_once(
                self.wordle_timeout,
                when=WORDLE_TIMEOUT_SECONDS,
                data={"user_id": user_id, "chat_id": update.effective_chat.id, "message_id": reply.message_id},
                name=f"wordle_timeout_{user_id}",
            )

        self.bot_state.wordle_cache[user_id] = {
            "game": game,
            "chat_id": update.effective_chat.id,
            "message_id": reply.message_id,
            "thread_id": update.message.message_thread_id,
            "job": job,
        }

    async def handle_wordle_answer(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Processes player guess submissions for an active Wordle game."""
        if not update.message or not update.message.text:
            return

        user_id = update.effective_user.id
        if user_id not in self.bot_state.wordle_cache:
            return

        cached_quiz = self.bot_state.wordle_cache[user_id]
        if update.effective_chat.id != cached_quiz["chat_id"]:
            return

        cached_thread = cached_quiz.get("thread_id")
        msg_thread = update.message.message_thread_id
        if cached_thread != msg_thread:
            return

        text = update.message.text.strip()
        game: WordleGame = cached_quiz["game"]

        if len(text) != game.word_length:
            return

        await quiz_helpers.delete_quiz_answer(update)

        success, _ = game.submit_guess(text)
        if not success:
            return

        job = cached_quiz.get("job")
        if job:
            with contextlib.suppress(Exception):
                job.schedule_removal()

        buf = render_wordle_board(game)

        if game.is_won:
            self.bot_state.wordle_cache.pop(user_id, None)
            reward = game.calculate_reward()
            user_credits, _ = self.credits.update_credits(user_id=user_id, credit_change=reward, action_type=CreditActionType.QUIZ)
            self.game_results.record_quiz_result(
                user_id=user_id,
                quiz_type="wordle",
                outcome="win",
                tips_used=int(getattr(game, "tips_used", 0)),
                attempts=len(game.guesses),
                credit_change=reward,
                params={"dataset": game.dataset_key, "word_length": game.word_length},
                thread_id=cached_quiz.get("thread_id"),
            )
            escaped_caption = WordlePresenter.build_win_caption(game, reward, user_credits)
            reply_markup = build_replay_keyboard("wordle", user_id)
        elif game.is_over:
            self.bot_state.wordle_cache.pop(user_id, None)
            self.game_results.record_quiz_result(
                user_id=user_id,
                quiz_type="wordle",
                outcome="loss",
                tips_used=int(getattr(game, "tips_used", 0)),
                attempts=len(game.guesses),
                credit_change=0,
                params={"dataset": game.dataset_key, "word_length": game.word_length},
                thread_id=cached_quiz.get("thread_id"),
            )
            escaped_caption = WordlePresenter.build_game_over_caption(game)
            reply_markup = build_replay_keyboard("wordle", user_id)
        else:
            if context.job_queue:
                cached_quiz["job"] = context.job_queue.run_once(
                    self.wordle_timeout,
                    when=WORDLE_TIMEOUT_SECONDS,
                    data={"user_id": user_id, "chat_id": cached_quiz["chat_id"], "message_id": cached_quiz["message_id"]},
                    name=f"wordle_timeout_{user_id}",
                )
            escaped_caption = WordlePresenter.build_in_progress_caption(game)
            reply_markup = WordlePresenter.build_keyboard(user_id, game)

        media = telegram.InputMediaPhoto(
            media=buf,
            caption=escaped_caption,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
        )
        try:
            await context.bot.edit_message_media(
                chat_id=cached_quiz["chat_id"],
                message_id=cached_quiz["message_id"],
                media=media,
                reply_markup=reply_markup,
            )
        except telegram.error.TelegramError as e:
            log.warning(f"Could not update wordle message media: {e}")

    async def btn_wordle_tip_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handles a player clicking the Tip button during Wordle."""
        query = update.callback_query
        if not query or not query.data:
            return

        data = query.data
        if not data.startswith(WORDLE_TIP_CALLBACK_PREFIX):
            return

        user_id_str = data[len(WORDLE_TIP_CALLBACK_PREFIX) :]
        try:
            owner_id = int(user_id_str)
        except ValueError:
            return

        caller_id = query.from_user.id if query.from_user else None
        if caller_id != owner_id:
            await query.answer("This is not your Wordle game!", show_alert=True)
            return

        if owner_id not in self.bot_state.wordle_cache:
            await query.answer("This Wordle game has expired.", show_alert=True)
            return

        cached_quiz = self.bot_state.wordle_cache[owner_id]
        game: WordleGame = cached_quiz["game"]
        if game.is_over:
            await query.answer("Game is already over.", show_alert=True)
            return

        if not game.can_reveal_tip:
            if game.revealed_tip_tier == 0:
                unlock_guess = (game.max_tries // 2) + 1
                await query.answer(f"🔒 Tip unlocks after guess {unlock_guess - 1}!", show_alert=False)
            elif game.revealed_tip_tier == 1:
                await query.answer("🔒 Final tip unlocks on your last guess!", show_alert=False)
            else:
                await query.answer("All tips have already been revealed!", show_alert=False)
            return

        game.reveal_tip()
        await query.answer("💡 Tip revealed!", show_alert=False)

        escaped_caption = WordlePresenter.build_in_progress_caption(game)
        reply_markup = WordlePresenter.build_keyboard(owner_id, game)

        try:
            await query.edit_message_caption(
                caption=escaped_caption,
                parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
                reply_markup=reply_markup,
            )
        except telegram.error.TelegramError as e:
            log.warning(f"Could not edit wordle tip caption: {e}")

    async def btn_wordle_surrender_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handles a player clicking the Surrender button during Wordle."""
        query = update.callback_query
        if not query or not query.data:
            return

        data = query.data
        if not data.startswith(WORDLE_SURRENDER_CALLBACK_PREFIX):
            return

        user_id_str = data[len(WORDLE_SURRENDER_CALLBACK_PREFIX) :]
        try:
            owner_id = int(user_id_str)
        except ValueError:
            return

        caller_id = query.from_user.id if query.from_user else None
        if caller_id != owner_id:
            await query.answer("This is not your game!", show_alert=True)
            return

        await query.answer()

        cached_quiz = self.bot_state.wordle_cache.pop(owner_id, None)
        if not cached_quiz:
            with contextlib.suppress(telegram.error.TelegramError):
                await query.edit_message_reply_markup(reply_markup=None)
            return

        job = cached_quiz.get("job")
        if job:
            with contextlib.suppress(Exception):
                job.schedule_removal()

        game: WordleGame = cached_quiz["game"]
        game.surrender()
        self.game_results.record_quiz_result(
            user_id=owner_id,
            quiz_type="wordle",
            outcome="surrender",
            tips_used=int(getattr(game, "tips_used", 0)),
            attempts=len(game.guesses),
            credit_change=0,
            params={"dataset": game.dataset_key, "word_length": game.word_length},
            thread_id=cached_quiz.get("thread_id"),
        )

        buf = render_wordle_board(game)
        escaped_caption = WordlePresenter.build_surrender_caption(game)
        media = telegram.InputMediaPhoto(
            media=buf,
            caption=escaped_caption,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
        )
        try:
            await query.edit_message_media(
                media=media,
                reply_markup=build_replay_keyboard("wordle", owner_id),
            )
        except telegram.error.TelegramError as e:
            log.warning(f"Could not edit wordle surrender message: {e}")

    async def wordle_timeout(self, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handles game timeout after 3 minutes of inactivity."""
        job = context.job
        if not job or not job.data:
            return

        user_id = job.data.get("user_id")
        chat_id = job.data.get("chat_id")
        message_id = job.data.get("message_id")

        cached_quiz = self.bot_state.wordle_cache.pop(user_id, None)
        if not cached_quiz:
            return

        game: WordleGame = cached_quiz["game"]
        game.surrender()
        self.game_results.record_quiz_result(
            user_id=user_id,
            quiz_type="wordle",
            outcome="timeout",
            tips_used=int(getattr(game, "tips_used", 0)),
            attempts=len(game.guesses),
            credit_change=0,
            params={"dataset": game.dataset_key, "word_length": game.word_length},
            thread_id=cached_quiz.get("thread_id"),
        )

        buf = render_wordle_board(game)
        escaped_caption = WordlePresenter.build_timeout_caption(game)
        media = telegram.InputMediaPhoto(
            media=buf,
            caption=escaped_caption,
            parse_mode=telegram.constants.ParseMode.MARKDOWN_V2,
        )
        try:
            await context.bot.edit_message_media(
                chat_id=chat_id,
                message_id=message_id,
                media=media,
                reply_markup=build_replay_keyboard("wordle", user_id),
            )
        except telegram.error.TelegramError as e:
            log.warning(f"Could not send wordle timeout message: {e}")

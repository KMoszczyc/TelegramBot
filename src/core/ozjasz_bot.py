import logging
from functools import wraps

import telegram
from telegram import Update
from telegram.ext import Application, ApplicationBuilder, CallbackQueryHandler, CommandHandler, ContextTypes, MessageHandler, filters

import src.commands.misc_commands as commands
import src.core.utils as core_utils
from src.commands.chat_commands import ChatCommands
from src.commands.credit_commands import CreditCommands
from src.commands.quiz_commands import QuizCommands
from src.commands.tournament_commands import TournamentCommands
from src.config.assets import Assets
from src.config.constants import (
    BETSTATS_CALLBACK_PREFIX,
    POKER_CALLBACK_PREFIX,
    QUIZ_REPLAY_CALLBACK_PREFIX,
    QUIZ_TIP_CALLBACK_PREFIX,
    RECAP_CALLBACK_PREFIX,
    ROULETTE_CALLBACK_PREFIX,
    TOP_CITIES_TIP_CALLBACK_PREFIX,
    TOP_COUNTRIES_TIP_CALLBACK_PREFIX,
    TOURNAMENT_LOBBY_CALLBACK_PREFIX,
    WORDLE_SURRENDER_CALLBACK_PREFIX,
    WORDLE_TIP_CALLBACK_PREFIX,
)
from src.config.enums import EmojiType, MessageType
from src.config.settings import CHAT_ID, TEST_CHAT_ID, TEST_TOKEN, TOKEN
from src.core.command_logger import CommandLogger
from src.core.job_persistance import JobPersistance
from src.models.core.bot_state import BotState
from src.models.core.credits import Credits
from src.models.db.db import DB
from src.models.events.holidays import Holidays

log = logging.getLogger(__name__)


class OzjaszBot:
    def __init__(self, test=False):
        token = TEST_TOKEN if test else TOKEN
        init_message = "Starting Ozjasz in test mode" if test else "Starting Ozjasz in prod mode"
        log.info(init_message)
        self.allowed_chat_ids = [CHAT_ID, TEST_CHAT_ID]
        self.application = (
            ApplicationBuilder()
            .token(token)
            .connect_timeout(30)
            .read_timeout(60)
            .write_timeout(60)
            .concurrent_updates(True)
            .post_init(self.post_init)
            .build()
        )
        self.assets = Assets()
        self.db = DB()
        self.bot_state = BotState(self.application.job_queue, self.assets)
        self.job_persistance = JobPersistance(self.application.job_queue)
        self.credits = Credits(self.db)
        self.holidays = Holidays(self.application.job_queue, self.credits, self.db, self.assets)

        self.command_logger = CommandLogger(self.bot_state, self.db)
        self.core_commands = commands.Commands(self.command_logger, self.job_persistance, self.bot_state, self.db, self.assets)
        self.chat_commands = ChatCommands(self.command_logger, self.job_persistance, self.bot_state, self.db, self.assets)
        self.credit_commands = CreditCommands(self.command_logger, self.job_persistance, self.bot_state, self.credits, self.db, self.assets)
        self.quiz_commands = QuizCommands(self.command_logger, self.job_persistance, self.bot_state, self.credits, self.db, self.assets)
        self.tournament_commands = TournamentCommands(
            self.command_logger, self.job_persistance, self.bot_state, self.credits, self.db, self.assets
        )

        self.add_commands()
        self.application.run_polling()

    async def post_init(self, application: Application) -> None:
        try:
            bot_commands = core_utils.get_bot_commands()
            await application.bot.set_my_commands(bot_commands)
            log.info("Successfully registered bot commands on startup.")
        except Exception as e:
            log.error(f"Failed to register bot commands on startup: {e}")

    async def error_handler(self, update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Handle errors caused by Updates and suppress unhandled crash reports for transient network timeouts."""
        if isinstance(context.error, telegram.error.TimedOut):
            log.warning(f"Telegram TimedOut exception: {context.error}")
            return
        if isinstance(context.error, telegram.error.NetworkError):
            log.warning(f"Telegram NetworkError exception: {context.error}")
            return
        log.error(f"Exception while handling an update: {context.error}", exc_info=context.error)

    def add_commands(self):
        commands_map = self.get_commands_map()
        counted_commands_map = {
            command_name: self.command_logger.count_command(command_name)(func) for command_name, func in commands_map.items()
        }  # Apply the command counter decorator inside validation
        validated_commands_map = {
            command_name: self.validate_command()(func) for command_name, func in counted_commands_map.items()
        }  # Validate chat_id before counting

        command_handlers = [CommandHandler(command_name, func) for command_name, func in validated_commands_map.items()]
        self.application.add_handlers(command_handlers)
        self.application.add_error_handler(self.error_handler)
        self.application.add_handler(CallbackQueryHandler(self.quiz_commands.btn_quiz_tip_callback, pattern=f"^{QUIZ_TIP_CALLBACK_PREFIX}"))
        self.application.add_handler(
            CallbackQueryHandler(self.quiz_commands.btn_top_countries_tip_callback, pattern=f"^{TOP_COUNTRIES_TIP_CALLBACK_PREFIX}")
        )
        self.application.add_handler(
            CallbackQueryHandler(self.quiz_commands.btn_top_cities_tip_callback, pattern=f"^{TOP_CITIES_TIP_CALLBACK_PREFIX}")
        )
        self.application.add_handler(
            CallbackQueryHandler(self.quiz_commands.btn_quiz_replay_callback, pattern=f"^{QUIZ_REPLAY_CALLBACK_PREFIX}")
        )
        self.application.add_handler(CallbackQueryHandler(self.quiz_commands.btn_city_super_tip_callback, pattern="^citysuprtip:"))
        self.application.add_handler(CallbackQueryHandler(self.quiz_commands.btn_city_answer_callback, pattern="^cityanswer:"))
        self.application.add_handler(
            CallbackQueryHandler(self.tournament_commands.btn_tournament_lobby_callback, pattern=f"^{TOURNAMENT_LOBBY_CALLBACK_PREFIX}")
        )
        self.application.add_handler(CallbackQueryHandler(self.tournament_commands.btn_poker_callback, pattern=f"^{POKER_CALLBACK_PREFIX}"))
        self.application.add_handler(
            CallbackQueryHandler(self.quiz_commands.btn_wordle_surrender_callback, pattern=f"^{WORDLE_SURRENDER_CALLBACK_PREFIX}")
        )
        self.application.add_handler(
            CallbackQueryHandler(self.quiz_commands.btn_wordle_tip_callback, pattern=f"^{WORDLE_TIP_CALLBACK_PREFIX}")
        )
        self.application.add_handler(CallbackQueryHandler(self.chat_commands.btn_recap_callback, pattern=f"^{RECAP_CALLBACK_PREFIX}"))
        self.application.add_handler(
            CallbackQueryHandler(self.credit_commands.btn_betstats_callback, pattern=f"^{BETSTATS_CALLBACK_PREFIX}")
        )
        self.application.add_handler(
            CallbackQueryHandler(self.credit_commands.btn_roulette_callback, pattern=f"^{ROULETTE_CALLBACK_PREFIX}")
        )
        self.application.add_handler(CallbackQueryHandler(self.quiz_commands.btn_quiz_callback))
        self.application.add_handler(MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_map_quiz_answer), group=1)
        self.application.add_handler(MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_flag_quiz_answer), group=3)
        self.application.add_handler(
            MessageHandler(filters.TEXT & (~filters.COMMAND), self.tournament_commands.handle_tournament_message), group=2
        )
        self.application.add_handler(
            MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_capital_quiz_answer), group=4
        )
        self.application.add_handler(
            MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_top_countries_answer), group=5
        )
        self.application.add_handler(MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_city_quiz_answer), group=6)
        self.application.add_handler(
            MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_top_cities_answer), group=7
        )
        self.application.add_handler(MessageHandler(filters.TEXT & (~filters.COMMAND), self.quiz_commands.handle_wordle_answer), group=8)
        self.application.add_handler(
            MessageHandler(filters.TEXT & (~filters.COMMAND), self.credit_commands.handle_roulette_custom_amount_message), group=9
        )

    def get_commands_map(self):
        return {
            "all": self.core_commands.cmd_all,
            "ozjasz": self.core_commands.cmd_ozjasz,
            "europejskafirma": self.core_commands.cmd_europejskafirma,
            "boczek": self.core_commands.cmd_boczek,
            "bartosiak": self.core_commands.cmd_bartosiak,
            "tvp": self.core_commands.cmd_tvp,
            "tvp_latest": self.core_commands.cmd_tvp_latest,
            "tusk": self.core_commands.cmd_tusk,
            "walesa": self.core_commands.cmd_walesa,
            "starababa": self.core_commands.cmd_are_you_lucky_today,
            "help": self.core_commands.cmd_help,
            "bible": lambda update, context: self.core_commands.cmd_bible(update, context, self.bot_state),
            "koran": lambda update, context: self.core_commands.cmd_quran(update, context, self.bot_state),
            "handlowa": self.core_commands.cmd_show_shopping_sundays,
            "biblestats": self.core_commands.cmd_bible_stats,
            "remindme": self.core_commands.cmd_remind_me,
            "remind": self.chat_commands.cmd_remind,
            "commands": self.chat_commands.cmd_command_usage,
            "summary": self.chat_commands.cmd_summary,
            "kiepscy": self.core_commands.cmd_kiepscy,
            "kiepscyurl": self.core_commands.cmd_kiepscyurl,
            "getcredits": self.credit_commands.cmd_get_credits,
            "gift": self.credit_commands.cmd_gift_credits,
            "creditleaderboard": self.credit_commands.cmd_show_credit_leaderboard,
            "betleaderboard": self.credit_commands.cmd_show_top_bet_leaderboard,
            "betstats": self.credit_commands.cmd_bet_stats,
            "stealleaderboard": self.credit_commands.cmd_show_steal_leaderboard,
            "bet": self.credit_commands.cmd_bet,
            "steal": self.credit_commands.cmd_steal_credits,
            "stealgraph": self.credit_commands.cmd_steal_graph,
            "quiz": self.quiz_commands.cmd_quiz,
            "guesscity": self.quiz_commands.cmd_guess_city,
            "guess_city": self.quiz_commands.cmd_guess_city,
            "guessperson": self.quiz_commands.cmd_guess_person_on_a_map,
            "guessflag": self.quiz_commands.cmd_guess_flag,
            "guess_flag": self.quiz_commands.cmd_guess_flag,
            "guesscapital": self.quiz_commands.cmd_guess_capital,
            "guess_capital": self.quiz_commands.cmd_guess_capital,
            "guesstopcountries": self.quiz_commands.cmd_guess_top_countries,
            "guess_top_countries": self.quiz_commands.cmd_guess_top_countries,
            "guesstopcities": self.quiz_commands.cmd_guess_top_cities,
            "guess_top_cities": self.quiz_commands.cmd_guess_top_cities,
            "topcities": self.quiz_commands.cmd_guess_top_cities,
            "wordle": self.quiz_commands.cmd_wordle,
            "tournament": self.tournament_commands.cmd_tournament,
            "poker": self.tournament_commands.cmd_poker,
            "topmessages": lambda update, context: self.chat_commands.cmd_messages_by_reactions(update, context, EmojiType.ALL),
            "sadmessages": lambda update, context: self.chat_commands.cmd_messages_by_reactions(update, context, EmojiType.NEGATIVE),
            "topmemes": lambda update, context: self.chat_commands.cmd_media_by_reactions(
                update, context, MessageType.IMAGE, EmojiType.ALL
            ),
            "sadmemes": lambda update, context: self.chat_commands.cmd_media_by_reactions(
                update, context, MessageType.IMAGE, EmojiType.NEGATIVE
            ),
            "topvideos": lambda update, context: self.chat_commands.cmd_media_by_reactions(
                update, context, MessageType.VIDEO, EmojiType.ALL
            ),
            "topgifs": lambda update, context: self.chat_commands.cmd_media_by_reactions(update, context, MessageType.GIF, EmojiType.ALL),
            "topaudio": lambda update, context: self.chat_commands.cmd_media_by_reactions(
                update, context, MessageType.AUDIO, EmojiType.ALL
            ),
            "recap": lambda update, context: self.chat_commands.cmd_recap(update, context, EmojiType.ALL),
            "rewind": lambda update, context: self.chat_commands.cmd_recap(update, context, EmojiType.ALL),
            "sadrecap": lambda update, context: self.chat_commands.cmd_recap(update, context, EmojiType.NEGATIVE),
            "lastmessages": self.chat_commands.cmd_last_messages,
            "displayusers": self.chat_commands.cmd_display_users,
            "setusername": self.chat_commands.cmd_set_username,
            "addnickname": self.chat_commands.cmd_add_nickname,
            "fun": self.chat_commands.cmd_fun,
            "wholesome": self.chat_commands.cmd_wholesome,
            "funchart": self.chat_commands.cmd_funchart,
            "spamchart": self.chat_commands.cmd_spamchart,
            "topicispamchart": self.chat_commands.cmd_topicispamchart,
            "likechart": self.chat_commands.cmd_likechart,
            "commandschart": self.chat_commands.cmd_command_usage_chart,
            "monologuechart": self.chat_commands.cmd_monologuechart,
            "relgraph": self.chat_commands.cmd_relationship_graph,
            "cwel": self.chat_commands.cmd_cwel,
            "topcwel": self.chat_commands.cmd_topcwel,
            "wordstats": self.chat_commands.cmd_wordstats,
            "play": self.chat_commands.cmd_play,
        }

    def validate_command(self):
        """Decorator to log command executions and timestamps."""

        def decorator(func):
            @wraps(func)
            async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
                src_chat_id = update.message.chat_id
                first_name = update.message.from_user.first_name
                last_name = update.message.from_user.last_name
                user_id = update.message.from_user.id
                user_name = core_utils.get_username(first_name, last_name)

                if src_chat_id not in self.allowed_chat_ids:
                    error = "You cannot use this bot in your channel, sorry! :("
                    log.info(f"Attempted bot usage from chat: [{src_chat_id}] by user: {user_name} ({user_id}). Access denied.")
                    await context.bot.send_message(chat_id=update.effective_chat.id, text=error)
                    return

                log.info(f"Attempted bot usage from chat: [{src_chat_id}] by user: {user_name} ({user_id}). Access approved.")

                return await func(update, context, *args, **kwargs)

            return wrapper

        return decorator

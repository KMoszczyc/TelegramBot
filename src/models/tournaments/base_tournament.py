import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from src.config.constants import MIN_TOURNAMENT_PLAYERS
from src.config.enums import CreditActionType, TournamentState, TournamentType
from src.core.credit_amount import CreditAmount


@dataclass
class TournamentPlayer:
    user_id: int
    username: str
    is_host: bool
    tournament_credits: int
    correct_bets: int = 0
    total_bets: int = 0
    bet_history: list[Any] = field(default_factory=list)
    is_bot: bool = False


@dataclass
class RoundResult:
    user_id: int
    username: str
    bet_type: Any
    bet_size: int
    won: bool
    credit_change: int
    tournament_credits_after: int


class BaseTournament(ABC):
    """Abstract base for multiplayer tournament games."""

    def __init__(
        self,
        chat_id: int,
        thread_id: int,
        host_user_id: int,
        host_username: str,
        credits_obj,
        buy_in: int,
        max_rounds: int,
        game_results=None,
    ):
        self.chat_id = chat_id
        self.thread_id = thread_id
        self.credits = credits_obj
        self.buy_in = buy_in
        self.max_rounds = max_rounds
        self.host_user_id = host_user_id
        self.game_results = game_results
        self.round_number = 0
        self.state = TournamentState.JOINING
        self.players: dict[int, TournamentPlayer] = {}
        self.last_activity_time: float = time.time()
        self._add_host(host_user_id, host_username)

    @property
    def is_active(self) -> bool:
        return self.state != TournamentState.FINISHED

    def touch_activity(self) -> None:
        self.last_activity_time = time.time()

    def is_stale(self, timeout_seconds: float = 180.0) -> bool:
        return (time.time() - self.last_activity_time) > timeout_seconds

    @property
    @abstractmethod
    def tournament_type(self) -> TournamentType:
        ...

    @abstractmethod
    def handle_game_message(self, user_id: int, text: str) -> str | None:
        ...

    @abstractmethod
    def resolve_round(self) -> str:
        ...

    @abstractmethod
    def format_header(self) -> str:
        ...

    @abstractmethod
    def get_final_results(self) -> str:
        """Returns the formatted final results message."""
        ...

    @abstractmethod
    def get_tournament_stats(self) -> str:
        ...

    max_players: int | None = None

    def _create_player(self, user_id: int, username: str, is_host: bool) -> TournamentPlayer:
        return TournamentPlayer(user_id=user_id, username=username, is_host=is_host, tournament_credits=self.buy_in)

    def _add_host(self, user_id: int, username: str):
        self._deduct_buy_in(user_id)
        self.players[user_id] = self._create_player(user_id=user_id, username=username, is_host=True)

    def add_player(self, user_id: int, username: str) -> tuple[str, bool]:
        if self.state != TournamentState.JOINING:
            return "Tournament is not accepting players right now.", False

        if user_id in self.players:
            return "You already joined this tournament.", False

        if self.max_players is not None and len(self.players) >= self.max_players:
            return f"Table is full (max *{self.max_players}* players).", False

        if user_id not in self.credits.credits or self.credits.credits[user_id] < self.buy_in:
            current = self.credits.credits.get(user_id, 0)
            return (
                f"Not enough credits. You have *{CreditAmount.format_credit_amount(current)}* but the buy-in is "
                f"*{CreditAmount.format_credit_amount(self.buy_in)}*.",
                False,
            )

        self._deduct_buy_in(user_id)
        self.players[user_id] = self._create_player(user_id=user_id, username=username, is_host=False)
        return f"*{username}* joined the tournament! [{len(self.players)} players]", True

    def _deduct_buy_in(self, user_id: int):
        self.credits.credits[user_id] -= self.buy_in
        self.credits.update_credit_history(user_id, -self.buy_in, CreditActionType.TOURNAMENT)

    def has_enough_players(self) -> bool:
        return len(self.players) >= MIN_TOURNAMENT_PLAYERS

    def cancel_and_refund(self, reason: str = "Not enough players joined. Tournament cancelled, buy-ins refunded.") -> str:
        for player in self.players.values():
            if player.is_bot:
                continue
            self.credits.credits[player.user_id] += self.buy_in
            self.credits.update_credit_history(player.user_id, self.buy_in, CreditActionType.TOURNAMENT)
        self.state = TournamentState.FINISHED
        return reason

    def start_betting_round(self) -> str:
        self.round_number += 1
        self.state = TournamentState.BETTING
        return self._format_round_start()

    def _format_round_start(self) -> str:
        return "Place your bets!"

    def get_standings(self) -> str:
        sorted_players = sorted(self.players.values(), key=lambda p: p.tournament_credits, reverse=True)
        lines = ["*Standings:*"]
        for i, p in enumerate(sorted_players, 1):
            status = "" if p.tournament_credits > 0 else " 💀"
            lines.append(f"{i}. {p.username}: *{CreditAmount.format_credit_amount(p.tournament_credits)}* credits{status}")
        return "\n".join(lines)

    def get_active_player_count(self) -> int:
        return sum(1 for p in self.players.values() if p.tournament_credits > 0)

    def is_last_round(self) -> bool:
        return self.round_number >= self.max_rounds or self.get_active_player_count() == 0

    def get_ranking(self) -> list[TournamentPlayer]:
        return sorted(self.players.values(), key=lambda p: p.tournament_credits, reverse=True)

    def _get_penalized_players(self) -> tuple[set[int], set[int]]:
        no_bet_user_ids = {p.user_id for p in self.players.values() if p.total_bets == 0}
        mirror_user_ids = set()
        active_players = [p for p in self.players.values() if p.total_bets > 0 and len(p.bet_history) > 0]
        for i, p1 in enumerate(active_players):
            for p2 in active_players[i + 1 :]:
                if p1.bet_history == p2.bet_history:
                    mirror_user_ids.add(p1.user_id)
                    mirror_user_ids.add(p2.user_id)
        return no_bet_user_ids, mirror_user_ids

    def get_daily_multiplier_hint(self, user_id: int) -> str:
        """Return an optional lobby/join hint about the player's daily multiplier status."""
        return ""

    def _get_player_multiplier(self, player: TournamentPlayer, rank: int, total_players: int) -> float:
        """Return the effective final multiplier for a specific player."""
        return self._get_multiplier(rank, total_players)

    def _get_player_status_note(self, player: TournamentPlayer, no_bet_user_ids: set[int], mirror_user_ids: set[int]) -> str:
        """Return an inline note appended to a player's final standing line."""
        if player.user_id in no_bet_user_ids:
            return " ⚠️ NO BETS PENALTY"
        if player.user_id in mirror_user_ids:
            return " ⚠️ MIRROR BETS PENALTY"
        return ""

    def _get_extra_finish_notes(self, no_bet_user_ids: set[int], mirror_user_ids: set[int]) -> list[str]:
        """Return footer notes shown at the bottom of the final standings."""
        notes = []
        if no_bet_user_ids:
            notes.append("⚠️ *Note:* Players who placed no bets received last place multipliers.")
        if mirror_user_ids:
            notes.append("⚠️ *Note:* Players who mirrored identical bets in all rounds received last place multipliers.")
        return notes

    def _resolve_ranked_multipliers(self) -> tuple[list[tuple[TournamentPlayer, int, float]], set[int], set[int]]:
        """Compute (player, 0-based place, multiplier) for each ranked player."""
        ranking = self.get_ranking()
        n = len(ranking)
        no_bet_user_ids, mirror_user_ids = self._get_penalized_players()
        last_place_multiplier = self._get_multiplier(n - 1, n)

        resolved: list[tuple[TournamentPlayer, int, float]] = []
        place = 0
        for i, player in enumerate(ranking):
            if i == 0 or ranking[i - 1].tournament_credits != player.tournament_credits:
                place = i
            if player.user_id in no_bet_user_ids or player.user_id in mirror_user_ids:
                multiplier = last_place_multiplier
            else:
                multiplier = self._get_player_multiplier(player, place, n)
            resolved.append((player, place, multiplier))

        return resolved, no_bet_user_ids, mirror_user_ids

    def apply_final_multipliers(self) -> dict[int, int]:
        """Returns {user_id: real_credit_payout} after applying placement multipliers.
        Tied players share the highest multiplier among their tied positions.
        """
        resolved, _, _ = self._resolve_ranked_multipliers()
        return {
            player.user_id: CreditAmount.floor_credit_amount(player.tournament_credits, multiplier) for player, _, multiplier in resolved
        }

    @staticmethod
    def _get_multiplier(rank: int, total_players: int) -> float:
        if total_players == 2:
            return 2.0 if rank == 0 else 0.5
        if rank == 0:
            return 3.0
        elif rank == 1:
            return 1.5
        elif rank == total_players - 1:
            return 0.5
        return 1.0

    def distribute_payouts(self, payouts: dict[int, int]):
        for user_id, payout in payouts.items():
            if user_id in self.players and self.players[user_id].is_bot:
                continue
            self.credits.credits[user_id] += payout
            self.credits.update_credit_history(user_id, payout, CreditActionType.TOURNAMENT)

    def finish(self) -> str:
        self.state = TournamentState.FINISHED
        resolved, no_bet_user_ids, mirror_user_ids = self._resolve_ranked_multipliers()
        payouts = {
            player.user_id: CreditAmount.floor_credit_amount(player.tournament_credits, multiplier) for player, _, multiplier in resolved
        }
        self.distribute_payouts(payouts)
        if self.game_results is not None:
            self.game_results.record_tournament_results(
                tournament_type=self.tournament_type.value,
                resolved=resolved,
                payouts=payouts,
                buy_in=self.buy_in,
                rounds_played=self.round_number,
                thread_id=self.thread_id,
                no_bet_user_ids=no_bet_user_ids,
                mirror_user_ids=mirror_user_ids,
            )

        lines = [f"{self.format_header()}\n", "*🏆 Final Results:*\n"]
        for player, place, multiplier in resolved:
            payout = payouts[player.user_id]
            accuracy = f"{player.correct_bets}/{player.total_bets}" if player.total_bets > 0 else "0/0"
            medal = self._get_medal(place + 1)
            status_note = self._get_player_status_note(player, no_bet_user_ids, mirror_user_ids)

            lines.append(
                f"{medal} *{place + 1}.* {player.username} — *{CreditAmount.format_credit_amount(player.tournament_credits)}* credits "
                f"(x{multiplier} → *{CreditAmount.format_credit_amount(payout)}*) | Accuracy: {accuracy}{status_note}"
            )

        extra_notes = self._get_extra_finish_notes(no_bet_user_ids, mirror_user_ids)
        if extra_notes:
            lines.append("\n" + "\n".join(extra_notes))

        lines.append(f"\n{self.get_tournament_stats()}")

        return "\n".join(lines)

    @staticmethod
    def _get_medal(place: int) -> str:
        return {1: "🥇", 2: "🥈", 3: "🥉"}.get(place, "▪️")

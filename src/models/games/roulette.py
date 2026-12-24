import html
import random
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum

import pandas as pd
from telegram import InlineKeyboardButton, InlineKeyboardMarkup

from src.config.constants import ROULETTE_CALLBACK_PREFIX, ROULETTE_COLORS, ROULETTE_NUMBERS
from src.config.enums import CreditActionType, ErrorMessage, RouletteBetType
from src.core.credit_amount import CreditAmount, CreditAmountAll

pd.options.mode.chained_assignment = None
pd.set_option("display.max_columns", None)
pd.set_option("display.max_rows", None)
pd.set_option("display.width", 1000)

UNDO_STACK_MAX_SIZE = 50
LEGACY_EVEN_MONEY_TYPES = {
    RouletteBetType.RED,
    RouletteBetType.BLACK,
    RouletteBetType.ODD,
    RouletteBetType.EVEN,
    RouletteBetType.HIGH,
    RouletteBetType.LOW,
}


class RouletteInputMode(str, Enum):
    """Input allocation mode for an interactive roulette slip."""

    SPLIT = "split"
    CHIPS = "chips"


class RouletteTab(str, Enum):
    """Active button tab on an interactive roulette slip."""

    OUTSIDE = "out"
    NUMBERS = "num"


class RouletteSessionPhase(str, Enum):
    """Lifecycle phase of an interactive roulette session."""

    BETTING = "betting"
    SPINNING = "spinning"
    FINISHED = "finished"
    CLOSED = "closed"


class ChipPreset(str, Enum):
    """Selectable chip/pool preset buttons."""

    C100 = "100"
    C1K = "1k"
    C10K = "10k"
    P10 = "10p"
    P25 = "25p"
    MAX = "max"
    CUSTOM = "cus"


_FIXED_CHIP_VALUES: dict[ChipPreset, int] = {
    ChipPreset.C100: 100,
    ChipPreset.C1K: 1_000,
    ChipPreset.C10K: 10_000,
}

_DOZEN_ALIASES: dict[str, int] = {
    "d1": 1,
    "1st12": 1,
    "1-12": 1,
    "dozen1": 1,
    "d2": 2,
    "2nd12": 2,
    "13-24": 2,
    "dozen2": 2,
    "d3": 3,
    "3rd12": 3,
    "25-36": 3,
    "dozen3": 3,
}

_COLUMN_ALIASES: dict[str, int] = {
    "c1": 1,
    "col1": 1,
    "column1": 1,
    "c2": 2,
    "col2": 2,
    "column2": 2,
    "c3": 3,
    "col3": 3,
    "column3": 3,
}

_SIMPLE_PLACEMENT_ALIASES: dict[str, RouletteBetType] = {
    "red": RouletteBetType.RED,
    "black": RouletteBetType.BLACK,
    "green": RouletteBetType.GREEN,
    "odd": RouletteBetType.ODD,
    "even": RouletteBetType.EVEN,
    "low": RouletteBetType.LOW,
    "1-18": RouletteBetType.LOW,
    "high": RouletteBetType.HIGH,
    "19-36": RouletteBetType.HIGH,
}

_DOZEN_LABELS: dict[int, str] = {
    1: "1st 12 (1-12)",
    2: "2nd 12 (13-24)",
    3: "3rd 12 (25-36)",
}

_DOZEN_SHORT_LABELS: dict[int, str] = {
    1: "1st 12",
    2: "2nd 12",
    3: "3rd 12",
}


def number_color_dot(n: int) -> str:
    """Return the color emoji dot for a roulette wheel number."""
    if 0 <= n < len(ROULETTE_COLORS):
        color = ROULETTE_COLORS[n]
        if color == "green":
            return "🟢"
        if color == "red":
            return "🔴"
    return "⚫"


def _format_compact_button_amount(amount: int) -> str:
    """Format a positive credit amount compactly for inline keyboard button labels."""
    abs_val = abs(int(amount))
    if abs_val >= 1_000_000_000_000:
        scaled = abs_val / 1_000_000_000_000
        return f"{scaled:.0f}T" if scaled >= 10 or abs_val % 1_000_000_000_000 == 0 else f"{scaled:.1f}T"
    if abs_val >= 1_000_000_000:
        scaled = abs_val / 1_000_000_000
        return f"{scaled:.0f}B" if scaled >= 10 or abs_val % 1_000_000_000 == 0 else f"{scaled:.1f}B"
    if abs_val >= 1_000_000:
        scaled = abs_val / 1_000_000
        return f"{scaled:.0f}M" if scaled >= 10 or abs_val % 1_000_000 == 0 else f"{scaled:.1f}M"
    if abs_val >= 1_000:
        scaled = abs_val / 1_000
        return f"{scaled:.0f}k" if scaled >= 10 or abs_val % 1_000 == 0 else f"{scaled:.1f}k"
    return str(abs_val)


@dataclass(frozen=True)
class RoulettePlacement:
    """Canonical representation of a single roulette bet placement."""

    bet_type: RouletteBetType
    target: int | None = None

    @property
    def payout_multiplier(self) -> int:
        """Return the profit multiplier on a winning spin (excluding original stake)."""
        if self.bet_type in {RouletteBetType.GREEN, RouletteBetType.SINGLE_NUMBER}:
            return 35
        if self.bet_type in {RouletteBetType.DOZEN, RouletteBetType.COLUMN}:
            return 2
        return 1

    @property
    def key(self) -> str:
        """Return a compact identifier suitable for callback_data and metadata."""
        if self.bet_type == RouletteBetType.DOZEN and self.target in {1, 2, 3}:
            return f"d{self.target}"
        if self.bet_type == RouletteBetType.COLUMN and self.target in {1, 2, 3}:
            return f"c{self.target}"
        if self.bet_type == RouletteBetType.SINGLE_NUMBER and self.target is not None:
            return f"n{self.target}"
        return self.bet_type.value

    @property
    def display_label(self) -> str:
        """Return a human-readable label for message text summaries."""
        match self.bet_type:
            case RouletteBetType.RED:
                return "🔴 Red"
            case RouletteBetType.BLACK:
                return "⚫ Black"
            case RouletteBetType.GREEN:
                return "🟢 0 (Green)"
            case RouletteBetType.ODD:
                return "Odd"
            case RouletteBetType.EVEN:
                return "Even"
            case RouletteBetType.LOW:
                return "Low (1-18)"
            case RouletteBetType.HIGH:
                return "High (19-36)"
            case RouletteBetType.DOZEN if self.target in _DOZEN_LABELS:
                return _DOZEN_LABELS[self.target]
            case RouletteBetType.COLUMN if self.target in {1, 2, 3}:
                return f"Col {self.target}"
            case RouletteBetType.SINGLE_NUMBER if self.target is not None:
                return f"{number_color_dot(self.target)} #{self.target}"
            case _:
                return self.bet_type.value

    def evaluate(self, rolled_number: int) -> tuple[bool, int]:
        """Evaluate this placement against rolled_number, returning (won, net_multiplier)."""
        won = False
        match self.bet_type:
            case RouletteBetType.RED:
                won = 0 <= rolled_number < len(ROULETTE_COLORS) and ROULETTE_COLORS[rolled_number] == "red"
            case RouletteBetType.BLACK:
                won = 0 <= rolled_number < len(ROULETTE_COLORS) and ROULETTE_COLORS[rolled_number] == "black"
            case RouletteBetType.GREEN:
                won = rolled_number == 0
            case RouletteBetType.ODD:
                won = rolled_number != 0 and rolled_number % 2 == 1
            case RouletteBetType.EVEN:
                won = rolled_number != 0 and rolled_number % 2 == 0
            case RouletteBetType.LOW:
                won = 1 <= rolled_number <= 18
            case RouletteBetType.HIGH:
                won = 19 <= rolled_number <= 36
            case RouletteBetType.DOZEN:
                if self.target == 1:
                    won = 1 <= rolled_number <= 12
                elif self.target == 2:
                    won = 13 <= rolled_number <= 24
                elif self.target == 3:
                    won = 25 <= rolled_number <= 36
            case RouletteBetType.COLUMN:
                if rolled_number > 0 and self.target in {1, 2, 3}:
                    expected_mod = 0 if self.target == 3 else self.target
                    won = rolled_number % 3 == expected_mod
            case RouletteBetType.SINGLE_NUMBER:
                won = self.target is not None and rolled_number == self.target
        return won, self.payout_multiplier if won else -1

    def to_metadata_dict(
        self,
        stake: int,
        *,
        won: bool | None = None,
        net_change: int | None = None,
    ) -> dict:
        """Serialize this placement and stake for credit_history metadata."""
        payload: dict = {"key": self.key, "bet_type": self.bet_type.value, "stake": int(stake)}
        if self.target is not None:
            payload["target"] = self.target
        if won is not None:
            payload["won"] = bool(won)
        if net_change is not None:
            payload["net"] = int(net_change)
        return payload


def parse_placement(token: str) -> RoulettePlacement | None:
    """Parse a placement alias or callback key into a canonical RoulettePlacement.

    Number 0 is unified with RouletteBetType.GREEN.
    """
    normalized = token.strip().lower()
    if not normalized:
        return None

    if normalized in _SIMPLE_PLACEMENT_ALIASES:
        return RoulettePlacement(_SIMPLE_PLACEMENT_ALIASES[normalized])
    if normalized in _DOZEN_ALIASES:
        return RoulettePlacement(RouletteBetType.DOZEN, _DOZEN_ALIASES[normalized])
    if normalized in _COLUMN_ALIASES:
        return RoulettePlacement(RouletteBetType.COLUMN, _COLUMN_ALIASES[normalized])

    num_str = normalized[1:] if normalized.startswith(("n", "#")) else normalized
    if num_str.isdigit():
        num = int(num_str)
        if num == 0:
            return RoulettePlacement(RouletteBetType.GREEN)
        if 1 <= num <= 36:
            return RoulettePlacement(RouletteBetType.SINGLE_NUMBER, num)

    return None


def placement_from_metadata_dict(data: object) -> tuple[RoulettePlacement | None, int]:
    """Reconstruct (RoulettePlacement, stake) from a credit_history metadata entry."""
    if not isinstance(data, dict):
        return None, 0

    raw_stake = data.get("stake")
    try:
        stake = int(raw_stake)
    except (TypeError, ValueError):
        return None, 0
    if stake <= 0:
        return None, 0

    raw_key = data.get("key")
    if isinstance(raw_key, str):
        parsed = parse_placement(raw_key)
        if parsed is not None:
            return parsed, stake

    raw_type = data.get("bet_type")
    if not isinstance(raw_type, str):
        return None, 0
    bt_str = raw_type.strip().lower()
    target = data.get("target")
    try:
        target_int = int(target) if target is not None else None
    except (TypeError, ValueError):
        target_int = None

    if bt_str == RouletteBetType.SINGLE_NUMBER.value:
        if target_int == 0:
            return RoulettePlacement(RouletteBetType.GREEN), stake
        if target_int is not None and 1 <= target_int <= 36:
            return RoulettePlacement(RouletteBetType.SINGLE_NUMBER, target_int), stake
        return None, 0
    if bt_str == RouletteBetType.DOZEN.value and target_int in {1, 2, 3}:
        return RoulettePlacement(RouletteBetType.DOZEN, target_int), stake
    if bt_str == RouletteBetType.COLUMN.value and target_int in {1, 2, 3}:
        return RoulettePlacement(RouletteBetType.COLUMN, target_int), stake

    parsed = parse_placement(bt_str)
    if parsed is not None:
        return parsed, stake
    return None, 0


@dataclass(frozen=True)
class BetInvocation:
    """Parsed /bet command invocation routing descriptor."""

    kind: str
    mode: RouletteInputMode = RouletteInputMode.CHIPS
    pool_amount: int = 0
    pool_is_all_in: bool = False
    raw_bet_type: str = ""
    bet_size: int = 0
    is_all_in: bool = False
    error: str = ""


def parse_bet_invocation(args: list[str], user_balance: int) -> BetInvocation:
    """Parse /bet command arguments into an interactive slip, instant spin, or error."""
    if len(args) == 0:
        if user_balance <= 0:
            return BetInvocation(kind="error", error=ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value)
        return BetInvocation(kind="open_slip", mode=RouletteInputMode.CHIPS, pool_amount=0, pool_is_all_in=False)

    if len(args) == 1:
        token = args[0].strip()
        try:
            parsed = CreditAmount.parse_credit_amount(token, allow_all=True)
        except ValueError as error:
            if parse_placement(token) is not None:
                return BetInvocation(kind="error", error="Missing bet amount. Usage: /bet <type> <amount> or /bet <amount>")
            return BetInvocation(kind="error", error=str(error))

        try:
            resolved = CreditAmount.resolve_credit_amount(parsed, all_amount=user_balance)
        except ValueError as error:
            if isinstance(parsed, CreditAmountAll) and user_balance <= 0:
                return BetInvocation(kind="error", error=ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value)
            return BetInvocation(kind="error", error=str(error))

        if resolved <= 0 or resolved > user_balance:
            return BetInvocation(kind="error", error=ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value)

        return BetInvocation(
            kind="open_slip",
            mode=RouletteInputMode.SPLIT,
            pool_amount=resolved,
            pool_is_all_in=isinstance(parsed, CreditAmountAll),
        )

    if len(args) == 2:
        raw_bet_type = args[0].strip().lower()
        amount_token = args[1].strip()
        try:
            parsed = CreditAmount.parse_credit_amount(amount_token, allow_all=True)
            resolved = CreditAmount.resolve_credit_amount(parsed, all_amount=user_balance)
        except ValueError as error:
            return BetInvocation(kind="error", error=str(error))

        is_all_in = isinstance(parsed, CreditAmountAll) or (resolved == user_balance and resolved > 0)
        return BetInvocation(
            kind="instant_spin",
            raw_bet_type=raw_bet_type,
            bet_size=resolved,
            is_all_in=is_all_in,
        )

    return BetInvocation(kind="error", error="Invalid number of arguments. Usage: /bet, /bet <amount>, or /bet <type> <amount>")


@dataclass(frozen=True)
class PlacementSpinOutcome:
    """Outcome of a single placement within a roulette spin."""

    placement: RoulettePlacement
    stake: int
    won: bool
    net_change: int


@dataclass(frozen=True)
class MultiBetSpinResult:
    """Aggregate result of evaluating one or more placements against a single wheel roll."""

    ok: bool
    error_message: str = ""
    rolled_number: int = 0
    rolled_color: str = "green"
    total_staked: int = 0
    base_credit_change: int = 0
    is_all_in: bool = False
    summary_bet_type: RouletteBetType = RouletteBetType.NONE
    outcomes: list[PlacementSpinOutcome] = field(default_factory=list)


@dataclass
class _SessionSnapshot:
    """Immutable-style snapshot used by the roulette slip undo stack."""

    mode: RouletteInputMode
    pool_amount: int
    pool_is_all_in: bool
    selected_placements: list[RoulettePlacement]
    chip_stakes: OrderedDict[RoulettePlacement, int]
    active_chip: ChipPreset
    custom_chip_value: int | None


@dataclass
class RouletteSession:
    """In-memory state for a user's interactive /bet roulette slip."""

    session_id: str
    chat_id: int
    thread_id: int | None
    user_id: int
    username: str
    mode: RouletteInputMode = RouletteInputMode.CHIPS
    tab: RouletteTab = RouletteTab.OUTSIDE
    phase: RouletteSessionPhase = RouletteSessionPhase.BETTING
    message_id: int | None = None
    pool_amount: int = 0
    pool_is_all_in: bool = False
    selected_placements: list[RoulettePlacement] = field(default_factory=list)
    chip_stakes: OrderedDict[RoulettePlacement, int] = field(default_factory=OrderedDict)
    active_chip: ChipPreset = ChipPreset.C1K
    custom_chip_value: int | None = None
    awaiting_custom_amount: bool = False
    undo_stack: list[_SessionSnapshot] = field(default_factory=list)
    last_stakes: list[tuple[RoulettePlacement, int]] = field(default_factory=list)
    updated_at: float = field(default_factory=time.time)

    @classmethod
    def create(
        cls,
        *,
        chat_id: int,
        thread_id: int | None,
        user_id: int,
        username: str,
        mode: RouletteInputMode = RouletteInputMode.CHIPS,
        pool_amount: int = 0,
        pool_is_all_in: bool = False,
    ) -> "RouletteSession":
        """Create a new interactive roulette session with a short unique id."""
        return cls(
            session_id=uuid.uuid4().hex[:8],
            chat_id=chat_id,
            thread_id=thread_id,
            user_id=user_id,
            username=username,
            mode=mode,
            pool_amount=pool_amount,
            pool_is_all_in=pool_is_all_in,
        )

    def touch(self) -> None:
        """Refresh the session activity timestamp."""
        self.updated_at = time.time()

    def _push_undo(self) -> None:
        self.undo_stack.append(
            _SessionSnapshot(
                mode=self.mode,
                pool_amount=self.pool_amount,
                pool_is_all_in=self.pool_is_all_in,
                selected_placements=list(self.selected_placements),
                chip_stakes=OrderedDict(self.chip_stakes),
                active_chip=self.active_chip,
                custom_chip_value=self.custom_chip_value,
            )
        )
        if len(self.undo_stack) > UNDO_STACK_MAX_SIZE:
            self.undo_stack.pop(0)

    def effective_pool(self, wallet_balance: int) -> int:
        """Return the active pool size for Split mode given current wallet_balance."""
        if self.pool_is_all_in:
            return max(0, int(wallet_balance))
        return max(0, int(self.pool_amount))

    def get_resolved_stakes(self, wallet_balance: int) -> list[tuple[RoulettePlacement, int]]:
        """Return ordered (placement, stake) pairs for the current slip state."""
        if self.mode == RouletteInputMode.CHIPS:
            return [(p, amt) for p, amt in self.chip_stakes.items() if amt > 0]

        count = len(self.selected_placements)
        pool = self.effective_pool(wallet_balance)
        if count == 0 or pool < count:
            return []

        base, rem = divmod(pool, count)
        return [(placement, base + (1 if idx < rem else 0)) for idx, placement in enumerate(self.selected_placements)]

    def get_stake_map(self, wallet_balance: int) -> dict[RoulettePlacement, int]:
        """Return a dict mapping each selected placement to its resolved stake."""
        return dict(self.get_resolved_stakes(wallet_balance))

    def get_total_staked(self, wallet_balance: int) -> int:
        """Return total credits currently allocated on the slip."""
        return sum(stake for _, stake in self.get_resolved_stakes(wallet_balance))

    def get_chip_value(self, wallet_balance: int, preset: ChipPreset | None = None) -> int:
        """Resolve a chip preset to a positive credit amount given current wallet_balance."""
        target = preset if preset is not None else self.active_chip
        if target in _FIXED_CHIP_VALUES:
            return _FIXED_CHIP_VALUES[target]
        if target == ChipPreset.P10:
            return max(1, wallet_balance // 10) if wallet_balance > 0 else 0
        if target == ChipPreset.P25:
            return max(1, wallet_balance // 4) if wallet_balance > 0 else 0
        if target == ChipPreset.MAX:
            if self.mode == RouletteInputMode.CHIPS:
                used = sum(self.chip_stakes.values())
                return max(0, wallet_balance - used)
            return max(0, wallet_balance)
        if target == ChipPreset.CUSTOM:
            return max(0, int(self.custom_chip_value or 0))
        return 0

    def handle_betting_action(self, action: str, payload: str, wallet_balance: int) -> tuple[bool, str | None]:
        """Mutate session state for a button action, returning (changed, toast_message)."""
        if action == "tab":
            target_tab = RouletteTab.OUTSIDE if payload == RouletteTab.OUTSIDE.value else RouletteTab.NUMBERS
            if self.tab == target_tab:
                return False, None
            self.tab = target_tab
            return True, None

        if action == "mode":
            self._push_undo()
            self.awaiting_custom_amount = False
            if self.mode == RouletteInputMode.SPLIT:
                resolved = self.get_resolved_stakes(wallet_balance)
                self.chip_stakes = OrderedDict(resolved)
                self.mode = RouletteInputMode.CHIPS
                return True, "Switched to Chip mode (stakes kept)."

            self.selected_placements = list(self.chip_stakes.keys())
            chip_total = sum(self.chip_stakes.values())
            if chip_total > 0:
                self.pool_amount = chip_total
                self.pool_is_all_in = wallet_balance > 0 and chip_total == wallet_balance
            elif self.pool_amount <= 0 and wallet_balance > 0:
                self.pool_amount = min(1_000, wallet_balance)
                self.pool_is_all_in = self.pool_amount == wallet_balance
            self.mode = RouletteInputMode.SPLIT
            return True, "Switched to Split mode."

        if action == "ch":
            try:
                preset = ChipPreset(payload)
            except ValueError:
                return False, "Invalid chip preset."

            if preset == ChipPreset.CUSTOM:
                self.awaiting_custom_amount = not self.awaiting_custom_amount
                if self.awaiting_custom_amount:
                    return True, "Type an amount in chat (e.g. 25000, 1e4, or all)."
                return True, "Custom amount input cancelled."

            self.awaiting_custom_amount = False
            if self.mode == RouletteInputMode.CHIPS:
                self.active_chip = preset
                return True, f"Active chip: {preset.name if preset == ChipPreset.MAX else payload}"

            new_pool = self.get_chip_value(wallet_balance, preset)
            if new_pool <= 0 or new_pool > wallet_balance:
                return False, ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value
            if new_pool < len(self.selected_placements):
                return False, "Pool must be at least 1 credit per selected bet."

            self._push_undo()
            self.pool_amount = new_pool
            self.pool_is_all_in = preset == ChipPreset.MAX
            return True, f"Pool set to {CreditAmount.format_credit_amount(new_pool)}."

        if action == "p":
            placement = parse_placement(payload)
            if placement is None:
                return False, ErrorMessage.ROULETTE_INVALID_BET.value
            return self._handle_placement_tap(placement, wallet_balance)

        if action == "undo":
            self.awaiting_custom_amount = False
            if not self.undo_stack:
                return False, "Nothing to undo."
            snap = self.undo_stack.pop()
            self.mode = snap.mode
            self.pool_amount = snap.pool_amount
            self.pool_is_all_in = snap.pool_is_all_in
            self.selected_placements = snap.selected_placements
            self.chip_stakes = snap.chip_stakes
            self.active_chip = snap.active_chip
            self.custom_chip_value = snap.custom_chip_value
            return True, "Undid last action."

        if action == "clear":
            self.awaiting_custom_amount = False
            if not self.selected_placements and not self.chip_stakes:
                return False, "Already clear."
            self._push_undo()
            self.selected_placements = []
            self.chip_stakes = OrderedDict()
            return True, "Cleared all bets."

        return False, None

    def _handle_placement_tap(self, placement: RoulettePlacement, wallet_balance: int) -> tuple[bool, str | None]:
        if self.mode == RouletteInputMode.SPLIT:
            if placement in self.selected_placements:
                self._push_undo()
                self.selected_placements.remove(placement)
                return True, f"Removed {placement.display_label}."

            pool = self.effective_pool(wallet_balance)
            if pool <= 0:
                return False, "Set a pool amount first!"
            if len(self.selected_placements) + 1 > pool:
                return False, "Pool is too small to split across more bets!"
            self._push_undo()
            self.selected_placements.append(placement)
            return True, f"Added {placement.display_label}."

        remaining = max(0, wallet_balance - sum(self.chip_stakes.values()))
        if remaining <= 0:
            return False, "No remaining credits left to add!"
        chip_val = self.get_chip_value(wallet_balance)
        if chip_val <= 0:
            if self.active_chip == ChipPreset.CUSTOM:
                self.awaiting_custom_amount = True
                return True, "Type a custom chip amount in chat first."
            return False, ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value

        add_amount = min(chip_val, remaining)
        self._push_undo()
        self.chip_stakes[placement] = self.chip_stakes.get(placement, 0) + add_amount
        return True, f"+{CreditAmount.format_credit_amount(add_amount)} on {placement.display_label}"

    def apply_custom_amount(self, raw_text: str, wallet_balance: int) -> tuple[bool, str]:
        """Parse and apply a typed custom pool/chip amount, returning (ok, message)."""
        try:
            parsed = CreditAmount.parse_credit_amount(raw_text.strip(), allow_all=True)
            amount = CreditAmount.resolve_credit_amount(parsed, all_amount=wallet_balance)
        except ValueError as error:
            return False, str(error)

        if amount <= 0:
            return False, "Amount must be positive."
        if amount > wallet_balance:
            return False, ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value

        if self.mode == RouletteInputMode.SPLIT:
            if amount < len(self.selected_placements):
                return False, "Pool must be at least 1 credit per selected bet."
            self._push_undo()
            self.awaiting_custom_amount = False
            self.pool_amount = amount
            self.pool_is_all_in = isinstance(parsed, CreditAmountAll) or amount == wallet_balance
            return True, f"Pool set to {CreditAmount.format_credit_amount(amount)}."

        self.awaiting_custom_amount = False
        self.custom_chip_value = amount
        self.active_chip = ChipPreset.CUSTOM
        return True, f"Custom chip set to {CreditAmount.format_credit_amount(amount)}."

    def clone_for_edit(self, wallet_balance: int) -> "RouletteSession":
        """Create a fresh BETTING session pre-filled with this session's last configuration."""
        clone = RouletteSession(
            session_id=uuid.uuid4().hex[:8],
            chat_id=self.chat_id,
            thread_id=self.thread_id,
            user_id=self.user_id,
            username=self.username,
            mode=self.mode,
            tab=self.tab,
            pool_amount=self.pool_amount,
            pool_is_all_in=self.pool_is_all_in,
            active_chip=self.active_chip,
            custom_chip_value=self.custom_chip_value,
        )
        source_stakes = self.last_stakes or self.get_resolved_stakes(wallet_balance)
        if clone.mode == RouletteInputMode.SPLIT:
            clone.selected_placements = [p for p, _ in source_stakes]
            if clone.pool_is_all_in:
                clone.pool_amount = wallet_balance
            elif clone.pool_amount <= 0 and source_stakes:
                clone.pool_amount = sum(s for _, s in source_stakes)
        else:
            clone.chip_stakes = OrderedDict((p, s) for p, s in source_stakes if s > 0)
        return clone


def parse_roulette_callback_data(data: str | None) -> tuple[str, str, str] | None:
    """Parse rl:<session_id>:<action>[:<payload>] into (session_id, action, payload)."""
    if not data or not data.startswith(ROULETTE_CALLBACK_PREFIX):
        return None
    remainder = data[len(ROULETTE_CALLBACK_PREFIX) :]
    parts = remainder.split(":", 2)
    if len(parts) < 2 or not parts[0] or not parts[1]:
        return None
    session_id = parts[0]
    action = parts[1]
    payload = parts[2] if len(parts) == 3 else ""
    return session_id, action, payload


def _cb(session_id: str, action: str, payload: str = "") -> str:
    if payload:
        return f"{ROULETTE_CALLBACK_PREFIX}{session_id}:{action}:{payload}"
    return f"{ROULETTE_CALLBACK_PREFIX}{session_id}:{action}"


def _format_outside_btn(label: str, placement: RoulettePlacement, stake_map: dict[RoulettePlacement, int]) -> str:
    stake = stake_map.get(placement, 0)
    if stake > 0:
        return f"✅{label} {_format_compact_button_amount(stake)}"
    return label


def _format_number_btn(n: int, stake_map: dict[RoulettePlacement, int]) -> str:
    placement = RoulettePlacement(RouletteBetType.GREEN) if n == 0 else RoulettePlacement(RouletteBetType.SINGLE_NUMBER, n)
    stake = stake_map.get(placement, 0)
    if n == 0:
        if stake > 0:
            return f"✅🟢0 · {_format_compact_button_amount(stake)}"
        return "🟢 0"
    if stake > 0:
        return f"✅{n}"
    return f"{number_color_dot(n)}{n}"


def build_roulette_keyboard(session: RouletteSession, wallet_balance: int) -> InlineKeyboardMarkup:
    """Build the inline keyboard for a RouletteSession according to its current phase."""
    sid = session.session_id
    if session.phase == RouletteSessionPhase.FINISHED:
        return InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🔁 Rebet Same", callback_data=_cb(sid, "rebet")),
                    InlineKeyboardButton("🎛️ Edit Bets", callback_data=_cb(sid, "edit")),
                ]
            ]
        )

    stake_map = session.get_stake_map(wallet_balance)
    total_staked = sum(stake_map.values())
    num_selected_count = sum(1 for p in stake_map if p.bet_type == RouletteBetType.SINGLE_NUMBER)

    outside_label = "🎲 Outside •" if session.tab == RouletteTab.OUTSIDE else "🎲 Outside"
    numbers_base = f"🔢 Numbers ({num_selected_count})" if num_selected_count > 0 else "🔢 Numbers"
    numbers_label = f"{numbers_base} •" if session.tab == RouletteTab.NUMBERS else numbers_base
    mode_label = "⚖️ Split" if session.mode == RouletteInputMode.SPLIT else "🪙 Chips"

    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(outside_label, callback_data=_cb(sid, "tab", RouletteTab.OUTSIDE.value)),
            InlineKeyboardButton(numbers_label, callback_data=_cb(sid, "tab", RouletteTab.NUMBERS.value)),
            InlineKeyboardButton(mode_label, callback_data=_cb(sid, "mode")),
        ]
    ]

    def _is_preset_active(preset: ChipPreset) -> bool:
        if session.mode == RouletteInputMode.CHIPS:
            return session.active_chip == preset
        if preset == ChipPreset.MAX:
            return session.pool_is_all_in
        if session.pool_is_all_in:
            return False
        return session.pool_amount == session.get_chip_value(wallet_balance, preset) and session.pool_amount > 0

    def _preset_btn(label: str, preset: ChipPreset) -> InlineKeyboardButton:
        text = f"•{label}•" if _is_preset_active(preset) else label
        return InlineKeyboardButton(text, callback_data=_cb(sid, "ch", preset.value))

    if session.awaiting_custom_amount:
        custom_label = "✏️ Type..."
    elif session.mode == RouletteInputMode.CHIPS and session.custom_chip_value:
        custom_label = f"✏️ {_format_compact_button_amount(session.custom_chip_value)}"
        if session.active_chip == ChipPreset.CUSTOM:
            custom_label = f"•{custom_label}•"
    else:
        custom_label = "✏️ Custom"

    rows.append(
        [
            _preset_btn("100", ChipPreset.C100),
            _preset_btn("1k", ChipPreset.C1K),
            _preset_btn("10k", ChipPreset.C10K),
            _preset_btn("Max", ChipPreset.MAX),
        ]
    )
    rows.append(
        [
            _preset_btn("10%", ChipPreset.P10),
            _preset_btn("25%", ChipPreset.P25),
            InlineKeyboardButton(custom_label, callback_data=_cb(sid, "ch", ChipPreset.CUSTOM.value)),
        ]
    )

    if session.tab == RouletteTab.OUTSIDE:
        green_p = RoulettePlacement(RouletteBetType.GREEN)
        rows.append([InlineKeyboardButton(_format_outside_btn("🟢 0 (Green)", green_p, stake_map), callback_data=_cb(sid, "p", "green"))])
        rows.append(
            [
                InlineKeyboardButton(
                    _format_outside_btn("🔴 Red", RoulettePlacement(RouletteBetType.RED), stake_map),
                    callback_data=_cb(sid, "p", "red"),
                ),
                InlineKeyboardButton(
                    _format_outside_btn("⚫ Black", RoulettePlacement(RouletteBetType.BLACK), stake_map),
                    callback_data=_cb(sid, "p", "black"),
                ),
                InlineKeyboardButton(
                    _format_outside_btn("Odd", RoulettePlacement(RouletteBetType.ODD), stake_map),
                    callback_data=_cb(sid, "p", "odd"),
                ),
                InlineKeyboardButton(
                    _format_outside_btn("Even", RoulettePlacement(RouletteBetType.EVEN), stake_map),
                    callback_data=_cb(sid, "p", "even"),
                ),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    _format_outside_btn("Low 1-18", RoulettePlacement(RouletteBetType.LOW), stake_map),
                    callback_data=_cb(sid, "p", "low"),
                ),
                InlineKeyboardButton(
                    _format_outside_btn("High 19-36", RoulettePlacement(RouletteBetType.HIGH), stake_map),
                    callback_data=_cb(sid, "p", "high"),
                ),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    _format_outside_btn(_DOZEN_SHORT_LABELS[idx], RoulettePlacement(RouletteBetType.DOZEN, idx), stake_map),
                    callback_data=_cb(sid, "p", f"d{idx}"),
                )
                for idx in (1, 2, 3)
            ]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    _format_outside_btn(f"Col {idx}", RoulettePlacement(RouletteBetType.COLUMN, idx), stake_map),
                    callback_data=_cb(sid, "p", f"c{idx}"),
                )
                for idx in (1, 2, 3)
            ]
        )
    else:
        rows.append([InlineKeyboardButton(_format_number_btn(0, stake_map), callback_data=_cb(sid, "p", "green"))])
        for row_start in range(1, 37, 6):
            rows.append(
                [
                    InlineKeyboardButton(_format_number_btn(n, stake_map), callback_data=_cb(sid, "p", f"n{n}"))
                    for n in range(row_start, row_start + 6)
                ]
            )

    spin_label = f"🎰 Spin ({_format_compact_button_amount(total_staked)})" if total_staked > 0 else "🎰 Spin"
    rows.append(
        [
            InlineKeyboardButton(spin_label, callback_data=_cb(sid, "spin")),
            InlineKeyboardButton("↩️ Undo", callback_data=_cb(sid, "undo")),
            InlineKeyboardButton("🧹 Clear", callback_data=_cb(sid, "clear")),
            InlineKeyboardButton("❌ Cancel", callback_data=_cb(sid, "cancel")),
        ]
    )
    return InlineKeyboardMarkup(rows)


def render_roulette_slip_html(session: RouletteSession, wallet_balance: int) -> str:
    """Render the interactive betting slip message as Telegram HTML."""
    user = html.escape(session.username)
    balance_str = CreditAmount.format_credit_amount(wallet_balance)
    stakes = session.get_resolved_stakes(wallet_balance)
    total_staked = sum(amt for _, amt in stakes)

    lines = [
        f"🎰 <b>Roulette Slip</b> — {user}",
        f"<b>Balance:</b> {balance_str} credits",
    ]

    if session.mode == RouletteInputMode.SPLIT:
        pool_val = session.effective_pool(wallet_balance)
        pool_tag = " (all)" if session.pool_is_all_in else ""
        lines.append(f"<b>Mode:</b> ⚖️ Equal Split  •  <b>Pool:</b> {CreditAmount.format_credit_amount(pool_val)}{pool_tag}")
    else:
        chip_val = session.get_chip_value(wallet_balance)
        chip_str = CreditAmount.format_credit_amount(chip_val) if chip_val > 0 else "not set"
        remaining = max(0, wallet_balance - total_staked)
        lines.append(
            f"<b>Mode:</b> 🪙 Chip Stacking  •  <b>Chip:</b> {chip_str}  •  <b>Left:</b> {CreditAmount.format_credit_amount(remaining)}"
        )

    if session.awaiting_custom_amount:
        target_name = "pool" if session.mode == RouletteInputMode.SPLIT else "chip"
        lines.append(f"\n✏️ <i>Send a number in chat (e.g. 25000, 1e4, or all) to set your custom {target_name} amount.</i>")

    lines.append("")
    if not stakes:
        if session.mode == RouletteInputMode.SPLIT and session.selected_placements:
            lines.append("<i>Pool is smaller than selected bets — increase pool or remove a bet.</i>")
        else:
            lines.append("<i>No bets placed yet. Tap buttons below to build your slip.</i>")
    else:
        lines.append("<b>Active bets:</b>")
        for placement, stake in stakes:
            label = html.escape(placement.display_label)
            stake_str = CreditAmount.format_credit_amount(stake)
            lines.append(f"• {label}: <b>{stake_str}</b> ({placement.payout_multiplier}:1)")
        lines.append(f"\n<b>Total staked:</b> {CreditAmount.format_credit_amount(total_staked)} credits")

    lines.append("<i>Tip: Reply to this message with an amount (e.g. 25000, 1e4, or all) anytime.</i>")
    return "\n".join(lines)


def render_roulette_spinning_html(username: str, stakes: list[tuple[RoulettePlacement, int]]) -> str:
    """Render the 5-second spinning placeholder message as Telegram HTML."""
    user = html.escape(username)
    total_staked = sum(amt for _, amt in stakes)
    lines = [
        f"🎡 <b>The roulette is spinning...</b> ({user})",
        "",
        "<b>Locked bets:</b>",
    ]
    for placement, stake in stakes:
        lines.append(
            f"• {html.escape(placement.display_label)}: <b>{CreditAmount.format_credit_amount(stake)}</b> ({placement.payout_multiplier}:1)"
        )
    lines.append(f"\n<b>Total staked:</b> {CreditAmount.format_credit_amount(total_staked)} credits")
    return "\n".join(lines)


def render_roulette_result_html(
    username: str,
    spin_result: MultiBetSpinResult,
    new_balance: int,
    critical_event_text: tuple[str, str] | None = None,
) -> str:
    """Render the completed multi-bet spin result breakdown as Telegram HTML."""
    user = html.escape(username)
    dot = number_color_dot(spin_result.rolled_number)
    lines = [
        f"🎰 <b>Roulette Result</b> — {user}",
        f"The ball fell on <b>{dot} {spin_result.rolled_number}</b> ({spin_result.rolled_color})!",
        "",
    ]

    for outcome in spin_result.outcomes:
        icon = "✅" if outcome.won else "❌"
        sign = "+" if outcome.net_change > 0 else "-"
        delta_str = CreditAmount.format_credit_amount(abs(outcome.net_change))
        label = html.escape(outcome.placement.display_label)
        lines.append(f"{icon} {label}: <b>{sign}{delta_str}</b>")

    lines.append("")
    net = spin_result.base_credit_change
    if net > 0:
        lines.append(f"<b>Net:</b> +{CreditAmount.format_credit_amount(net)} credits 🔥")
    elif net == 0:
        lines.append("<b>Net:</b> 0 credits (Push) 🤝")
    else:
        lines.append(f"<b>Net:</b> -{CreditAmount.format_credit_amount(abs(net))} credits 🖕")

    if critical_event_text is not None:
        crit_label, crit_msg = critical_event_text
        lines.append(f"\n<b>{html.escape(crit_label)}</b> {html.escape(crit_msg)}")

    lines.append(f"<b>Balance:</b> {CreditAmount.format_credit_amount(new_balance)} credits")
    return "\n".join(lines)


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

        placement = parse_placement(bet_type_arg)
        if placement is None:
            return 0, ErrorMessage.ROULETTE_INVALID_BET, False

        bet_type = placement.bet_type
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
            case RouletteBetType.DOZEN | RouletteBetType.COLUMN | RouletteBetType.SINGLE_NUMBER:
                credit_change, message, success = self.play_placement(
                    user_id, bet_size, placement, all_in=all_in, record_history=record_history
                )
            case RouletteBetType.NONE | _:
                credit_change, message, success = 0, ErrorMessage.ROULETTE_INVALID_BET, False
        return credit_change, message, success

    def play_placement(
        self,
        user_id: int,
        bet_size: int,
        placement: RoulettePlacement,
        *,
        all_in: bool = False,
        record_history: bool = True,
    ) -> tuple[int, str, bool]:
        """Spin the wheel once for a dozen, column, or single-number placement."""
        n = random.choice(self.all_numbers)
        result = RouletteBetType(self.roulette_colors[n])
        won, _ = placement.evaluate(n)
        multiplier = placement.payout_multiplier
        credit_change = bet_size * multiplier if won else -bet_size
        formatted_delta = CreditAmount.format_credit_amount(abs(credit_change))
        if won:
            message = f"The ball fell on *{n}* ({result.value}). Your *{placement.display_label}* hit! Congrats! You won *{formatted_delta} credits* 🔥"
        else:
            message = f"The ball fell on *{n}* ({result.value}). Your *{placement.display_label}* missed. You lose your *{formatted_delta} credits* 🖕"

        self.credits.credits[user_id] += credit_change
        self.last_roll = (n, result.value)
        if record_history:
            metadata = {
                "bet_size": bet_size,
                "all_in": all_in,
                "rolled_number": n,
                "rolled_result": result.value,
                "bets": [placement.to_metadata_dict(bet_size, won=won, net_change=credit_change)],
            }
            self.credits.update_credit_history(user_id, credit_change, CreditActionType.BET, placement.bet_type, won, metadata=metadata)
        return credit_change, message, credit_change > 0

    def play_multi(
        self,
        user_id: int,
        stakes: list[tuple[RoulettePlacement, int]],
        *,
        record_history: bool = False,
    ) -> MultiBetSpinResult:
        """Evaluate one or more placements against a single wheel roll and update balance."""
        self.last_roll = None
        valid_stakes = [(placement, int(stake)) for placement, stake in stakes if int(stake) > 0]
        if not valid_stakes:
            return MultiBetSpinResult(ok=False, error_message="Select at least one bet placement first.")

        total_staked = sum(stake for _, stake in valid_stakes)
        if user_id not in self.credits.credits or self.credits.credits[user_id] < total_staked:
            return MultiBetSpinResult(ok=False, error_message=ErrorMessage.ROULETTE_NOT_ENOUGH_CREDITS.value)

        wallet_before = self.credits.credits[user_id]
        is_all_in = total_staked == wallet_before and total_staked > 0

        n = random.choice(self.all_numbers)
        rolled_color = self.roulette_colors[n]

        outcomes: list[PlacementSpinOutcome] = []
        base_credit_change = 0
        for placement, stake in valid_stakes:
            won, net_mult = placement.evaluate(n)
            delta = stake * net_mult
            base_credit_change += delta
            outcomes.append(PlacementSpinOutcome(placement=placement, stake=stake, won=won, net_change=delta))

        self.credits.credits[user_id] += base_credit_change
        self.last_roll = (n, rolled_color)
        summary_bet_type = valid_stakes[0][0].bet_type if len(valid_stakes) == 1 else RouletteBetType.MULTI

        result = MultiBetSpinResult(
            ok=True,
            rolled_number=n,
            rolled_color=rolled_color,
            total_staked=total_staked,
            base_credit_change=base_credit_change,
            is_all_in=is_all_in,
            summary_bet_type=summary_bet_type,
            outcomes=outcomes,
        )
        if record_history:
            self.record_multi_bet_history(user_id, result)
        return result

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
        placement = parse_placement(bet_type_arg)
        bet_type = placement.bet_type if placement is not None else self.parse_bet(bet_type_arg)
        total_credit_change = base_credit_change + critical_change
        metadata: dict = {"bet_size": bet_size, "all_in": all_in}
        if self.last_roll is not None:
            metadata["rolled_number"], metadata["rolled_result"] = self.last_roll
        if placement is not None and placement.target is not None:
            metadata["bets"] = [placement.to_metadata_dict(bet_size, won=success, net_change=base_credit_change)]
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

    def record_multi_bet_history(
        self,
        user_id: int,
        spin_result: MultiBetSpinResult,
        *,
        critical_event: str | None = None,
        critical_change: int = 0,
    ) -> int:
        """Write a single combined credit_history row for a completed multi-bet spin."""
        total_credit_change = spin_result.base_credit_change + critical_change
        metadata: dict = {
            "bet_size": spin_result.total_staked,
            "all_in": spin_result.is_all_in,
            "rolled_number": spin_result.rolled_number,
            "rolled_result": spin_result.rolled_color,
            "bets": [
                outcome.placement.to_metadata_dict(outcome.stake, won=outcome.won, net_change=outcome.net_change)
                for outcome in spin_result.outcomes
            ],
        }
        if critical_event is not None:
            metadata["event"] = critical_event
            metadata["base_change"] = spin_result.base_credit_change
            metadata["critical_change"] = critical_change

        self.credits.update_credit_history(
            user_id,
            total_credit_change,
            CreditActionType.BET,
            spin_result.summary_bet_type,
            spin_result.base_credit_change > 0,
            metadata=metadata,
        )
        return total_credit_change

    def parse_bet(self, bet_type_arg: str) -> RouletteBetType:
        exists = bet_type_arg in [bet_type.value for bet_type in list(RouletteBetType)]
        return RouletteBetType(bet_type_arg) if exists else RouletteBetType.NONE

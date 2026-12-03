import re
from decimal import Decimal, InvalidOperation
from enum import Enum
from fractions import Fraction
from numbers import Integral

from src.config.constants import TELEGRAM_MESSAGE_MAX_LENGTH


class CreditAmountAll(Enum):
    ALL = "all"


CreditAmountInput = int | CreditAmountAll


class CreditAmount:
    """Encapsulates credit amount parsing, arithmetic, and display formatting."""

    CREDIT_AMOUNT_PATTERN = re.compile(r"(?:[0-9]+|[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]+)\Z")
    CHUNK_BASE = 1_000_000_000
    CHUNK_DIGITS = 9

    @staticmethod
    def parse_credit_amount(raw: str, *, allow_all: bool = False) -> CreditAmountInput:
        if not isinstance(raw, str):
            raise ValueError("Credit amount must be text.")

        raw = raw.strip()
        if raw.lower() == CreditAmountAll.ALL.value:
            if allow_all:
                return CreditAmountAll.ALL
            raise ValueError("The 'all' value is not valid here.")

        if not CreditAmount.CREDIT_AMOUNT_PATTERN.fullmatch(raw):
            raise ValueError(f"{raw} is not a valid whole credit amount.")

        if "e" in raw.lower():
            try:
                exact_value = Decimal(raw)
            except InvalidOperation as error:
                raise ValueError(f"{raw} is not a valid whole credit amount.") from error

            if not exact_value.is_finite() or exact_value != exact_value.to_integral_value():
                raise ValueError("Credit amounts must resolve to a whole number.")
            amount = int(exact_value)
        else:
            amount = CreditAmount._parse_decimal_digits(raw)

        if amount <= 0:
            raise ValueError("Credit amount must be greater than zero.")

        return amount

    @staticmethod
    def resolve_credit_amount(value: CreditAmountInput, *, all_amount: int | None = None) -> int:
        if value is CreditAmountAll.ALL:
            if all_amount is None:
                raise ValueError("The 'all' value is not valid here.")
            value = all_amount

        if not isinstance(value, Integral) or isinstance(value, bool) or value <= 0:
            raise ValueError("Credit amount must be greater than zero.")

        return int(value)

    @staticmethod
    def floor_credit_amount(value: int, multiplier: int | float | Fraction) -> int:
        ratio = Fraction(str(multiplier))
        return int(value) * ratio.numerator // ratio.denominator

    @staticmethod
    def round_credit_amount(value: int, multiplier: int | float | Fraction) -> int:
        ratio = Fraction(str(multiplier))
        return round(Fraction(int(value) * ratio.numerator, ratio.denominator))

    @staticmethod
    def format_credit_amount(value: int) -> str:
        if not isinstance(value, Integral) or isinstance(value, bool):
            raise TypeError("Credit amounts must be integers.")
        value = int(value)
        if value == 0:
            return "0"

        sign = "-" if value < 0 else ""
        digits = CreditAmount._int_to_decimal_digits(abs(value))
        display = f"{sign}{CreditAmount._group_decimal_digits(digits)}"
        if len(display) <= TELEGRAM_MESSAGE_MAX_LENGTH:
            return display

        exponent = len(digits) - 1
        rounded = int(digits[:3].ljust(3, "0"))
        if len(digits) > 3 and digits[3] >= "5":
            rounded += 1
        if rounded == 1000:
            return f"{sign}1.00e{exponent + 1}"

        rounded_digits = f"{rounded:03d}"
        return f"{sign}{rounded_digits[0]}.{rounded_digits[1:]}e{exponent}"

    @staticmethod
    def _parse_decimal_digits(digits: str) -> int:
        value = 0
        for offset in range(0, len(digits), CreditAmount.CHUNK_DIGITS):
            chunk = digits[offset : offset + CreditAmount.CHUNK_DIGITS]
            value = value * (10 ** len(chunk)) + int(chunk)
        return value

    @staticmethod
    def _int_to_decimal_digits(value: int) -> str:
        if value == 0:
            return "0"

        chunks = []
        while value:
            value, remainder = divmod(value, CreditAmount.CHUNK_BASE)
            chunks.append(remainder)

        result = str(chunks.pop())
        while chunks:
            result += f"{chunks.pop():0{CreditAmount.CHUNK_DIGITS}d}"
        return result

    @staticmethod
    def _group_decimal_digits(digits: str) -> str:
        groups = [digits[max(0, offset - 3) : offset] for offset in range(len(digits), 0, -3)]
        return ".".join(reversed(groups))

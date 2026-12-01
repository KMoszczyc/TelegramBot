import re
from decimal import Decimal, InvalidOperation
from enum import Enum
from fractions import Fraction
from numbers import Integral

from src.config.constants import TELEGRAM_MESSAGE_MAX_LENGTH

TOKEN_AMOUNT_PATTERN = re.compile(r"(?:[0-9]+|[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]+)\Z")
STORED_AMOUNT_PATTERN = re.compile(r"-?[0-9]+\Z")
CHUNK_BASE = 1_000_000_000
CHUNK_DIGITS = 9


class TokenAmountAll(Enum):
    ALL = "all"


TokenAmountInput = int | TokenAmountAll


def parse_token_amount(raw: str, *, allow_all: bool = False) -> TokenAmountInput:
    if not isinstance(raw, str):
        raise ValueError("Token amount must be text.")

    raw = raw.strip()
    if raw.lower() == TokenAmountAll.ALL.value:
        if allow_all:
            return TokenAmountAll.ALL
        raise ValueError("The 'all' value is not valid here.")

    if not TOKEN_AMOUNT_PATTERN.fullmatch(raw):
        raise ValueError(f"{raw} is not a valid whole token amount.")

    if "e" in raw.lower():
        try:
            exact_value = Decimal(raw)
        except InvalidOperation as error:
            raise ValueError(f"{raw} is not a valid whole token amount.") from error

        if not exact_value.is_finite() or exact_value != exact_value.to_integral_value():
            raise ValueError("Token amounts must resolve to a whole number.")
        amount = int(exact_value)
    else:
        amount = _parse_decimal_digits(raw)

    if amount <= 0:
        raise ValueError("Token amount must be greater than zero.")

    return amount


def resolve_token_amount(value: TokenAmountInput, *, all_amount: int | None = None) -> int:
    if value is TokenAmountAll.ALL:
        if all_amount is None:
            raise ValueError("The 'all' value is not valid here.")
        value = all_amount

    if not isinstance(value, Integral) or isinstance(value, bool) or value <= 0:
        raise ValueError("Token amount must be greater than zero.")

    return int(value)


def token_amount_to_storage(value: int) -> str:
    if not isinstance(value, Integral) or isinstance(value, bool):
        raise TypeError("Token amounts must be integers.")
    value = int(value)

    if value < 0:
        return f"-{_int_to_decimal_digits(-value)}"
    return _int_to_decimal_digits(value)


def token_amount_from_storage(value: str | int) -> int:
    if isinstance(value, Integral) and not isinstance(value, bool):
        return int(value)
    if not isinstance(value, str) or not STORED_AMOUNT_PATTERN.fullmatch(value):
        raise ValueError("Stored token amount must be a decimal integer.")

    if value.startswith("-"):
        return -_parse_decimal_digits(value[1:])
    return _parse_decimal_digits(value)


def floor_token_amount(value: int, multiplier: int | float | Fraction) -> int:
    ratio = Fraction(str(multiplier))
    return int(value) * ratio.numerator // ratio.denominator


def round_token_amount(value: int, multiplier: int | float | Fraction) -> int:
    ratio = Fraction(str(multiplier))
    return round(Fraction(int(value) * ratio.numerator, ratio.denominator))


def format_token_amount(value: int) -> str:
    if not isinstance(value, Integral) or isinstance(value, bool):
        raise TypeError("Token amounts must be integers.")
    value = int(value)
    if value == 0:
        return "0"

    sign = "-" if value < 0 else ""
    absolute_value = abs(value)
    if absolute_value < 1_000_000_000:
        return f"{sign}{_int_to_decimal_digits(absolute_value)}"

    digits = _int_to_decimal_digits(absolute_value)
    exponent = len(digits) - 1
    significant_digits = digits.rstrip("0")
    exact_mantissa = significant_digits[0]
    if len(significant_digits) > 1:
        exact_mantissa += f".{significant_digits[1:]}"
    exact_display = f"{sign}{exact_mantissa}e{exponent}"

    if len(exact_display) <= TELEGRAM_MESSAGE_MAX_LENGTH:
        return exact_display

    rounded = int(digits[:3].ljust(3, "0"))
    if len(digits) > 3 and digits[3] >= "5":
        rounded += 1
    if rounded == 1000:
        return f"{sign}1.00e{exponent + 1}"

    rounded_digits = f"{rounded:03d}"
    return f"{sign}{rounded_digits[0]}.{rounded_digits[1:]}e{exponent}"


def _parse_decimal_digits(digits: str) -> int:
    value = 0
    for offset in range(0, len(digits), CHUNK_DIGITS):
        chunk = digits[offset : offset + CHUNK_DIGITS]
        value = value * (10 ** len(chunk)) + int(chunk)
    return value


def _int_to_decimal_digits(value: int) -> str:
    if value == 0:
        return "0"

    chunks = []
    while value:
        value, remainder = divmod(value, CHUNK_BASE)
        chunks.append(remainder)

    result = str(chunks.pop())
    while chunks:
        result += f"{chunks.pop():0{CHUNK_DIGITS}d}"
    return result

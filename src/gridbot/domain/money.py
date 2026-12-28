"""Decimal money and price/quantity precision helpers.

All monetary values are ``Decimal``; floats are rejected at the boundary.
"""

from decimal import ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, Decimal


def to_decimal(value: Decimal | int | str) -> Decimal:
    """Convert a supported scalar to ``Decimal``, rejecting ``float``."""
    if isinstance(value, Decimal):
        return value
    if isinstance(value, float):
        raise TypeError("float is not allowed for monetary values")
    return Decimal(str(value))


def floor_to_precision(value: Decimal, precision: int) -> Decimal:
    """Floor ``value`` to ``precision`` decimal places (ROUND_DOWN)."""
    quantum = Decimal("1").scaleb(-precision)
    return to_decimal(value).quantize(quantum, rounding=ROUND_DOWN)


def round_price_down(value: Decimal, tick: Decimal) -> Decimal:
    """Round ``value`` down to the nearest multiple of ``tick``."""
    value = to_decimal(value)
    tick = to_decimal(tick)
    if tick <= 0:
        raise ValueError("tick must be positive")
    return (value / tick).to_integral_value(rounding=ROUND_FLOOR) * tick


def round_price_up(value: Decimal, tick: Decimal) -> Decimal:
    """Round ``value`` up to the nearest multiple of ``tick``."""
    value = to_decimal(value)
    tick = to_decimal(tick)
    if tick <= 0:
        raise ValueError("tick must be positive")
    return (value / tick).to_integral_value(rounding=ROUND_CEILING) * tick


def quote_to_quantity(quote_amount: Decimal, price: Decimal, quantity_precision: int) -> Decimal:
    """Convert a quote-currency amount into base quantity, floored to precision."""
    quote_amount = to_decimal(quote_amount)
    price = to_decimal(price)
    if price <= 0:
        raise ValueError("price must be positive")
    return floor_to_precision(quote_amount / price, quantity_precision)


def notional(price: Decimal, quantity: Decimal) -> Decimal:
    """Return ``price * quantity`` as a ``Decimal``."""
    return to_decimal(price) * to_decimal(quantity)

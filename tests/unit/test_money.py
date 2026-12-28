from decimal import Decimal

import pytest

from gridbot.domain.money import (
    floor_to_precision,
    notional,
    quote_to_quantity,
    round_price_down,
    round_price_up,
    to_decimal,
)


def test_floor_and_round():
    assert floor_to_precision(Decimal("1.00079"), 4) == Decimal("1.0007")
    assert round_price_down(Decimal("1.00079"), Decimal("0.0001")) == Decimal("1.0007")
    assert round_price_up(Decimal("1.00071"), Decimal("0.0001")) == Decimal("1.0008")


def test_quote_to_quantity_and_notional():
    assert quote_to_quantity(Decimal("25"), Decimal("1.0007"), 4) == Decimal("24.9825")
    assert notional(Decimal("1.0007"), Decimal("24.9825")) == Decimal("24.99998775")


def test_to_decimal_rejects_float():
    with pytest.raises(TypeError):
        to_decimal(0.1)


def test_to_decimal_accepts_decimal_int_and_str():
    assert to_decimal(Decimal("1.5")) == Decimal("1.5")
    assert to_decimal(25) == Decimal("25")
    assert to_decimal("25.001") == Decimal("25.001")


def test_round_stays_on_tick():
    assert round_price_up(Decimal("1.0007"), Decimal("0.0001")) == Decimal("1.0007")
    assert round_price_down(Decimal("1.0008"), Decimal("0.0001")) == Decimal("1.0008")
    assert floor_to_precision(Decimal("1.00079"), 0) == Decimal("1")


def test_quote_to_quantity_rejects_non_positive_price():
    with pytest.raises(ValueError):
        quote_to_quantity(Decimal("25"), Decimal("0"), 4)
    with pytest.raises(ValueError):
        quote_to_quantity(Decimal("25"), Decimal("-1"), 4)

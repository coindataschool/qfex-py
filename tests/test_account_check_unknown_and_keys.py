"""account_check shows a missing position_response as unknown, never as 0 open
positions; entries without symbol or order_id do not collapse onto one key; an empty
balance after a valid one is called invalid, not "never received". Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_account_check_unknown_and_keys.py
"""
import account_check as AC
from fake_exchange import run_all

BAL = {"balance_response": {"deposit": 1000, "realised_pnl": 0, "unrealised_pnl": -3, "net_funding": 0, "fees": 1,
                            "available_balance": 900, "position_margin": 80, "order_margin": 0}}
ORDERS_NONE = {"all_orders_response": {"orders": []}}


def test_no_position_response_is_unknown_never_zero():
    out = AC.summarize([BAL, ORDERS_NONE])
    assert "OPEN POSITIONS (0)" not in out, out
    assert "OPEN POSITIONS: unknown" in out, out


def test_entries_without_symbol_or_order_id_are_all_listed():
    out = AC.summarize([
        BAL, {"position_response": {"position": "0.01", "average_price": "4000"}},
        {"position_response": {"position": "-0.5", "average_price": "30"}},
        {"all_orders_response": {"orders": [
            {"symbol": "A", "type": "ALO", "side": "BUY", "quantity_remaining": 1, "price": 1},
            {"symbol": "B", "type": "ALO", "side": "SELL", "quantity_remaining": 2, "price": 2}]}}])
    assert "OPEN POSITIONS (2)" in out and "OPEN ORDERS (2)" in out, out


def test_empty_balance_after_a_valid_one_is_invalid():
    out = AC.summarize([BAL, {"balance_response": None}, ORDERS_NONE])
    assert "no balance message received" not in out, out
    assert "BALANCE: invalid" in out, out
    assert "BALANCE: no balance message received" in AC.summarize([ORDERS_NONE])   # unchanged without any


if __name__ == "__main__":
    run_all(globals())

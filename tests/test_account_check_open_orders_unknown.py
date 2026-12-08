"""account_check shows the open orders as unknown without a readable answer to
get_user_orders, never as "OPEN ORDERS (0)". A confirmed empty list is 0; a listed order
is shown; an answer without a readable list is unknown, not empty.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_account_check_open_orders_unknown.py
"""
from fake_exchange import run_all
import account_check

BAL = {"balance_response": {"deposit": 1, "realised_pnl": 0, "unrealised_pnl": 0, "net_funding": 0,
                            "fees": 0, "available_balance": 1, "position_margin": 0, "order_margin": 0}}


def line(msgs):
    return [x for x in account_check.summarize(msgs).splitlines() if x.startswith("OPEN ORDERS")]


def test_no_answer_is_unknown_never_zero():
    for msgs in ([], [BAL], [BAL, {"subscribed": "positions"}]):
        out = line(msgs)
        assert out == ["OPEN ORDERS: unknown (no readable answer to get_user_orders)"], out


def test_answer_without_a_readable_list_is_unknown():
    for resp in ({}, {"orders": None}, {"orders": "x"}, {"twaps": []}, None, "x"):
        out = line([{"all_orders_response": resp}])
        assert out and "unknown" in out[0] and "(0)" not in out[0], (resp, out)


def test_confirmed_empty_list_and_listed_order():
    assert line([{"all_orders_response": {"orders": [], "twaps": []}}]) == ["OPEN ORDERS (0)"]
    o = {"order_id": "O1", "symbol": "GOLD-USD", "type": "ALO", "side": "BUY", "quantity_remaining": "1",
         "price": 4000, "status": "ACK"}
    assert line([{"all_orders_response": {"orders": [o]}}]) == ["OPEN ORDERS (1)"]


if __name__ == "__main__":
    run_all(globals())

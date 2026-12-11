import sys
import types
import unittest
from unittest.mock import MagicMock

import pandas as pd

try:
    import web3  # noqa: F401
except ModuleNotFoundError:
    w3_stub = types.ModuleType("web3")
    w3_stub.Web3 = MagicMock
    mw_stub = types.ModuleType("web3.middleware")
    mw_stub.ExtraDataToPOAMiddleware = object()
    sys.modules["web3"] = w3_stub
    sys.modules["web3.middleware"] = mw_stub

try:
    import pyarrow  # noqa: F401
except ModuleNotFoundError:
    pa_stub = types.ModuleType("pyarrow")
    pq_stub = types.ModuleType("pyarrow.parquet")
    pa_stub.parquet = pq_stub
    sys.modules["pyarrow"] = pa_stub
    sys.modules["pyarrow.parquet"] = pq_stub

from polymarket.processors.cleaner import clean_trades_df, clean_users_df


class TestCleanerYesPerspectiveNormalization(unittest.TestCase):
    def _sample_trades_df(self) -> pd.DataFrame:
        return pd.DataFrame(
            [
                {
                    "timestamp": 1700000001,
                    "datetime": "2026-01-01 00:00:01",
                    "block_number": 100,
                    "transaction_hash": "0xtx_yes",
                    "event_id": "e1",
                    "market_id": "m1",
                    "condition_id": "0xcond1",
                    "maker": "0xBob",
                    "taker": "0xAlice",
                    "maker_asset": "token1",
                    "taker_asset": "USDC",
                    "maker_direction": "SELL",
                    "taker_direction": "BUY",
                    "nonusdc_side": "token1",
                    "price": 0.60,
                    "token_amount": 100.0,
                    "usd_amount": 60.0,
                },
                {
                    "timestamp": 1700000002,
                    "datetime": "2026-01-01 00:00:02",
                    "block_number": 101,
                    "transaction_hash": "0xtx_no",
                    "event_id": "e1",
                    "market_id": "m1",
                    "condition_id": "0xcond1",
                    "maker": "0xCharlie",
                    "taker": "0xAlice",
                    "maker_asset": "token2",
                    "taker_asset": "USDC",
                    "maker_direction": "SELL",
                    "taker_direction": "BUY",
                    "nonusdc_side": "token2",
                    "price": 0.30,
                    "token_amount": 100.0,
                    "usd_amount": 30.0,
                },
            ]
        )

    def test_clean_users_df_inverts_token2_direction_in_yes_perspective(self) -> None:
        users_df = clean_users_df(self._sample_trades_df())
        self.assertEqual(len(users_df), 4)

        # Trade 1 (token1 / YES): Alice bought 100 YES @ 0.60 -> +100 YES
        t1_alice = users_df[(users_df["transaction_hash"] == "0xtx_yes") & (users_df["user"] == "0xAlice")].iloc[0]
        self.assertAlmostEqual(t1_alice["price"], 0.60)
        self.assertAlmostEqual(t1_alice["token_amount"], 100.0)

        # Trade 2 (token2 / NO): Alice bought 100 NO @ 0.30 -> equivalent to -100 YES @ 0.70
        t2_alice = users_df[(users_df["transaction_hash"] == "0xtx_no") & (users_df["user"] == "0xAlice")].iloc[0]
        t2_charlie = users_df[(users_df["transaction_hash"] == "0xtx_no") & (users_df["user"] == "0xCharlie")].iloc[0]
        self.assertAlmostEqual(t2_alice["price"], 0.70)
        self.assertAlmostEqual(t2_alice["token_amount"], -100.0)
        self.assertAlmostEqual(t2_charlie["price"], 0.70)
        self.assertAlmostEqual(t2_charlie["token_amount"], 100.0)

        # Hedged user holding 100 YES + 100 NO has exact 0.0 net directional YES exposure
        alice_net_yes = users_df[users_df["user"] == "0xAlice"]["token_amount"].sum()
        self.assertAlmostEqual(alice_net_yes, 0.0)

    def test_clean_trades_df_flips_maker_and_taker_directions_for_token2(self) -> None:
        quant_df = clean_trades_df(self._sample_trades_df())
        self.assertEqual(len(quant_df), 2)

        row_no = quant_df[quant_df["transaction_hash"] == "0xtx_no"].iloc[0]
        self.assertEqual(row_no["nonusdc_side"], "token1")
        self.assertAlmostEqual(row_no["price"], 0.70)
        self.assertEqual(row_no["maker_direction"], "BUY")
        self.assertEqual(row_no["taker_direction"], "SELL")
        self.assertEqual(row_no["maker_asset"], "USDC")
        self.assertEqual(row_no["taker_asset"], "token1")


if __name__ == "__main__":
    unittest.main()

"""Contracts, addresses of the services, and the folder the data is written to."""

import os
from pathlib import Path

# Everything is written below this folder: <table>/<first block>_<last block>.parquet and markets/*.parquet
DATA_DIR = Path(os.environ.get('POLYMARKET_DATA_DIR', 'data'))

# Polygon nodes, tried in turn. POLYGON_RPC_URL replaces the list; separate several addresses with commas.
RPC_URLS = [u.strip() for u in os.environ.get('POLYGON_RPC_URL', '').split(',') if u.strip()] or [
    'https://polygon.drpc.org',
    'https://1rpc.io/matic',
    'https://tenderly.rpc.polygon.community',
]
GAMMA_API_URL = 'https://gamma-api.polymarket.com'

# The exchange contracts that emit OrderFilled, by lowercase address
EXCHANGES = {
    '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e': 'CTF_EXCHANGE',                # V1, last trade 2026-04-28
    '0xc5d563a36ae78145c45a50134d48a1215220f80a': 'NEGRISK_CTF_EXCHANGE',        # V1, last trade 2026-04-28
    '0xe111180000d2663c0091e4f400237545b87b996b': 'CTF_EXCHANGE_V2',
    '0xe2222d279d744050d28e00520010520000310f59': 'NEGRISK_CTF_EXCHANGE_V2',
    '0xe3333700ca9d93003f00f0f71f8515005f6c00aa': 'CTF_EXCHANGE_V3',
}
ORDER_FILLED_V1 = '0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6'
ORDER_FILLED_V2 = '0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee'     # also emitted by V3

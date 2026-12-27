import copy

import pytest

ZERO = '0' * 64


def word(n):
    return f'{n:064x}'


@pytest.fixture
def raw():
    """One real log per event format, as a node returns it: V1, and V2 (also used by V3)."""
    def make(address, signature, order, maker, taker, words, block, tx, index, time):
        return {'address': address, 'topics': [signature, order, '0x' + '0' * 24 + maker, '0x' + '0' * 24 + taker], 'data': '0x' + ''.join(words),
                'blockNumber': hex(block), 'transactionHash': tx, 'logIndex': hex(index), 'blockTimestamp': hex(time), 'removed': False}
    v1 = make('0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e', '0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6',
              '0x2c20c40d0e48b3d25c3294cbc7ad6a49f93c1f7ed8e5a3a8bcfb29bcccc38e5a', '3884bd1818429a154afa3584a49ec809f6245d51',
              'c904cd69bbe71365ef1ca103cb82a221c7fdf8d2',
              ['d4cfd01e9351c72808cd5fecc91fa5992493b3a21a10d481ce9ca886dc9f91db', ZERO, word(0x6d2f62), word(0x31221f), ZERO],
              80000000, '0x63eeffddd14c5977ad95c6c6289c6f32545cd8dad23e52865aebf6b218b555e3', 264, 1765105043)
    v2 = make('0xe2222d279d744050d28e00520010520000310f59', '0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee',
              '0x7ebc90d33a6cb586c19f519a061eaa21d3a417cadcef93b4068c7700fdc8afa7', 'a5e3044fd953605f9407d58c76e48fd75a394d7e',
              'eaddc87a401a8c459a2a0b58573cd8fbb9409fbd',
              [ZERO, 'a600080b8db7f818e03d6acb50de16faab83b96fc673bbf4d914b7d696e48f7b', word(0x127898), word(0x15c82c0), ZERO, ZERO, ZERO],
              90000000, '0x37d5bcb90a7b02fd2737cf011e47705987519c1d092c81f9213c6adf5ac965f9', 222, 0x6a512da3)
    return {'v1': v1, 'v2': v2, 'copy': copy.deepcopy}


@pytest.fixture
def data(tmp_path, monkeypatch):
    """An empty data folder."""
    from polymarket import cli, storage
    monkeypatch.setattr(storage, 'DATA_DIR', tmp_path)
    monkeypatch.setattr(cli, 'DATA_DIR', tmp_path)
    return tmp_path


def event(token='7', buys=True, paid=600_000, tokens=1_000_000, taker='0xbb', index=0, block=1):
    give, get = ('0', token) if buys else (token, '0')
    a, b = (paid, tokens) if buys else (tokens, paid)
    return {'timestamp': 1_700_000_000, 'block_number': block, 'transaction_hash': '0x1', 'log_index': index, 'contract': 'CTF_EXCHANGE_V2',
            'order_hash': '0x2', 'maker': '0xaa', 'taker': taker, 'maker_asset_id': give, 'taker_asset_id': get, 'maker_amount_filled': a,
            'taker_amount_filled': b, 'maker_fee': 0, 'taker_fee': 0, 'protocol_fee': 0}


def market(i, closed=0):
    return {'id': str(i), 'question': f'q{i}', 'slug': '', 'condition_id': f'0xc{i}', 'token1': str(10 * i + 1), 'token2': str(10 * i + 2),
            'answer1': 'Yes', 'answer2': 'No', 'closed': closed, 'active': 1, 'archived': 0, 'outcome_prices': '[]', 'volume': 1.5,
            'event_id': 'e', 'event_slug': '',
            'event_title': '', 'created_at': None, 'end_date': None, 'updated_at': None, 'neg_risk': 0}

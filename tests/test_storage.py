import argparse

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import event, market

from polymarket import cli, storage
from polymarket.fetchers import GammaError, RpcError


class Api:
    """The market API with a fixed list of markets."""
    def __init__(self, markets, fail_after=None):
        self.markets, self.fail_after, self.asked = markets, fail_after, []

    def by_token(self, tokens):
        self.asked.append(set(tokens))
        return [m for m in self.markets if {m['token1'], m['token2']} & set(tokens)]

    def by_id(self, ids):
        return [m for m in self.markets if m['id'] in set(ids)]

    def pages(self, closed, cursor=None):
        rows = [m for m in self.markets if m['closed'] == closed]
        for i in range(int(cursor or 0), max(len(rows), 1), 10):
            if self.fail_after is not None:
                if self.fail_after == 0:
                    raise GammaError('down')
                self.fail_after -= 1
            yield rows[i:i + 10], str(i + 10) if i + 10 < len(rows) else None


class Chain:
    def __init__(self, newest=1000, fail_at=None):
        self.newest, self.fail_at, self.asked = newest, fail_at, []

    def latest_block(self):
        return self.newest

    def events(self, a, b):
        self.asked.append((a, b))
        if self.fail_at is not None and a <= self.fail_at <= b:
            raise RpcError('down')
        return [event('11', block=n, index=0) for n in range(a, b + 1)]


def fetch(monkeypatch, chain, api, **more):
    monkeypatch.setattr(cli, 'PolygonClient', lambda: chain)
    monkeypatch.setattr(cli, 'GammaClient', lambda: api)
    cli.fetch_onchain(argparse.Namespace(**{'range': None, 'blocks': None, 'resume': False, 'follow': False, 'size': 100, **more}))


def ids():
    return sorted(int(i) for f in storage.market_files() for i in storage.market_ids(f))


def test_missing_ranges(data):
    assert storage.missing(5, 24, 10) == [(5, 9), (10, 19), (20, 24)]
    for a, b in ((8, 12), (20, 21)):
        storage.save_blocks(a, b, {'orderfilled': []})
    assert storage.missing(5, 24, 10) == [(5, 7), (13, 19), (22, 24)]
    assert storage.missing(8, 12, 10) == [] and storage.missing(21, 22, 10) == [(22, 22)]


def test_fetch_stops_at_a_failure_and_continues_there(data, monkeypatch):
    api = Api([market(1)])
    with pytest.raises(RpcError):
        fetch(monkeypatch, Chain(fail_at=250), api, range=[100, 399])
    assert [storage.block_range(f) for f in storage.files('orderfilled')] == [(100, 199)]
    chain = Chain()
    fetch(monkeypatch, chain, api, range=[100, 399])
    assert chain.asked == [(200, 299), (300, 399)]
    chain = Chain(newest=520 + cli.CONFIRMATIONS)
    fetch(monkeypatch, chain, api, resume=True)
    assert chain.asked == [(400, 499), (500, 520)]
    assert [pq.read_table(data / t)['block_number'].to_pylist() for t in ('trades', 'users')] == [list(range(100, 521))] * 2
    assert api.asked == [{'11'}]                                            # found once, then read from data/markets/


def test_files_have_the_columns_of_the_dataset(data, monkeypatch):
    fetch(monkeypatch, Chain(), Api([market(1)]), range=[1, 5])
    for t in ('orderfilled', 'trades', 'quant', 'users'):
        assert pq.read_schema(data / t / '1_5.parquet').equals(storage.SCHEMAS[t])
    e = storage.read_events(data / 'orderfilled/1_5.parquet')[0]
    assert e == event('11', block=1) and pq.read_table(data / 'trades')['market_id'].to_pylist() == ['1'] * 5


def test_process_after_a_market_was_added(data, monkeypatch):
    fetch(monkeypatch, Chain(), Api([]), range=[1, 5])
    assert pq.read_table(data / 'trades').num_rows == 0 and pq.read_table(data / 'orderfilled').num_rows == 5
    storage.save_markets('more', [market(1)])
    cli.process(None)
    assert pq.read_table(data / 'trades').num_rows == 5


def test_fetch_markets_adds_what_is_new(data):
    old = [market(i, closed=i % 2) for i in range(200)]
    cli.fetch_markets(None, Api(old[::-1]))
    assert ids() == list(range(200)) and not (data / 'markets/unfinished.json').exists()
    storage.save_markets('found_1', [market(205)])                              # looked up while reading the chain
    api = Api([market(i, closed=i % 2) for i in range(210)][::-1])
    cli.fetch_markets(None, api)
    assert ids() == list(range(210))                                            # every market once


def test_fetch_markets_continues_after_an_interruption(data):
    storage.save_markets('new_0', [market(i) for i in range(40)])
    everything = [market(i) for i in range(400)][::-1]
    with pytest.raises(GammaError):
        cli.fetch_markets(None, Api(everything, fail_after=20), save_every=50)
    assert 40 < len(ids()) < 400 and (data / 'markets/unfinished.json').exists()
    cli.fetch_markets(None, Api([market(i) for i in range(420)][::-1]), save_every=50)
    assert ids() == list(range(420)) and not (data / 'markets/unfinished.json').exists()


def test_update_markets(data):
    f = data / 'markets/published.parquet'
    s = pa.schema([x.with_nullable(False) if x.name == 'id' else x for x in storage.SCHEMAS['markets']])
    f.parent.mkdir()
    pq.write_table(pa.Table.from_pylist([market(1), market(2), market(3, closed=1)], s), f)
    cli.update_markets(None, Api([market(2, closed=1) | {'outcome_prices': '["1", "0"]'}]))
    got = {r['id']: r for r in pq.read_table(f).to_pylist()}
    assert set(got) == {'1', '2', '3'} and got['2']['closed'] == 1 and got['2']['outcome_prices'] == '["1", "0"]' and got['1']['closed'] == 0


def test_find_markets_skips_empty_tokens(data):
    storage.save_markets('partial', [market(1) | {'token2': ''}])
    path, = storage.market_files()
    assert storage.find_markets(path, ['11']) == {'11': ('1', '0xc1', 'e', 'token1')}


def test_fetch_markets_handles_empty_page_on_progress_interval(data):
    class EmptyAt20(Api):
        def pages(self, closed, cursor=None):
            if closed:
                yield [], None
                return
            for i in range(19):
                yield [market(i)], str(i + 1)
            yield [], None

    cli.fetch_markets(None, EmptyAt20([]), save_every=100)
    assert ids() == list(range(19))

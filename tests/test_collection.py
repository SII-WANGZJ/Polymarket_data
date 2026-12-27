"""The collection as a whole, with a made-up chain and market API: nothing twice, nothing missing.

One trade per block and one market in total.
"""
import argparse
import subprocess
import sys
from collections import Counter

import pyarrow.parquet as pq
import pytest
import requests

from polymarket import PolygonClient, cli, storage

FIRST, LAST = 99576581, 99577000
MARKET = dict(id='1', token1='11', token2='12', condition_id='c', event_id='e', closed=0)


def trade(i):
    return dict(timestamp=1700000000 + i, block_number=i, transaction_hash=f'0x{i:064x}',
                log_index=0, contract='CTF_EXCHANGE_V2', order_hash=f'0x{i:064x}',
                maker='0x'+'a'*40, taker='0x'+'b'*40, maker_asset_id='0',
                taker_asset_id='11', maker_amount_filled=600000, taker_amount_filled=1000000,
                maker_fee=0, taker_fee=0, protocol_fee=0)


class Source:
    latest = LAST + 499 + cli.CONFIRMATIONS
    listed = True

    def latest_block(self):
        return self.latest

    def events(self, a, b):
        return [trade(i) for i in range(a, min(self.latest, b) + 1)]

    def by_token(self, tokens):
        return [MARKET.copy()] if self.listed and '11' in tokens else []

    def pages(self, closed, cursor=None):
        yield ([] if closed else [MARKET.copy()]), None


@pytest.fixture
def source(tmp_path, monkeypatch):
    s = Source()
    for module in (storage, cli):
        monkeypatch.setattr(module, 'DATA_DIR', tmp_path)
    monkeypatch.setattr(cli, 'PolygonClient', lambda: s)
    monkeypatch.setattr(cli, 'GammaClient', lambda: s)
    return s


def collect(start=None, end=None):
    interval = None if start is None else (start, end)
    cli.fetch_onchain(argparse.Namespace(range=interval, blocks=None, resume=interval is None, follow=False, size=500))


def blocks(name):
    return Counter(i for p in storage.files(name)
                   for i in pq.read_table(p, columns=['block_number'])['block_number'].to_pylist())


def test_normal_resume(source):
    collect(FIRST, LAST)
    collect()
    collect()
    for name in ('orderfilled', 'trades', 'quant', 'users'):
        assert blocks(name) == Counter(range(FIRST, LAST + 500))


@pytest.mark.parametrize('request_range', [(150, 155), (100, 199), (50, 249)])
def test_archived_raw_data_cannot_cause_derived_data_loss(source, request_range):
    collect(100, 199)
    raw, = storage.files('orderfilled')
    raw.rename(raw.with_suffix('.archived'))
    files = [p for name in ('trades', 'quant', 'users') for p in storage.files(name)]
    before = {p: p.read_bytes() for p in files}
    with pytest.raises(SystemExit, match='100_199.parquet'):
        collect(*request_range)
    assert not storage.files('orderfilled')
    assert {p: p.read_bytes() for p in files} == before
    collect(200, 205)
    for name in ('trades', 'quant', 'users'):
        assert blocks(name) == Counter(range(100, 206))


def test_resume_stops_at_archived_gap_before_writing_anything(source):
    source.latest = 140 + cli.CONFIRMATIONS
    collect(100, 110)
    collect(120, 130)
    raw = storage.files('orderfilled')[-1]
    raw.rename(raw.with_suffix('.archived'))
    with pytest.raises(SystemExit, match='120_130.parquet'):
        collect()
    assert [storage.block_range(f) for f in storage.files('orderfilled')] == [(100, 110)]
    for name in ('trades', 'quant', 'users'):
        assert blocks(name) == Counter([*range(100, 111), *range(120, 131)])
    raw.with_suffix('.archived').rename(raw)
    collect()
    for name in ('orderfilled', 'trades', 'quant', 'users'):
        assert blocks(name) == Counter(range(100, 141))


def test_interrupt_before_completion_then_resume(source, monkeypatch):
    original = storage.os.replace

    def interrupted(temporary, path):
        if path.parent.name == 'orderfilled' and path.name == f'{LAST}_{LAST}.parquet':
            raise KeyboardInterrupt
        return original(temporary, path)

    with monkeypatch.context() as local:
        local.setattr(storage.os, 'replace', interrupted)
        with pytest.raises(KeyboardInterrupt):
            collect(FIRST, LAST)
    assert blocks('trades')[LAST] == 1 and not blocks('orderfilled')[LAST]
    collect()
    counts = {name: blocks(name)[LAST] for name in ('orderfilled', 'trades', 'quant', 'users')}
    assert all(n == 1 for n in counts.values()), counts
    assert not list((storage.DATA_DIR / 'orderfilled').glob(f'{storage.PENDING}*'))


def test_two_distinct_successful_nodes_even_when_first_is_down(monkeypatch):
    urls = ['https://offline.invalid', 'https://partial.invalid', 'https://complete.invalid']
    client = PolygonClient(urls=urls, wait=0)
    logs = [dict(transactionHash='0x1', logIndex=hex(i), blockNumber='0x1') for i in (1, 2)]
    seen = []

    def ask(url, method, params):
        seen.append(url)
        if url == urls[0]:
            raise requests.ConnectionError()
        return logs[:1] if url == urls[1] else logs

    monkeypatch.setattr(client, '_ask', ask)
    result = client.logs(1, 1)
    assert len(result) == 2, seen


def test_range_beyond_tip_does_not_mark_unseen_blocks_done(source):
    source.latest = FIRST + 100
    try:
        collect(FIRST, LAST)
    except (SystemExit, cli.RpcError, ValueError):
        pass  # rejecting future ranges is also acceptable
    source.latest = LAST + 499 + cli.CONFIRMATIONS
    if storage.files('orderfilled'):
        collect()
    else:
        collect(FIRST, LAST)
    assert not (set(range(FIRST, LAST + 1)) - set(blocks('orderfilled'))), 'unseen blocks skipped on resume'


def test_market_snapshot_after_collection_does_not_double_count(source):
    collect(FIRST, FIRST)
    storage.save_markets('2026-12-24/markets', [MARKET.copy()])
    cli.fetch_markets(None, client=source)
    ids = [i for p in storage.market_files() for i in storage.market_ids(p)]
    assert ids == ['1'], ids


def test_live_market_cache_sees_later_local_metadata(source):
    source.listed = False
    mapping = cli.Markets(source)
    assert mapping.find({'11'}).get('11') is None
    source.listed = True
    storage.save_markets('new_1', [MARKET.copy()])
    assert mapping.find({'11'}).get('11') == ('1', 'c', 'e', 'token1')


@pytest.mark.parametrize('resume', [True, False])
@pytest.mark.parametrize('table', ['trades', 'quant', 'users', 'orderfilled'])
def test_interrupted_at_any_step(source, monkeypatch, table, resume):
    collect(FIRST - 1000, FIRST - 1)
    replace = storage.os.replace

    def stop(unfinished, path):                                                 # the file is written, then the power fails
        if path.parent.name == table and path.suffix == '.parquet':
            raise KeyboardInterrupt
        replace(unfinished, path)

    with monkeypatch.context() as local:
        local.setattr(storage.os, 'replace', stop)
        with pytest.raises(KeyboardInterrupt):
            collect(FIRST, FIRST + 7)
    collect(*(() if resume else (FIRST + 3, LAST)))
    want = Counter(range(FIRST - 1000, LAST + 500)) if resume else Counter([*range(FIRST - 1000, FIRST), *range(FIRST + 3, LAST + 1)])
    assert all(blocks(name) == want for name in ('orderfilled', 'trades', 'quant', 'users'))
    assert not list(storage.DATA_DIR.rglob(storage.UNFINISHED))


def test_ranges_with_blocks_that_do_not_exist_yet_are_refused(source):
    source.latest = FIRST + 100
    with pytest.raises(SystemExit, match=str(FIRST + 100 - cli.CONFIRMATIONS)):
        collect(FIRST, LAST)
    assert not storage.files('orderfilled')


@pytest.mark.parametrize('command', [['--range', '500', '501'], ['--continue'], ['--range', '10', '20']])
def test_files_of_others_are_left_alone(source, monkeypatch, command):
    source.latest = 100
    monkeypatch.setattr(source, 'events', lambda a, b: [trade(i) for i in range(a, b + 1)])
    others = [storage.DATA_DIR / f for f in ('downloads/big.part', 'trades/big.part', 'trades/my_notes.parquet', 'markets/table.part')]
    trades = storage.DATA_DIR / 'trades/30_40.parquet'                          # orderfilled was deleted to save space
    for f in [*others, trades]:
        f.parent.mkdir(exist_ok=True)
        f.write_bytes(b'mine')
    try:
        cli.main(['fetch-onchain', *command])
        assert command[1:] == ['10', '20']
    except SystemExit:
        assert command[1:] != ['10', '20'] and not storage.files('orderfilled')
    assert all(f.read_bytes() == b'mine' for f in [*others, trades])


def test_a_refused_command_changes_nothing(source):
    collect(FIRST, FIRST + 7)
    (storage.DATA_DIR / f'orderfilled/{FIRST}_{FIRST + 7}.parquet').unlink()
    storage.save_markets('1/list', [MARKET.copy()])
    before = {f: f.stat().st_mtime_ns for f in storage.DATA_DIR.rglob('*.parquet')}
    for command in (['--continue'], ['--range', str(FIRST), str(FIRST + 10 ** 6)]):
        with pytest.raises(SystemExit):
            cli.main(['fetch-onchain', *command])
    assert len(before) == 5 and before == {f: f.stat().st_mtime_ns for f in storage.DATA_DIR.rglob('*.parquet')}


def test_market_lists_added_one_after_the_other(source):
    def rows(*ids, **more):
        return [MARKET | {'id': str(i), 'token1': f'{i}1', 'token2': f'{i}2', **more} for i in ids]
    storage.save_found(rows(1, 2))
    storage.save_found(rows(2, 9))
    storage.save_markets('2026-12-24/markets', rows(*range(2, 6)))
    storage.save_markets('2027-01-31/markets', rows(*range(2, 8), closed=1))
    storage.tidy_markets()
    table = pq.read_table(storage.DATA_DIR / 'markets').to_pylist()
    assert sorted(r['id'] for r in table) == ['1', '2', '3', '4', '5', '6', '7', '9'] and sum(r['closed'] for r in table) == 6
    assert len(storage.market_files()) == 2                                     # nothing was left of the older list


def test_one_answer_only_is_reported(monkeypatch, caplog):
    client = PolygonClient(urls=['https://down.invalid', 'https://up.invalid', 'https://up.invalid'], wait=0)

    def ask(url, method, params):
        if 'down' in url:
            raise requests.ConnectionError()
        return [dict(transactionHash='0x1', logIndex='0x1', blockNumber='0x1')]

    monkeypatch.setattr(client, '_ask', ask)
    assert len(client.logs(1, 1)) == 1 and 'not cross-checked' in caplog.text


def test_only_one_command_at_a_time(source):
    pytest.importorskip('fcntl')
    code = 'from polymarket.cli import main; main(["process"])'
    with storage.lock():
        env = {**storage.os.environ, 'POLYMARKET_DATA_DIR': str(storage.DATA_DIR)}
        r = subprocess.run([sys.executable, '-c', code], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and 'another command' in r.stderr
    with storage.lock():
        pass

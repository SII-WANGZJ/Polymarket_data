"""Parquet files on disk, with the columns of the published dataset.

Each trade table is a folder of files named <first block>_<last block>.parquet. A file is written only when its block range is complete,
and `orderfilled` is written last, so the names of the files in orderfilled/ say which blocks are done.
Every market has one row in the files below markets/.
"""

import contextlib
import logging
import os
import re
from bisect import bisect_left

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .config import DATA_DIR

try:
    import fcntl
except ImportError:                                                             # Windows: no lock
    fcntl = None

log = logging.getLogger(__name__)
UNFINISHED = '.polymarket-unfinished'                                           # the file being written in a folder
PENDING = '.polymarket-pending-'                                                # raw batch waiting for its three derived tables
FOUND = 'found.parquet'                                                         # markets looked up while reading the chain
UINT256 = pa.binary(32)                                                         # little-endian
AMOUNTS = ('maker_amount_filled', 'taker_amount_filled', 'maker_fee', 'taker_fee', 'protocol_fee')
MS = pa.timestamp('ms', tz='UTC')
_PLACE = [('timestamp', pa.uint64()), ('block_number', pa.uint64()), ('transaction_hash', pa.string()), ('log_index', pa.uint32())]
_MARKET = [(k, pa.string()) for k in ('market_id', 'condition_id', 'event_id')]
_VALUE = [(k, pa.float64()) for k in ('price', 'usd_amount', 'token_amount')]


def _strings(*names):
    return [(k, pa.string()) for k in names]


SCHEMAS = {k: pa.schema(v) for k, v in {
    'orderfilled': _PLACE + _strings('contract', 'order_hash', 'maker', 'taker', 'maker_asset_id', 'taker_asset_id')
                   + [(k, UINT256) for k in AMOUNTS],
    'trades': _PLACE + _strings('contract') + _MARKET + _strings('maker', 'taker') + _VALUE
              + _strings('maker_direction', 'taker_direction', 'nonusdc_side', 'asset_id'),
    'quant': _PLACE + _MARKET + _VALUE + _strings('side', 'maker', 'taker'),
    'users': _PLACE + _strings('address', 'role', 'direction') + [_VALUE[1], _VALUE[2], _VALUE[0]] + _MARKET + _strings('nonusdc_side'),
    'markets': _strings('id', 'question', 'slug', 'condition_id', 'token1', 'token2', 'answer1', 'answer2')
               + [(k, pa.uint8()) for k in ('closed', 'active', 'archived')] + _strings('outcome_prices') + [('volume', pa.float64())]
               + _strings('event_id', 'event_slug', 'event_title') + [(k, MS) for k in ('created_at', 'end_date', 'updated_at')]
               + [('neg_risk', pa.uint8())],
}.items()}


def write(path, batches, schema):
    """Write a file completely or not at all. What a crash leaves behind has the same name every time, so the next file replaces it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    unfinished = path.parent / UNFINISHED
    with pq.ParquetWriter(unfinished, schema, compression='zstd') as f:
        for b in batches:
            f.write_table(b)
    os.replace(unfinished, path)


@contextlib.contextmanager
def lock():
    """Only one command at a time may write to the data folder. Raises BlockingIOError if another one does."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(DATA_DIR / '.lock', 'w') as f:
        if fcntl:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


# ---- trade tables

def block_range(path):
    first, last = path.stem.split('_')
    return int(first), int(last)


def files(table):
    return sorted((f for f in (DATA_DIR / table).glob('*.parquet') if re.fullmatch('[0-9]+_[0-9]+', f.stem)), key=block_range)


def prepare_ranges(ranges):
    """Check all requested gaps before removing any files from interrupted writes."""
    raw = DATA_DIR / 'orderfilled'

    def overlaps(first, last):
        i = bisect_left(ranges, first, key=lambda pair: pair[1])
        return i < len(ranges) and ranges[i][0] <= last

    pending = {}
    for path in raw.glob(f'{PENDING}*'):
        stem = path.name.removeprefix(PENDING)
        if re.fullmatch('[0-9]+_[0-9]+', stem) and path.is_file() and overlaps(*map(int, stem.split('_'))):
            pending[f'{stem}.parquet'] = path

    # A user may have archived orderfilled/. Missing raw files alone never authorize deletion.
    interrupted = []
    for table in ('trades', 'quant', 'users'):
        for f in files(table):
            if not overlaps(*block_range(f)):
                continue
            if f.name not in pending or (raw / f.name).exists():
                raise FileExistsError(
                    f'Refusing to overwrite {f}. Restore orderfilled/{f.name} or set POLYMARKET_DATA_DIR to a separate location.'
                )
            interrupted.append(f)
    for f in interrupted:
        f.unlink()
    for path in pending.values():
        path.unlink()


def missing(first, last, size):
    """The blocks of first..last that are not on disk yet, cut into ranges that end at multiples of `size`."""
    out, at = [], first
    for a, b in [block_range(f) for f in files('orderfilled')] + [(last + 1, last + 1)]:
        while at < min(a, last + 1):
            end = min(at - at % size + size - 1, a - 1, last)
            out.append((at, end))
            at = end + 1
        at = max(at, b + 1)
    return out


def save_blocks(first, last, tables):
    """Rows of the four trade tables for one block range."""
    stem = f'{first}_{last}'
    raw = DATA_DIR / 'orderfilled'
    pending = raw / f'{PENDING}{stem}'
    if 'orderfilled' in tables:
        rows = [r | {k: r[k].to_bytes(32, 'little') for k in AMOUNTS} for r in tables['orderfilled']]
        write(pending, [pa.Table.from_pylist(rows, SCHEMAS['orderfilled'])], SCHEMAS['orderfilled'])
    for name, rows in tables.items():
        if name != 'orderfilled':
            write(DATA_DIR / name / f'{stem}.parquet', [pa.Table.from_pylist(rows, SCHEMAS[name])], SCHEMAS[name])
    if 'orderfilled' in tables:
        # Publishing the raw file also removes the evidence of an unfinished write, atomically.
        os.replace(pending, raw / f'{stem}.parquet')


def read_events(path):
    rows = pq.read_table(path).to_pylist()
    return [r | {k: int.from_bytes(r[k], 'little') for k in AMOUNTS} for r in rows]


# ---- markets

def market_files():
    return sorted((DATA_DIR / 'markets').rglob('*.parquet'))


def save_markets(name, rows):
    if rows:
        write(DATA_DIR / 'markets' / f'{name}.parquet', [pa.Table.from_pylist(rows, SCHEMAS['markets'])], SCHEMAS['markets'])


def save_found(rows):
    path = DATA_DIR / 'markets' / FOUND
    old = {r['id']: r for r in pq.read_table(path).to_pylist()} if path.exists() else {}
    save_markets(path.stem, list((old | {r['id']: r for r in rows}).values()))


def tidy_markets():
    """Leave one row per market. A list that was added later counts before an older one, and any list before `found`."""
    paths = sorted(market_files(), key=lambda f: (f.name == FOUND, -f.stat().st_mtime_ns, f))
    if len(paths) < 2:
        return
    ids = [pq.read_table(f, columns=['id'])['id'].cast(pa.string()) for f in paths]
    rows = pa.concat_tables(pa.table({'id': x, 'file': pa.repeat(i, len(x))}) for i, x in enumerate(ids))
    count = rows.group_by('id').aggregate([('file', 'min'), ('file', 'count')])
    count = count.filter(pc.greater(count['file_count'], 1))
    for i, path in enumerate(paths):
        elsewhere = count.filter(pc.less(count['file_min'], i))['id'].combine_chunks()
        twice = pc.sum(pc.is_in(ids[i], elsewhere)).as_py() or 0
        if twice == len(ids[i]):
            path.unlink()
        elif twice:
            rewrite_markets(path, elsewhere)
        if twice:
            log.info('%s: %s markets are in another file as well, removed here', path.name, f'{twice:,}')


def market_ids(path, only_open=False):
    t = pq.read_table(path, columns=['id', 'closed'])
    return (t.filter(pc.equal(t['closed'], 0)) if only_open else t)['id'].to_pylist()


def find_markets(path, tokens):
    """{token: (market id, condition id, event id, 'token1' or 'token2')} for those of the tokens that are in the file."""
    wanted, out = pa.array(tokens, pa.string()), {}
    f = pq.ParquetFile(path)
    for b in f.iter_batches(columns=['token1', 'token2', 'id', 'condition_id', 'event_id']):
        b = b.filter(pc.or_(pc.is_in(b['token1'], wanted), pc.is_in(b['token2'], wanted)))
        for r in b.to_pylist():
            out |= {r[k]: (r['id'], r['condition_id'], r['event_id'], k) for k in ('token1', 'token2') if r[k]}
    return out


def rewrite_markets(path, drop, add=()):
    """Take the markets with the ids `drop` out of a file and add new rows."""
    f = pq.ParquetFile(path)

    def batches():
        for b in f.iter_batches():
            yield pa.Table.from_batches([b.filter(pc.invert(pc.is_in(b['id'], drop)))]).cast(SCHEMAS['markets'])
        yield pa.Table.from_pylist(list(add), SCHEMAS['markets'])
    write(path, batches(), SCHEMAS['markets'])

"""Command line: python -m polymarket <command>. Ctrl-C stops a command; everything finished until then is kept."""

import argparse
import json
import logging
import signal
import sys
import time

import pyarrow as pa

from . import storage
from .config import DATA_DIR
from .fetchers import GammaClient, GammaError, PolygonClient, RpcError
from .processors import derive, traded_token

log = logging.getLogger('polymarket')
CONFIRMATIONS = 30                                                              # the newest blocks are skipped: the chain can still reorganize them


class Markets:
    """The market of a token: from data/markets/ if it is there, otherwise from the API (and then kept in data/markets/)."""

    def __init__(self, client=None):
        storage.tidy_markets()
        self.client, self.known = client or GammaClient(), {}

    def find(self, tokens):
        for path in storage.market_files():
            new = [t for t in tokens if t not in self.known]
            if new:
                self.known |= storage.find_markets(path, new)
        new = sorted(t for t in tokens if t not in self.known)
        if new:
            log.info('  looking up %d tokens at the market API', len(new))
            rows = self.client.by_token(new)
            if rows:
                storage.save_found(rows)
            for r in rows:
                self.known |= {r[k]: (r['id'], r['condition_id'], r['event_id'], k) for k in ('token1', 'token2') if r[k]}
        return self.known                                                       # a token without a market is looked up again next time


def tables(events, markets):
    found = markets.find({traded_token(e) for e in events})
    return {'orderfilled': events, **derive(events, found)}


def report(first, last, t):
    unlisted = len(t['orderfilled']) - len(t['users'])
    log.info('blocks %d-%d: %s%s', first, last, ', '.join(f'{len(t[k]):,} {k}' for k in ('orderfilled', 'trades')),
             f' ({unlisted:,} events of tokens without a listed market)' if unlisted else '')


def fetch_onchain(args):
    done = storage.files('orderfilled')
    if args.resume and not done:
        sys.exit('nothing to continue from yet: use --blocks or --range first')
    chain = PolygonClient()
    newest = chain.latest_block() - CONFIRMATIONS
    if args.range:
        if args.range[1] > newest:
            sys.exit(f'the newest block that can be read is {newest}')
        first, newest = args.range
    else:
        first = newest - args.blocks + 1 if args.blocks else storage.block_range(done[0])[0]
    markets = None
    while True:
        todo = storage.missing(first, newest, args.size)
        if args.follow:                                                         # full-size files only
            todo = [(a, b) for a, b in todo if b < newest or (b + 1) % args.size == 0]
        if todo:
            try:
                storage.prepare_ranges(todo)
            except FileExistsError as error:
                sys.exit(str(error))
            if markets is None:
                markets = Markets()
        for a, b in todo:
            t = tables(chain.events(a, b), markets)
            storage.save_blocks(a, b, t)
            report(a, b, t)
        if not args.follow:
            return
        time.sleep(10)
        newest = chain.latest_block() - CONFIRMATIONS


def process(args):
    """work out trades, quant and users again from the stored events, for example after new markets were added"""
    markets = Markets()
    for path in storage.files('orderfilled'):
        a, b = storage.block_range(path)
        t = tables(storage.read_events(path), markets)
        storage.save_blocks(a, b, {k: v for k, v in t.items() if k != 'orderfilled'})
        report(a, b, t)


def fetch_markets(args, client=None, save_every=5000):
    """add the markets that are not in data/markets/ yet

    Newest first, open and closed ones separately; a list ends after three pages in a row with nothing new.
    """
    client, resume = client or GammaClient(), DATA_DIR / 'markets/unfinished.json'
    storage.tidy_markets()
    listed = {i for f in storage.market_files() if f.name != storage.FOUND for i in storage.market_ids(f)}
    found = {i for f in storage.market_files() if f.name == storage.FOUND for i in storage.market_ids(f)}
    log.info('%s markets are here already', f'{len(listed | found):,}')
    lists = [[False, None], [True, None]]
    if resume.exists():                                                         # first finish the run that was interrupted
        lists = json.loads(resume.read_text()) + lists
    rows, new = [], 0

    def save():
        nonlocal rows, new
        storage.save_markets(f'new_{time.time_ns()}', rows)
        new, rows = new + len(rows), []
        resume.parent.mkdir(parents=True, exist_ok=True)
        resume.write_text(json.dumps([x for x in lists if x[1]]))

    while lists:
        closed, start = lists[0]
        idle = 0
        for n, (page, cursor) in enumerate(client.pages(closed, start), 1):
            fresh = [m for m in page if m['id'] not in listed]
            rows += [m for m in fresh if m['id'] not in found]
            listed |= {m['id'] for m in fresh}
            idle = 0 if fresh else idle + 1
            lists[0][1] = cursor
            if len(rows) >= save_every:
                save()
            if n % 20 == 0 and page:
                log.info('%s markets, page %d: %s new, back to %s', 'closed' if closed else 'open', n, f'{new + len(rows):,}', page[-1]['created_at'])
            if idle == 3:
                break
        lists.pop(0)
        save()
    resume.unlink()
    log.info('%s new markets', f'{new:,}')


def update_markets(args, client=None):
    """get new metadata (closed, outcome_prices, volume, ...) for the markets that were still open"""
    client = client or GammaClient()
    storage.tidy_markets()
    for path in storage.market_files():
        ids, rows = storage.market_ids(path, only_open=True), {}
        try:
            for i in range(0, len(ids), 1000):
                rows |= {r['id']: r for r in client.by_id(ids[i:i + 1000])}
                log.info('%s: %s of %s open markets', path.name, f'{min(i + 1000, len(ids)):,}', f'{len(ids):,}')
        finally:
            if rows:
                storage.rewrite_markets(path, pa.array(list(rows), pa.string()), rows.values())


def main(argv=None):
    parser = argparse.ArgumentParser(prog='python -m polymarket', description=__doc__)
    parser.add_argument('-v', '--verbose', action='store_true', help='also show failed requests')
    commands = parser.add_subparsers(dest='command', required=True)

    p = commands.add_parser('fetch-onchain', help='read blocks from Polygon into orderfilled, trades, quant and users')
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument('-r', '--range', nargs=2, type=int, metavar=('FIRST', 'LAST'), help='these blocks')
    what.add_argument('-b', '--blocks', type=int, help='the newest N blocks')
    what.add_argument('-c', '--continue', dest='resume', action='store_true', help='all blocks from the first stored one until now that are missing')
    p.add_argument('-f', '--follow', action='store_true', help='keep going as new blocks arrive (not with --range)')
    p.add_argument('--size', type=int, default=500, help='blocks per file (default 500, about 12 minutes)')
    p.set_defaults(run=fetch_onchain)
    for name, run in (('fetch-markets', fetch_markets), ('update-markets', update_markets), ('process', process)):
        p = commands.add_parser(name, help=run.__doc__.split('\n')[0])
        p.set_defaults(run=run)

    args = parser.parse_args(argv)
    if args.command == 'fetch-onchain':
        if args.follow and args.range:
            parser.error('--follow does not go with --range')
        if args.size < 1 or (args.blocks is not None and args.blocks < 1) or (args.range and not 0 < args.range[0] <= args.range[1]):
            parser.error('block numbers must be positive and in order')
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format='%(asctime)s %(message)s', datefmt='%H:%M:%S')
    logging.getLogger('urllib3').setLevel(logging.WARNING)
    signal.signal(signal.SIGTERM, signal.default_int_handler)                   # `kill` ends like Ctrl-C
    try:
        with storage.lock():
            args.run(args)
    except BlockingIOError:
        sys.exit(f'another command is writing to {DATA_DIR}/ at the moment')
    except KeyboardInterrupt:
        sys.exit('stopped; what is finished is kept')
    except (GammaError, RpcError) as e:
        sys.exit(f'{e}\nstopped; what is finished is kept')


if __name__ == '__main__':
    main()

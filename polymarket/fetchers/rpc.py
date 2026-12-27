"""OrderFilled events from Polygon nodes (JSON-RPC)."""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import islice
from urllib.parse import urlsplit

import requests

from ..config import EXCHANGES, ORDER_FILLED_V1, ORDER_FILLED_V2, RPC_URLS
from ..processors.decoder import decode_log

log = logging.getLogger(__name__)
FILTER = {'address': list(EXCHANGES), 'topics': [[ORDER_FILLED_V1, ORDER_FILLED_V2]]}


class RpcError(RuntimeError):
    """No node gave an answer. The blocks asked for are unknown, not empty."""


class PolygonClient:
    def __init__(self, urls=None, workers=4, chunk=10, wait=0.5):
        self.urls, self.workers, self.chunk, self.wait = list(dict.fromkeys(urls or RPC_URLS)), workers, chunk, wait
        self._local, self._times = threading.local(), {}

    def _ask(self, url, method, params):
        if not hasattr(self._local, 'http'):
            self._local.http = requests.Session()
        r = self._local.http.post(url, json={'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}, timeout=30)
        r.raise_for_status()
        answer = r.json()
        if answer.get('result') is None:
            raise ValueError(answer.get('error', 'no result'))
        return answer['result']

    def _answers(self, method, params, rounds=4):
        """The answers of different nodes, one after the other. Raises RpcError if no node answers at all."""
        left = list(self.urls)
        for k, url in ((k, url) for k in range(rounds) for url in self.urls):
            if url not in left:
                continue
            try:
                answer = self._ask(url, method, params)
            except requests.RequestException as e:                              # not its text: it contains the node's URL, possibly with a key
                error = f'{urlsplit(url).hostname}: {type(e).__name__} {e.response.status_code if e.response is not None else ""}'.rstrip()
            except ValueError as e:                                             # the node's own message
                error = f'{urlsplit(url).hostname}: {e}'
            else:
                left.remove(url)
                yield answer
                continue
            log.debug('%s failed at %s', method, error)
            time.sleep(self.wait * (k + 1))
        if len(left) == len(self.urls):
            raise RpcError(f'{method} failed at every node, last at {error}')

    def call(self, method, params):
        """The first answer of any node."""
        return next(self._answers(method, params))

    def latest_block(self):
        return int(self.call('eth_blockNumber', []), 16)

    def block_time(self, block):
        if block not in self._times:
            self._times[block] = int(self.call('eth_getBlockByNumber', [hex(block), False])['timestamp'], 16)
        return self._times[block]

    def logs(self, first, last):
        """The raw logs of a few blocks. A node can leave logs out without an error, so the answers of two different nodes are united."""
        answers = islice(self._answers('eth_getLogs', [FILTER | {'fromBlock': hex(first), 'toBlock': hex(last)}]), 2)
        found = [{(x['transactionHash'], x['logIndex']): x for x in a if not x.get('removed')} for a in answers]
        if len(found) < min(2, len(self.urls)):
            log.warning('only one node answered for blocks %d-%d: its events are not cross-checked', first, last)
        if len({frozenset(x) for x in found}) > 1:
            log.warning('two nodes gave %s events for blocks %d-%d, using all of them', ' and '.join(str(len(x)) for x in found), first, last)
        merged = {}
        for x in found:
            for k, v in x.items():
                if k not in merged or (v.get('blockTimestamp') and not merged[k].get('blockTimestamp')):
                    merged[k] = v
        return list(merged.values())

    def events(self, first, last):
        """The decoded events of blocks first..last (both included), in chain order, with the time of their block."""
        def part(a):
            return [decode_log(x, int(x['blockTimestamp'], 16) if x.get('blockTimestamp') else self.block_time(int(x['blockNumber'], 16)))
                    for x in self.logs(a, min(a + self.chunk - 1, last))]
        with ThreadPoolExecutor(self.workers) as pool:
            rows = [e for part_rows in pool.map(part, range(first, last + 1, self.chunk)) for e in part_rows]
        return sorted(rows, key=lambda e: (e['block_number'], e['log_index']))

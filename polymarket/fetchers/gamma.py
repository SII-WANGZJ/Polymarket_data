"""Market metadata from Polymarket's public Gamma API."""

import json
import time
from datetime import UTC, datetime

import requests

from ..config import GAMMA_API_URL

PAGE = 100                                                                      # the API returns no more per request


class GammaError(RuntimeError):
    """The API gave no answer. This is not the same as 'no such market'."""


class GammaClient:
    def __init__(self, tries=6, wait=1.0):
        self.tries, self.wait, self.http = tries, wait, requests.Session()
        self.http.headers['User-Agent'] = 'polymarket-data'

    def get(self, endpoint, **params):
        for k in range(self.tries):
            try:
                r = self.http.get(f'{GAMMA_API_URL}/{endpoint}', params=params, timeout=60)
                if r.status_code == 200:
                    return r.json()
                error = f'status {r.status_code}: {r.text[:200]}'
                if 400 <= r.status_code < 500 and r.status_code != 429:         # the request itself is wrong
                    break
            except (requests.RequestException, ValueError) as e:
                error = e
            time.sleep(self.wait * (k + 1))
        raise GammaError(f'{endpoint}: {error}')

    def pages(self, closed, cursor=None):
        """All closed or all open markets, newest first: (rows, cursor of the next page or None) page by page."""
        while True:
            more = {'after_cursor': cursor} if cursor else {}
            answer = self.get('markets/keyset', limit=PAGE, order='createdAt', ascending='false', closed=str(closed).lower(), **more)
            cursor = answer.get('next_cursor') if answer['markets'] else None
            yield [parse_market(m) for m in answer['markets']], cursor
            if not cursor:
                return

    def _lookup(self, field, values, size):
        out = {}
        for i in range(0, len(values), size):
            for closed in ('false', 'true'):                                    # without this, the API answers for open markets only
                for m in self.get('markets', limit=PAGE, closed=closed, **{field: values[i:i + size]}):
                    row = parse_market(m)
                    out[row['id']] = row
        return list(out.values())

    def by_token(self, tokens):
        return self._lookup('clob_token_ids', list(tokens), 40)

    def by_id(self, ids):
        return self._lookup('id', list(ids), PAGE)


def _list(value):
    return [str(x) for x in (json.loads(value) if isinstance(value, str) and value else value or [])]


def _time(value):
    try:
        t = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return t.replace(microsecond=0, tzinfo=t.tzinfo or UTC)


def parse_market(raw):
    """One market of the API as a row of the table `markets`."""
    answers, tokens = (_list(raw.get(k)) + ['', ''] for k in ('outcomes', 'clobTokenIds'))
    event = (raw.get('events') or [{}])[0]
    return {
        'id': str(raw['id']), 'question': raw.get('question') or '', 'slug': raw.get('slug') or '', 'condition_id': raw.get('conditionId') or '',
        'token1': tokens[0], 'token2': tokens[1], 'answer1': answers[0], 'answer2': answers[1],
        'closed': int(bool(raw.get('closed'))), 'active': int(bool(raw.get('active'))), 'archived': int(bool(raw.get('archived'))),
        'outcome_prices': str(_list(raw.get('outcomePrices'))), 'volume': float(raw.get('volume') or 0),
        'event_id': str(event.get('id') or ''), 'event_slug': event.get('slug') or '', 'event_title': event.get('title') or '',
        'created_at': _time(raw.get('createdAt')), 'end_date': _time(raw.get('endDate')), 'updated_at': _time(raw.get('updatedAt')),
        'neg_risk': int(bool(raw.get('negRisk'))),
    }

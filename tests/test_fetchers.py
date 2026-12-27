import pytest

from polymarket.fetchers import GammaClient, GammaError, PolygonClient, RpcError
from polymarket.fetchers.gamma import parse_market


class Nodes(PolygonClient):
    """Nodes that answer from a dictionary: url -> list of logs, or an exception."""
    def __init__(self, answers, **more):
        super().__init__(list(answers), wait=0, **more)
        self.answers, self.asked = answers, []

    def _ask(self, url, method, params):
        self.asked.append((url, method))
        a = self.answers[url]
        if isinstance(a, Exception):
            raise a
        if method == 'eth_getBlockByNumber':
            return {'timestamp': hex(1000 + int(params[0], 16))}
        return [x for x in a if int(params[0]['fromBlock'], 16) <= int(x['blockNumber'], 16) <= int(params[0]['toBlock'], 16)]


def copies(raw, n):
    return [raw['copy'](raw['v2']) | {'blockNumber': hex(100 + i // 2), 'logIndex': hex(i)} for i in range(n)]


def test_events_are_complete_and_in_order(raw):
    x = copies(raw, 90)
    got = Nodes({'http://a/': x[::-1], 'http://b/': x}).events(100, 144)
    assert [e['log_index'] for e in got] == list(range(90)) and [e['block_number'] for e in got] == [100 + i // 2 for i in range(90)]
    assert not Nodes({'http://a/': []}).events(100, 144)


def test_a_node_that_leaves_logs_out_is_noticed(raw):
    x = copies(raw, 20)
    assert len(Nodes({'http://a/': x[:4], 'http://b/': x[2:]}).events(100, 109)) == 20


def test_a_failed_request_is_never_an_empty_answer(raw):
    down, x = ValueError('limit'), copies(raw, 6)
    assert len(Nodes({'http://a/': down, 'http://b/': x, 'http://c/': down}).events(100, 109)) == 6
    with pytest.raises(RpcError):
        Nodes({'http://a/': down, 'http://b/': down}).events(100, 109)


def test_no_key_of_a_node_in_messages(caplog):
    caplog.set_level('DEBUG', 'polymarket')
    with pytest.raises(RpcError) as e:                                          # nothing listens there
        PolygonClient(['http://user:SECRET@127.0.0.1:9/v2/SECRET'], wait=0).latest_block()
    assert '127.0.0.1' in str(e.value) and 'SECRET' not in str(e.value) + caplog.text


def test_block_times_are_real_ones(raw):
    x = copies(raw, 4)
    for y in x:
        del y['blockTimestamp']
    n = Nodes({'http://a/': x})
    assert [e['timestamp'] for e in n.events(100, 101)] == [1100, 1100, 1101, 1101]


def test_logs_merge_preserves_block_timestamp(raw):
    with_ts = copies(raw, 2)
    without_ts = copies(raw, 2)
    for y in without_ts:
        del y['blockTimestamp']
    n = Nodes({'http://a/': with_ts, 'http://b/': without_ts})
    got = n.events(100, 100)
    assert len(got) == 2 and all(m != 'eth_getBlockByNumber' for _, m in n.asked)


class Answer:
    def __init__(self, status, body=None):
        self.status_code, self.body, self.text = status, body, str(body)

    def json(self):
        return self.body


def api(answers):
    c, asked = GammaClient(tries=3, wait=0), []
    c.http.get = lambda url, params, timeout: asked.append(params) or answers.pop(0)
    return c, asked


def test_pages_follow_the_cursor():
    c, asked = api([Answer(200, {'markets': [{'id': 2}], 'next_cursor': 'x'}), Answer(429), Answer(200, {'markets': [{'id': 1}]})])
    assert [([m['id'] for m in p], n) for p, n in c.pages(True)] == [(['2'], 'x'), (['1'], None)]
    assert 'after_cursor' not in asked[0] and asked[-1]['after_cursor'] == 'x' and asked[0]['closed'] == 'true'


def test_no_answer_is_an_error():
    for bad in ([Answer(500)] * 3, [Answer(422, 'offset too large')]):
        with pytest.raises(GammaError):
            list(api(bad)[0].pages(False))


def test_look_up_asks_for_open_and_closed_markets():
    c, asked = api([Answer(200, []), Answer(200, [{'id': 5, 'clobTokenIds': '["1", "2"]', 'outcomes': '["Yes", "No"]'}])])
    m, = c.by_token(['1'])
    assert (m['id'], m['token1'], m['token2'], m['answer2']) == ('5', '1', '2', 'No') and [p['closed'] for p in asked] == ['false', 'true']


def test_market_with_missing_fields():
    m = parse_market({'id': 1, 'endDate': 'soon', 'createdAt': '2026-12-27T05:00:16.223198Z', 'volume': '', 'clobTokenIds': None, 'negRisk': True,
                      'outcomePrices': '["1", "0"]'})
    assert m['token1'] == '' and m['end_date'] is None and str(m['created_at']) == '2026-12-27 05:00:16+00:00'
    assert m['volume'] == 0 and m['neg_risk'] == 1
    assert m['outcome_prices'] == "['1', '0']"                                 # as in the published table

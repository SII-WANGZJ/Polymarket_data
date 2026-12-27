import pytest
from conftest import event

from polymarket.config import EXCHANGES
from polymarket.processors import decode_log, derive

MARKETS = {'7': ('m', 'c', 'e', 'token1'), '8': ('m', 'c', 'e', 'token2'), '9': None}


def test_decode_v1(raw):
    e = decode_log(raw['v1'], 1765105043)
    assert e['contract'] == 'CTF_EXCHANGE' and e['block_number'] == 80000000 and e['log_index'] == 264
    assert e['maker'] == '0x3884bd1818429a154afa3584a49ec809f6245d51' and e['taker'] == '0xc904cd69bbe71365ef1ca103cb82a221c7fdf8d2'
    assert e['maker_asset_id'] == str(0xd4cfd01e9351c72808cd5fecc91fa5992493b3a21a10d481ce9ca886dc9f91db) and e['taker_asset_id'] == '0'
    assert (e['maker_amount_filled'], e['taker_amount_filled'], e['maker_fee']) == (7155554, 3219999, 0)


def test_decode_v2_and_its_side(raw):
    e = decode_log(raw['v2'], 0)                                                # side 0: the maker buys
    token = str(0xa600080b8db7f818e03d6acb50de16faab83b96fc673bbf4d914b7d696e48f7b)
    assert e['contract'] == 'NEGRISK_CTF_EXCHANGE_V2' and (e['maker_asset_id'], e['taker_asset_id']) == ('0', token)
    x = raw['v2']
    x['data'] = '0x' + f'{1:064x}' + x['data'][66:]                             # side 1: the maker sells
    e = decode_log(x, 0)
    assert (e['maker_asset_id'], e['taker_asset_id']) == (token, '0')


def test_unknown_event_is_an_error(raw):
    x = raw['v1']
    x['topics'][0] = '0x' + '0' * 64
    with pytest.raises(ValueError):
        decode_log(x, 0)


def test_buy_and_sell():
    t = derive([event(buys=True), event(buys=False, index=1)], MARKETS)
    assert [(x['maker_direction'], x['taker_direction'], x['price'], x['usd_amount'], x['token_amount']) for x in t['trades']] == \
        [('BUY', 'SELL', .6, .6, 1.), ('SELL', 'BUY', .6, .6, 1.)]
    assert [x['side'] for x in t['quant']] == ['SELL', 'BUY'] and [x['role'] for x in t['users']] == ['maker', 'maker']


def test_no_token_is_turned_to_yes_in_quant_only():
    t = derive([event('8', buys=True)], MARKETS)
    assert t['trades'][0]['price'] == .6 and t['trades'][0]['nonusdc_side'] == 'token2' and t['users'][0]['price'] == .6
    assert t['quant'][0]['price'] == pytest.approx(.4) and t['quant'][0]['side'] == 'BUY'      # the taker sells NO, which is buying YES


@pytest.mark.parametrize('exchange', EXCHANGES)
def test_summary_events_are_no_trades(exchange):
    t = derive([event(taker=exchange)], MARKETS)
    assert not t['trades'] and not t['quant'] and t['users'][0]['role'] == 'taker'


def test_events_without_market_or_price():
    t = derive([event('9'), event('unknown')], MARKETS)
    assert t == {'trades': [], 'quant': [], 'users': []}
    t = derive([event(paid=0), event(paid=1, tokens=10**9), event(tokens=0)], MARKETS)     # price rounds to 0
    assert not t['trades'] and len(t['users']) == 3

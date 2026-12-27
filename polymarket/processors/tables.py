"""The tables `trades`, `quant` and `users`, worked out from the events and the market of each token.

The rules are those of the published dataset, see https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data
"""

from ..config import EXCHANGES

FLIP = {'BUY': 'SELL', 'SELL': 'BUY'}


def nearest(x, digits):
    """Rounded as in the published tables: scale, round to the nearest whole number, scale back."""
    return round(x * 10 ** digits) / 10 ** digits


def traded_token(event):
    """The outcome token of an event; the other side is the collateral, asset 0."""
    return event['taker_asset_id'] if event['maker_asset_id'] == '0' else event['maker_asset_id']


def derive(events, markets):
    """Rows of trades, quant and users. `markets`: token -> (market id, condition id, event id, 'token1' or 'token2').

    Events of tokens without a market appear in none of the three. When a taker order is matched, the exchange emits one event
    per maker order and one summary event for the taker order, whose `taker` is the exchange itself. `users` holds both, one row
    per filled order; `trades` and `quant` hold only the first kind, one row per fill, without fills whose price rounds to 0.
    """
    trades, quant, users = [], [], []
    for e in events:
        token = traded_token(e)
        if not markets.get(token):
            continue
        market_id, condition_id, event_id, side = markets[token]
        buys = e['maker_asset_id'] == '0'
        paid, tokens = (e['maker_amount_filled'], e['taker_amount_filled']) if buys else (e['taker_amount_filled'], e['maker_amount_filled'])
        direction = 'BUY' if buys else 'SELL'
        summary = e['taker'] in EXCHANGES
        row = {k: e[k] for k in ('timestamp', 'block_number', 'transaction_hash', 'log_index')}
        row |= {'market_id': market_id, 'condition_id': condition_id, 'event_id': event_id, 'usd_amount': nearest(paid / 1e6, 2),
                'token_amount': nearest(tokens / 1e6, 2), 'price': nearest(paid / tokens, 6) if tokens else 0.0}
        users.append(row | {'address': e['maker'], 'role': 'taker' if summary else 'maker', 'direction': direction, 'nonusdc_side': side})
        if summary or not row['price']:
            continue
        row |= {'maker': e['maker'], 'taker': e['taker']}
        trades.append(row | {'contract': e['contract'], 'maker_direction': direction, 'taker_direction': FLIP[direction], 'nonusdc_side': side,
                             'asset_id': token})
        yes = side == 'token1'
        quant.append(row | {'price': row['price'] if yes else 1 - row['price'], 'side': FLIP[direction] if yes else direction})
    return {'trades': trades, 'quant': quant, 'users': users}

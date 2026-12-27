"""One raw OrderFilled log to one row of the table `orderfilled`."""

from ..config import EXCHANGES, ORDER_FILLED_V1, ORDER_FILLED_V2


def decode_log(log, timestamp):
    """Decode a log as the node returns it (JSON-RPC, hexadecimal strings). Amounts stay integers in units of 1e-6.

    Topics (all versions): signature, order hash, maker, taker.
    Data, V1:              maker asset, taker asset, maker amount, taker amount, fee
    Data, V2 and V3:       side (0 = the maker buys), token, maker amount, taker amount, fee, ...
    Asset 0 is the collateral (USDC). There is one fee per event, the fee of the order that was filled.
    """
    signature, order_hash, maker, taker = log['topics']
    words = [int(log['data'][i:i + 64], 16) for i in range(2, 2 + 5 * 64, 64)]
    if signature == ORDER_FILLED_V1:
        gives, gets = words[0], words[1]
    elif signature == ORDER_FILLED_V2 and words[0] in (0, 1):
        gives, gets = (0, words[1]) if words[0] == 0 else (words[1], 0)
    else:
        raise ValueError(f'not an OrderFilled event of a known version: {log}')
    return {
        'timestamp': timestamp,
        'block_number': int(log['blockNumber'], 16),
        'transaction_hash': log['transactionHash'].lower(),
        'log_index': int(log['logIndex'], 16),
        'contract': EXCHANGES[log['address'].lower()],
        'order_hash': order_hash.lower(),
        'maker': '0x' + maker[-40:].lower(),
        'taker': '0x' + taker[-40:].lower(),
        'maker_asset_id': str(gives),
        'taker_asset_id': str(gets),
        'maker_amount_filled': words[2],
        'taker_amount_filled': words[3],
        'maker_fee': words[4],
        'taker_fee': 0,
        'protocol_fee': 0,
    }

"""Polymarket trades from the Polygon chain, in the format of the dataset SII-WANGZJ/Polymarket_data."""

from .fetchers import GammaClient, GammaError, PolygonClient, RpcError
from .processors import decode_log, derive, traded_token

__version__ = '2.0.0'
__all__ = ['GammaClient', 'GammaError', 'PolygonClient', 'RpcError', 'decode_log', 'derive', 'traded_token']

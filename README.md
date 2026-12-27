<div align="center">

<h1>Polymarket Data</h1>

<h3>On-chain order-book trading history of Polymarket, November 2022 – December 2026</h3>

<p>
<b>Zhengjie Wang</b><sup>1,2</sup>, <b>Yikang Li</b><sup>1</sup>
</p>

<p>
<sup>1</sup>Shanghai Innovation Institute &nbsp;&nbsp; <sup>2</sup>Westlake University
</p>

</div>

<p align="center">
  <a href="https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data">
    <img src="https://img.shields.io/badge/Hugging%20Face-Dataset-yellow.svg" alt="HuggingFace Dataset"/>
  </a>
  <a href="https://github.com/SII-WANGZJ/Polymarket_data/blob/main/LICENSE">
    <img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License"/>
  </a>
  <a href="https://www.python.org/downloads/">
    <img src="https://img.shields.io/badge/Python-3.12+-blue.svg" alt="Python 3.12+"/>
  </a>
</p>

---

[Polymarket](https://polymarket.com) is a prediction market: people trade shares in the outcomes of real-world events, and the price of a share can be read as the probability the market gives that outcome. Trades are settled on the Polygon blockchain.

This dataset holds the trades that Polymarket's order-book exchange contracts have recorded there, from their launch (first trade 2022-11-21 UTC) through 2026-12-23 23:59:59 UTC, linked to the markets: **7.52 billion rows in six tables**, with 2.31 billion on-chain events, 1.44 billion trades and 6.7 million markets. It is made for research on prediction markets, forecasting and trading behavior. Quotes and unfilled orders are not on the chain and are not included.

- **Data**: [SII-WANGZJ/Polymarket_data](https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data) on Hugging Face
- **Code**: this repository, to collect new trades in the same format

## Dataset

Release `2026-12-24` (316 GB of Parquet):

| File | Size | Records | Description |
|------|------|---------|-------------|
| `trades.parquet` | 52.0 GB | 1,444,404,625 | **Recommended.** One row per matched fill, linked to its market |
| `orderfilled.parquet` | 145.4 GB | 2,314,602,891 | Raw `OrderFilled` events from the blockchain logs |
| `markets.parquet` | 0.9 GB | 6,676,020 | Market metadata, one row per market |
| `quant.parquet` | 50.6 GB | 1,444,404,624 | The same trades, with price and side expressed for the first outcome of the market (`token1`, usually YES). One trade whose price rounds to 0 is left out |
| `users.parquet` | 67.1 GB | 2,308,360,718 | Every fill keyed by the trader's wallet address |
| `combos.parquet` | 0.2 GB | 1,316,901 | Every traded Combo (a bet on several markets at once) with its legs, each linked to its market |

The [dataset page](https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data) documents every column, how the tables are derived, the contracts covered, the checks against the chain and the known limitations.

### Download

```bash
pip install -U huggingface_hub

# One table (about 52 GB for trades)
hf download SII-WANGZJ/Polymarket_data --repo-type dataset --include "2026-12-24/trades.parquet" --local-dir polymarket_datasets

# Market metadata (0.9 GB)
hf download SII-WANGZJ/Polymarket_data --repo-type dataset --include "2026-12-24/markets.parquet" --local-dir polymarket_datasets

# Everything (about 316 GB)
hf download SII-WANGZJ/Polymarket_data --repo-type dataset --local-dir polymarket_datasets
```

Files are stored in one folder per release. Each version also has a tag; add `--revision v2026-12-24.1` to get exactly the one described here.

### Query

The trade tables are far larger than typical memory. Query them with an engine that reads Parquet lazily, such as DuckDB (`pip install duckdb`) or Polars:

```python
import duckdb

# Top markets by volume
duckdb.sql("""
    SELECT t.market_id, m.question, SUM(t.usd_amount) AS volume_usd, COUNT(*) AS trades
    FROM read_parquet('polymarket_datasets/2026-12-24/trades.parquet') AS t
    JOIN read_parquet('polymarket_datasets/2026-12-24/markets.parquet') AS m ON t.market_id = m.id
    GROUP BY ALL
    ORDER BY volume_usd DESC
    LIMIT 20
""").show()
```

To look at a few rows without downloading a table (`pip install datasets`):

```python
from datasets import load_dataset

trades = load_dataset("SII-WANGZJ/Polymarket_data", "trades", split="train", streaming=True)
for row in trades.take(3):
    print(row)
```

## Collection Code

A small Python package that collects trades from the chain, for example those after the cutoff of a release. It reads the `OrderFilled` events of all five exchange contracts Polymarket has used (versions V1 to V3) from Polygon nodes, looks up the market of each token, and writes `orderfilled`, `trades`, `quant` and `users` with the columns of the published files. It does not produce `combos`. For past trades, download the dataset: it is far faster than reading the chain again.

### Setup

```bash
git clone https://github.com/SII-WANGZJ/Polymarket_data.git
cd Polymarket_data
pip install .
```

No key is needed: free public Polygon nodes are used by default. They limit the number of requests, so for longer ranges set your own, at least two if possible:

```bash
export POLYGON_RPC_URL="https://your-node,https://another-node"
```

### Collect

```bash
python -m polymarket fetch-onchain --blocks 1000              # the newest 1,000 blocks (about 25 minutes of trading)
python -m polymarket fetch-onchain --range 98900000 98900999  # these blocks
python -m polymarket fetch-onchain --continue --follow        # all blocks missing since the first stored one, then new blocks as they arrive
```

The files go to `data/<table>/<first block>_<last block>.parquet`. Set `POLYMARKET_DATA_DIR` to change the folder. Read a table with `read_parquet('data/trades/*.parquet')`.

Keep `orderfilled/` with the other tables. Its Parquet filenames record completed block ranges. After an interruption, repeat the same `--range` or use `--continue` if at least one range has finished. If you archived the raw files and a request overlaps existing trades, the collector stops before overwriting them. Restore the matching raw files or point `POLYMARKET_DATA_DIR` to a separate location.

To continue release `2026-12-24`, start after its last block, 99576580: `--range 99576581 99577000`, then `--continue --follow`.

A node can leave events out without reporting an error. So every block range is read from two different nodes and the events of both are kept; if only one of them answers, a warning says so. With a single node set, nothing can be cross-checked. If no node answers, the command stops with an error instead of leaving a gap.

### Markets

`fetch-onchain` looks up the markets it meets and keeps them in `data/markets/`. For the full list, start from the published table and add what is new:

```bash
hf download SII-WANGZJ/Polymarket_data 2026-12-24/markets.parquet --repo-type dataset --local-dir data/markets
python -m polymarket fetch-markets                          # adds the markets created since then
python -m polymarket update-markets                         # new status, prices and volume of the markets that were open
```

Every market is kept once, also when it was looked up before the table was added.

Events of tokens that belong to no listed market (mostly Combos) are in `orderfilled` only. `python -m polymarket process` works out the other tables again from the stored events, for example after markets were added.

### In Python

```python
from polymarket import GammaClient, PolygonClient, derive, traded_token

events = PolygonClient().events(98900000, 98900003)
markets = {}
for m in GammaClient().by_token({traded_token(e) for e in events}):
    for side in ("token1", "token2"):
        markets[m[side]] = (m["id"], m["condition_id"], m["event_id"], side)
print(derive(events, markets)["trades"][0])
```

### Tests

```bash
pip install ".[test]" && pytest
```

## Citation

If you use this dataset, please cite it and mention the release (for example `v2026-12-24.1`):

```bibtex
@misc{polymarket_data_2026,
  title={Polymarket Data: Complete Data Infrastructure for Polymarket},
  author={Wang, Zhengjie and Li, Yikang},
  year={2026},
  howpublished={\url{https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data}},
  note={A comprehensive dataset and toolkit for Polymarket prediction markets}
}
```

## Contact

Questions and problems: [GitHub Issues](https://github.com/SII-WANGZJ/Polymarket_data/issues) or [wangzhengjie@sii.edu.cn](mailto:wangzhengjie@sii.edu.cn).

## License

Code and data are released under the MIT License, see [LICENSE](LICENSE). The data is derived from public Polygon blockchain logs and the public Polymarket Gamma API. This project is not affiliated with Polymarket, and nothing here is financial advice.

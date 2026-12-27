<div align="center">

<h1>Polymarket Data</h1>

<h3>On-chain order-book trading history of Polymarket, November 2022 – December 2026</h3>

<p>
<b>Zhengjie Wang</b><sup>1,2</sup>, <b>Yikang Li</b><sup>1</sup>
</p>

<p>
<sup>1</sup>Shanghai Innovation Institute &nbsp;&nbsp; <sup>2</sup>Westlake University
</p>

<p>
Contact: <a href="mailto:wangzhengjie@sii.edu.cn">wangzhengjie@sii.edu.cn</a>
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

7.52 billion on-chain trading records from Polymarket's CLOB exchange contracts on Polygon, from the CLOB launch (first record 2022-11-21 UTC) through 2026-12-23 23:59:59 UTC. The data is on Hugging Face: **[SII-WANGZJ/Polymarket_data](https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data)**. This repository describes it and holds the first version of our collection code.

## Dataset

Release `2026-12-24` (316 GB of Parquet, 6.7 million markets):

| File | Size | Records | Description |
|------|------|---------|-------------|
| `trades.parquet` | 52.0 GB | 1,444,404,625 | **Recommended.** One row per matched fill, linked to its market |
| `orderfilled.parquet` | 145.4 GB | 2,314,602,891 | Raw `OrderFilled` events from the blockchain logs |
| `markets.parquet` | 0.9 GB | 6,676,020 | Market metadata, one row per market |
| `quant.parquet` | 50.6 GB | 1,444,404,624 | Trades converted to the YES price |
| `users.parquet` | 67.1 GB | 2,308,360,718 | Every fill keyed by the trader's wallet address |
| `combos.parquet` | 0.2 GB | 1,316,901 | Every traded Combo (a bet on several markets at once) with its legs, each linked to its market |

The [dataset page](https://huggingface.co/datasets/SII-WANGZJ/Polymarket_data) documents every column, how the tables are derived, the contracts covered, the checks against the chain and the known limitations.

### Download

```bash
pip install -U huggingface_hub

# One table (about 52 GB for trades)
hf download SII-WANGZJ/Polymarket_data --repo-type dataset --include "*/trades.parquet" --local-dir polymarket

# Market metadata (0.9 GB)
hf download SII-WANGZJ/Polymarket_data --repo-type dataset --include "2026-12-24/markets.parquet" --local-dir polymarket

# Everything (about 316 GB)
hf download SII-WANGZJ/Polymarket_data --repo-type dataset --local-dir polymarket
```

Files are stored in one folder per release, so `trades.parquet` is at `2026-12-24/trades.parquet`.

### Query

The trade tables are far larger than typical memory. Query them with an engine that reads Parquet lazily, such as DuckDB or Polars:

```python
import duckdb

# Top markets by volume
duckdb.sql("""
    SELECT t.market_id, m.question, SUM(t.usd_amount) AS volume_usd, COUNT(*) AS trades
    FROM read_parquet('polymarket/*/trades.parquet') AS t
    JOIN read_parquet('polymarket/2026-12-24/markets.parquet') AS m ON t.market_id = m.id
    GROUP BY ALL
    ORDER BY volume_usd DESC
    LIMIT 20
""").show()
```

To look at a few rows without downloading a table:

```python
from datasets import load_dataset

trades = load_dataset("SII-WANGZJ/Polymarket_data", "trades", split="train", streaming=True)
for row in trades.take(3):
    print(row)
```

## Collection Code

This repository holds the **first version** of our collection code. It fetches `OrderFilled` events from a Polygon RPC node and decodes them.

> **Scope:** it covers the two V1 exchange contracts, whose last trade was on **2026-04-28**. It does not decode the V2 and V3 contracts that Polymarket has used since then, and its output predates the current release format. For analysis, use the published dataset.

### Setup

```bash
git clone https://github.com/SII-WANGZJ/Polymarket_data.git
cd Polymarket_data
pip install -r requirements.txt
```

The default RPC endpoint (`https://polygon-rpc.com`) no longer accepts requests without a key. Set `POLYGON_RPC_URL` in `polymarket/config.py` to an endpoint you can use.

### Fetch and decode a block range

```python
from polymarket import LogFetcher, EventDecoder

logs = LogFetcher().fetch_range_in_batches(80000000, 80000003)
decoder = EventDecoder()
events = decoder.format_batch(decoder.decode_batch(logs))
print(len(events), events[0])
```

The same from the command line, with the events saved as Parquet in `polymarket/data/dataset/`:

```bash
python -m polymarket.cli fetch-onchain --range 80000000 80000100
```

The market download (`fetch-markets`) no longer gets past the first 100 markets, because the Gamma API now returns fewer markets per request than the code expects. To link events to markets, use `markets.parquet` from the dataset: `token1` and `token2` are the asset IDs of the two outcomes.

## Citation

If you use this dataset in your research, please cite it and mention the release you used (for example `v2026-12-24`):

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

- **Questions and problems**: [GitHub Issues](https://github.com/SII-WANGZJ/Polymarket_data/issues) or [wangzhengjie@sii.edu.cn](mailto:wangzhengjie@sii.edu.cn)

## License

MIT License, see [LICENSE](LICENSE). The data is derived from public Polygon blockchain logs and the public Polymarket Gamma API. This project is not affiliated with Polymarket, and nothing here is financial advice.

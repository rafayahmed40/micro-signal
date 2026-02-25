# micro-signal

**Real-time microstructure alpha signal generator**

Consumes live Binance order book and trade streams, generates HFT-grade microstructure signals, and emits them with sub-millisecond latency via a Rich live dashboard or CSV output.

---

## What it does

```
Binance WebSocket  ──►  Order Book (L2)  ──►  Signal Pipeline  ──►  Console / CSV
  depth @100ms                                    │
  trade stream                                    ├── Order Book Imbalance (OBI)
                                                  ├── Queue Depletion Rate (QDR)
                                                  ├── Trade Arrival Intensity (TAI)
                                                  ├── Weighted Mid / Micro-Price (WMP)
                                                  ├── Order Flow Imbalance (OFI)
                                                  └── Market Regime (FAST / SLOW)
```

---

## Signals

### Order Book Imbalance (OBI)
```
OBI(n) = (V_bid(n) - V_ask(n)) / (V_bid(n) + V_ask(n))   ∈ [-1, +1]
```
Computed at depths 1, 5, and 10. A positive value signals buy pressure;
negative signals sell pressure. Based on Cont, Kukanov & Stoikov (2014).

### Queue Depletion Rate (QDR)
Tracks how fast the best bid/ask queues are draining over a rolling 500 ms window.
```
QDR_bid = (Q_bid_t0 - Q_bid_now) / Q_bid_t0
net_QDR = QDR_ask - QDR_bid    (positive → ask side under pressure)
```
Flags separately when the depletion is due to a price move vs. execution/cancellation.

### Trade Arrival Intensity (TAI)
Rolling count and volume of buy/sell trades per second over a 1 s window.
Also computes a signed flow imbalance:
```
flow_imb = (buy_vol - sell_vol) / (buy_vol + sell_vol)   ∈ [-1, +1]
```
Corresponds to VPIN / order-flow toxicity literature (Easley et al.).

### Weighted Mid Price (WMP) & Micro-Price
```
WMP  = (P_ask × V_bid + P_bid × V_ask) / (V_bid + V_ask)   — 1-level
```
Multi-level micro-price weights each level's bid/ask by the opposite side's volume,
giving a better fair-value estimate than the simple mid.

### Order Flow Imbalance (OFI)
Tracks the signed net change in best-level order quantities between updates:
```
OFI = ΔV_bid - ΔV_ask
```
Rolling cumulative OFI is normalised and bounded to [-1, +1]. This is the
core signal from Cont & Kukanov (2013), shown to explain ~60-90% of
short-horizon price variance.

### Market Regime (FAST / SLOW)
Classifies the market using a three-indicator majority vote:

| Indicator | FAST | SLOW |
|-----------|------|------|
| Realised volatility (5 s) | > 3 bps / sample | ≤ 3 bps |
| Trade arrival rate | > 5 trades/s | ≤ 5 trades/s |
| Spread vs median | tight | wide |

---

## Architecture

```
src/micro_signal/
├── config.py           # All tunables in one place
├── main.py             # CLI entry point
├── orderbook/
│   ├── book.py         # L2 order book  (SortedDict, O(log n) updates)
│   └── snapshot.py     # Immutable snapshot for signal computation
├── feed/
│   ├── base.py         # Abstract feed interface + TradeEvent
│   └── binance.py      # Binance WebSocket (depth + trade) with sync protocol
├── signals/
│   ├── base.py         # BaseSignal + SignalResult
│   ├── imbalance.py    # OBI
│   ├── queue_depletion.py  # QDR
│   ├── trade_intensity.py  # TAI
│   ├── weighted_mid.py     # WMP + micro-price
│   ├── flow_imbalance.py   # OFI
│   └── regime.py           # Regime classifier
├── engine/
│   ├── rolling.py      # RollingWindow, RollingStats, EWM
│   └── pipeline.py     # Async signal pipeline + latency tracker
└── output/
    ├── console.py      # Rich live dashboard
    └── writer.py       # CSV writer
```

### Key design decisions

**No lookahead bias** — every signal only reads data timestamped ≤ current time.
The feed layer buffers and replays updates strictly in order.

**O(log n) order book** — `SortedDict` from `sortedcontainers` keeps best-bid/ask
lookups fast without a full sort on every update.

**Strict synchronisation** — follows the [Binance documented protocol](https://binance-docs.github.io/apidocs/spot/en/#how-to-manage-a-local-order-book-correctly)
for initialising the local book from a REST snapshot before applying stream updates.

**Latency tracking** — the pipeline measures p50/p99 compute latency across all
signal generators and logs it every 5 seconds.

---

## Quick start

```bash
# 1. Install
python3 -m pip install -e ".[dev]"

# 2. Run (live dashboard, BTCUSDT)
python3 -m micro_signal

# 3. Different symbol, also write to CSV
python3 -m micro_signal --symbol ethusdt --csv

# 4. Headless CSV only
python3 -m micro_signal --csv --no-console --csv-path my_signals.csv

# 5. Debug mode (verbose WebSocket logs)
python3 -m micro_signal --verbose
```

### Environment variables

```bash
SIGNAL_CSV_PATH=signals.csv   # default CSV path
```

---

## Running tests

```bash
python3 -m pytest tests/ -v
# 55 tests, 0 failures
```

Test coverage:

| Module | Tests |
|--------|-------|
| `orderbook/book.py` | HalfBook ordering, update, remove; crossed book detection |
| `engine/rolling.py` | Window pruning, rate, Welford stats, EWM convergence |
| `signals/imbalance.py` | Balanced/bid-heavy/ask-heavy; bounds; empty book |
| `signals/queue_depletion.py` | Two-snapshot requirement; shrink directions; price-move flag |
| `signals/trade_intensity.py` | Buy/sell flow; meta fields |
| `signals/weighted_mid.py` | WMP formula; micro-price; thick bid/ask pulls |
| `signals/flow_imbalance.py` | Growing bid delta; price-jump delta; normalisation bounds |
| `signals/regime.py` | Unknown on empty; high-rate → FAST; value encoding |

---

## Configuration

All parameters live in `src/micro_signal/config.py` as dataclasses.
Override via subclassing or by editing directly — no magic config files.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `feed.symbol` | `btcusdt` | Trading pair |
| `feed.depth_levels` | 20 | Levels to maintain per side |
| `feed.depth_update_speed_ms` | 100 | Binance stream cadence |
| `signals.obi_levels` | [1, 5, 10] | Depths for OBI |
| `signals.qdr_window_ms` | 500 | Queue depletion look-back |
| `signals.tai_window_ms` | 1000 | Trade intensity window |
| `signals.flow_window_ms` | 2000 | OFI rolling window |
| `signals.regime_fast_vol_threshold` | 0.0003 | Realised vol → FAST threshold |
| `signals.regime_trade_hz_threshold` | 5.0 | Trades/s → FAST threshold |
| `output.console_refresh_hz` | 5.0 | Dashboard refresh rate |
| `output.csv_flush_every` | 100 | CSV rows between disk flushes |

---

## Stretch ideas

- **Multi-venue comparison** — add a Coinbase feed (same `BaseFeed` interface),
  run both in parallel, compute per-venue OBI and compare predictive power.
- **Hawkes process fitting** — use `tick` or `hawkeslib` to fit a Hawkes
  intensity model to the trade arrival stream and compare with rolling TAI.
- **Signal combination** — train a linear model on OBI/OFI/TAI to predict
  next-mid-return; compare coefficients across FAST vs SLOW regimes.
- **VPIN** — accumulate signed volume in equal-volume buckets and compute
  the rolling VPIN toxicity measure.

---

## References

- Cont, Kukanov, Stoikov (2014). *The Price Impact of Order Book Events.*
- Easley, López de Prado, O'Hara (2012). *Flow Toxicity and Liquidity in a High-Frequency World (VPIN).*
- Stoikov (2018). *The Micro-Price: A High-Frequency Estimator of Future Prices.*
- Bacry, Mastromatteo, Muzy (2015). *Hawkes Processes in Finance.*

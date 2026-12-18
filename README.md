# 24/7 Crypto Live Quant Terminal (Binance WS + Deribit GEX + 4 Vol Labs + FinBERT)

Real-time 24/7 institutional-grade crypto quantitative terminal built for Google Colab and standalone Python.

## Highlights
- **24/7 Binance Vision + Global WebSockets:** Auto-routes through `data-api.binance.vision` & `wss://data-stream.binance.vision/stream` (zero HTTP 451 US-IP geo-blocks) for live `@aggTrade` whale prints and `@depth5@100ms` L5 orderbook depth.
- **8 Event-Clock Timeframes (`30S-EQ` → `1D-EQ 1440m`):** Volume-clock bars scored by 4 orthogonal causal alphas (OFI/CVD Divergence, EVWAP8 Momentum, Weighted Permutation Entropy `WPE`, and 34-Bucket VBP Institutional DOM + L5 Orderbook Push) with Chandelier ATR causal backtesting.
- **4 Quantitative Volatility Engines (Live Deribit BTC/ETH Options):**
  1. Arbitrage-free SVI Surface + Variance Swap + Breeden-Litzenberger Risk-Neutral Density
  2. Rough Volatility Hurst `H` + Bipower Variation Jump Share + Causal HAR-RV-CJ
  3. Heston Stochastic Volatility (512-point midpoint Lewis Fourier quadrature)
  4. Dealer GEX / Vanna / Charm Exposure Profile
- **7-Layer Zero-Leakage Audits:** Hygiene, Causal Clock, Truncated-Prefix Replay (`0.0` diff), 3.5× Future-Corruption Proof (`0.0` diff), and Strict `t+1` Open Execution Lag.
- **Sentiment Wire:** CryptoPanic / CoinDesk / Google News RSS scored by `ProsusAI/finbert`.

## Files
- `Crypto live terminal.ipynb` — 2-cell Google Colab notebook (Cell 1: installs, Cell 2: complete 24/7 terminal).
- `crypto_live_terminal.py` — Standalone full Python source.

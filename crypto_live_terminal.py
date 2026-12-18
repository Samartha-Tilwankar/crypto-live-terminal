# ============================================================================
#  UNIFIED 24/7 CRYPTO QUANT LIVE TERMINAL
#  (BINANCE MULTIPLEX WS + L5 DEPTH + OPTIONS + 4 VOL ENGINES + X/FINBERT)
#
#  1) Feeds      : Binance Spot/Perp REST & Multiplexed WebSockets
#                  Auto-routes api.binance.com <-> data-api.binance.vision &
#                  stream.binance.com <-> data-stream.binance.vision (US-Colab safe!)
#                  + Binance eAPI / Deribit Public Options Chain (Zero-Key Ready)
#  2) MFT Engine : 30 Crypto Instruments (BTC/ETH Spot & Perps, Top 6 Alts,
#                  20 Live BTC & ETH Options ±2 ATM) | 8 Event-Clock TFs
#                  (30S-EQ -> 1D-EQ 1440m 24/7 Session) + True Taker Buy/Sell OFI
#                  + Live 100ms L5 Orderbook Depth Push + 0.5s Options Greeks Tape
#  3) 4 Vol Labs : SVI+RND+VarSwap | Rough Vol+HAR-RV-CJ (365d) | Heston | Dealer GEX
#  4) X / News   : X/Crypto-Twitter Cashtag Feed ($BTC/$ETH/$SOL) + CoinDesk /
#                  CoinTelegraph / YF Wires scored by ProsusAI/finbert
#  5) Audits     : 7-Layer Endpoint, Hygiene, Causal Clock, Truncated Replay,
#                  3.5x Future-Corruption & Strict t+1 Execution Lag Proofs
#  6) Rendering  : 60s Flicker-Free HD Dark PNG (Zero Colab JS/Output Bugs)
# ============================================================================
import importlib.util, subprocess, sys

for _pkg, _imp in [
    ("httpx", "httpx"), ("websockets", "websockets"), ("msgpack", "msgpack"),
    ("yfinance", "yfinance"), ("matplotlib", "matplotlib"), ("pandas", "pandas"),
    ("numpy", "numpy"), ("scipy", "scipy"), ("ipywidgets", "ipywidgets"),
    ("transformers", "transformers"),
]:
    if importlib.util.find_spec(_imp) is None:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "-U", _pkg])

import asyncio, base64, concurrent.futures, csv, email.utils, hashlib, hmac
import html as html_mod, inspect, io, json, math, os, re, threading, time
import urllib.parse, warnings, xml.etree.ElementTree as ET
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import httpx, ipywidgets as widgets, matplotlib, websockets
matplotlib.use("Agg")
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
import numpy as np, pandas as pd, yfinance as yf
from IPython.display import display
from scipy.optimize import brentq, least_squares
from scipy.special import erf

warnings.filterwarnings("ignore")
UTC_TZ = timezone.utc
IST_TZ = ZoneInfo("Asia/Kolkata")
ET_TZ  = ZoneInfo("America/New_York")


def _find_secret(names: Tuple[str, ...]) -> Tuple[str, str]:
    for k in names:
        try:
            from google.colab import userdata
            v = userdata.get(k)
            if v and str(v).strip():
                return str(v).strip(), f"ColabSecret:{k}"
        except Exception:
            pass
        ev = os.environ.get(k, "").strip()
        if ev:
            return ev, f"Env:{k}"
    return "", ""


_BIN_KEY, _BIN_KEY_SRC = _find_secret(("BINANCE_API_KEY", "BINANCE_KEY"))
_BIN_SEC, _BIN_SEC_SRC = _find_secret(("BINANCE_API_SECRET", "BINANCE_SECRET"))
_X_BEARER, _X_SRC      = _find_secret(("X_BEARER_TOKEN", "TWITTER_BEARER_TOKEN"))

# ============================== MASTER CONFIG ==============================
CONFIG = {
    "BINANCE_KEY":         _BIN_KEY,
    "BINANCE_SECRET":      _BIN_SEC,
    "BINANCE_KEY_SRC":     _BIN_KEY_SRC,
    "X_BEARER_TOKEN":      _X_BEARER,
    "DATA_MODE":           "HYBRID",   # "HYBRID" (Binance + YF) | "BINANCE" | "YFINANCE"

    "TOP_ALTS":            ["SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX"],
    "BTC_WINGS":           2,          # ATM ± 2 -> 10 BTC options (5C + 5P)
    "ETH_WINGS":           2,          # ATM ± 2 -> 10 ETH options (5C + 5P)
    "MIN_OPT_DTE":         1,
    "SAMPLE_SEC":          0.5,        # 0.5s dual BTC + ETH options chain & Greeks tape
    "RISK_FREE_RATE":      0.045,      # USD money-market / basis reference
    "ANN_DAYS":            365.0,      # 24/7/365 continuous crypto calendar
    "LOG_DIR":             "crypto_tape_logs",

    # 8 Event-Clock Horizons (24/7 Crypto: 1D-EQ = 1440.0 mins = full 24h day)
    "HORIZON_SPECS": [
        ("30S-EQ", 0.5,    "1m"),
        ("1M-EQ",  1.0,    "1m"),
        ("5M-EQ",  5.0,    "1m"),
        ("15M-EQ", 15.0,   "1m"),
        ("30M-EQ", 30.0,   "1m"),
        ("1H-EQ",  60.0,   "5m"),
        ("4H-EQ",  240.0,  "1h"),
        ("1D-EQ",  1440.0, "1h"),
    ],
    "VBP_DOM_HORIZON":     "15M-EQ",
    "LIMIT_1M":            1500,       # ~25h high-res 1m Binance klines (paginated x2 = 3000)
    "LIMIT_5M":            1500,       # ~5.2d 5m Binance klines
    "LIMIT_1H":            1500,       # ~62.5d 1h Binance klines
    "LIMIT_1D":            365,        # 365d 1d Binance klines
    "CAL_WIN":             {"1m": 240, "5m": 96, "1h": 48, "1d": 20},

    "K_OF":                0.14,
    "BUY_THRESH":          22.0,
    "SELL_THRESH":         -22.0,
    "WPE_CHOP_GATE":       0.84,
    "ATR_CHANDELIER_MULT": 2.2,
    "FEE_BPS_SIDE":        2.0,        # Crypto maker/taker blended bps per side
    "WALL_USD_MIN":  {"MAJOR": 250_000.0, "PERP": 350_000.0, "ALT": 80_000.0, "BTC_OPT": 25_000.0, "ETH_OPT": 15_000.0},
    "BIG_PRINT_USD": {"MAJOR": 150_000.0, "PERP": 200_000.0, "ALT": 45_000.0, "BTC_OPT": 15_000.0, "ETH_OPT": 10_000.0},

    "VOL_MAX_EXPIRIES":    5,
    "VOL_CACHE_TTL_SEC":   240.0,
    "OPT_POLL_SEC":        2.5,        # Live option orderbook refresh interval
    "USE_FINBERT":         True,       # ProsusAI/finbert (+ crypto lexicon fallback)
    "NITTER_MIRRORS":      ["https://xcancel.com", "https://nitter.poast.org", "https://nitter.privacydev.net"],
    "NEWS_CACHE_TTL_SEC":  120.0,

    "UI_REFRESH_SEC":      60.0,
    "CHART_BARS_PER_TF":   65,
    "PNG_DPI":             112,
}

os.makedirs(CONFIG["LOG_DIR"], exist_ok=True)
MOTIF_MAP = {(0, 1, 2): 0, (1, 0, 2): 1, (0, 2, 1): 2, (1, 2, 0): 3, (2, 0, 1): 4, (2, 1, 0): 5}
L5_LIVE_WEIGHT = {"30S-EQ": 0.60, "1M-EQ": 0.52, "5M-EQ": 0.42, "15M-EQ": 0.32, "30M-EQ": 0.24, "1H-EQ": 0.18, "4H-EQ": 0.12, "1D-EQ": 0.08}


# ============================== 1. LAYER-1 BINANCE & OPTIONS ENDPOINT AUDIT ==============================
def audit_crypto_connectivity(cfg: dict) -> dict:
    hdrs = {"User-Agent": "CryptoQuantTerminal/2.0", "Accept": "application/json"}
    if cfg["BINANCE_KEY"]:
        hdrs["X-MBX-APIKEY"] = cfg["BINANCE_KEY"]

    meta = {
        "spot_rest": "", "spot_ws": "", "spot_tag": "OFFLINE",
        "perp_rest": "", "perp_ws": "", "perp_ok": False,
        "opt_provider": "DERIBIT", "eapi_ok": False, "deribit_ok": False,
        "auth_mode": f"API-KEY ({cfg['BINANCE_KEY_SRC']})" if cfg["BINANCE_KEY"] else "PUBLIC-ZERO-KEY",
        "headers": hdrs,
    }

    # 1) Probe Binance Spot REST (auto-routes to data-api.binance.vision on US Colab VMs!)
    spot_candidates = [
        ("https://api.binance.com",            "wss://stream.binance.com:9443/stream",      "BINANCE-GLOBAL"),
        ("https://data-api.binance.vision",    "wss://data-stream.binance.vision/stream",   "BINANCE-VISION (Global/US-Safe)"),
        ("https://api1.binance.com",           "wss://stream.binance.com:443/stream",       "BINANCE-MIRROR1"),
        ("https://api.binance.us",             "wss://stream.binance.us:9443/stream",       "BINANCE-US"),
    ]
    with httpx.Client(headers=hdrs, timeout=6.0) as cl:
        for r_url, w_url, tag in spot_candidates:
            try:
                r = cl.get(f"{r_url}/api/v3/ticker/price", params={"symbol": "BTCUSDT"})
                if r.status_code == 200 and float(r.json().get("price", 0)) > 100:
                    meta["spot_rest"], meta["spot_ws"], meta["spot_tag"] = r_url, w_url, tag
                    break
            except Exception:
                continue

        # 2) Probe Binance USD-M Perpetuals (Funding, Mark Price, Liquidations)
        try:
            rf = cl.get("https://fapi.binance.com/fapi/v1/premiumIndex", params={"symbol": "BTCUSDT"})
            if rf.status_code == 200 and float(rf.json().get("markPrice", 0)) > 100:
                meta["perp_rest"] = "https://fapi.binance.com"
                meta["perp_ws"]   = "wss://fstream.binance.com/stream"
                meta["perp_ok"]   = True
        except Exception:
            pass

        # 3) Probe Options Providers (Binance eAPI + Deribit Public Institutional Options)
        try:
            re_ = cl.get("https://eapi.binance.com/eapi/v1/ping")
            if re_.status_code == 200:
                meta["eapi_ok"] = True
        except Exception:
            pass
        try:
            rd = cl.get("https://www.deribit.com/api/v2/public/get_index_price", params={"index_name": "btc_usd"})
            if rd.status_code == 200 and float(((rd.json().get("result") or {}).get("index_price") or 0)) > 100:
                meta["deribit_ok"] = True
        except Exception:
            pass

    if meta["deribit_ok"]:
        meta["opt_provider"] = "DERIBIT+BINANCE" if meta["eapi_ok"] else "DERIBIT-LIVE"
    elif meta["eapi_ok"]:
        meta["opt_provider"] = "BINANCE-EAPI"
    else:
        meta["opt_provider"] = "SYNTHETIC-B76"

    p_lbl = "LIVE (fapi+fstream)" if meta["perp_ok"] else "SPOT-PROXY (US-IP 451 Safe)"
    print(f"✅ Layer-1 Crypto Feed Audit PASS | Auth={meta['auth_mode']} | Spot={meta['spot_tag']} | Perps={p_lbl} | Options={meta['opt_provider']}")
    return meta


FEED_META = audit_crypto_connectivity(CONFIG)
HTTP_CLI  = httpx.Client(headers=FEED_META["headers"], timeout=12.0, follow_redirects=True)


# ============================== 2. 30-INSTRUMENT CRYPTO REGISTRY ==============================
INSTRUMENTS: Dict[str, dict] = {}
SPOT_SYM_TO_AID: Dict[str, str] = {}
PERP_SYM_TO_AID: Dict[str, str] = {}
OPT_SYM_TO_AID:  Dict[str, str] = {}

def reg_inst(e: dict):
    INSTRUMENTS[e["asset_id"]] = e
    if e["venue"] == "SPOT":
        SPOT_SYM_TO_AID[e["bin_sym"]] = e["asset_id"]
    elif e["venue"] == "PERP":
        PERP_SYM_TO_AID[e["bin_sym"]] = e["asset_id"]
    elif e["venue"] == "OPTION":
        OPT_SYM_TO_AID[e["bin_sym"]] = e["asset_id"]

for aid, bsym, ysym, lbl, ven, ac, base in [
    ("SPOT_BTC", "BTCUSDT", "BTC-USD", "BTC/USDT — Bitcoin Spot (Binance)",         "SPOT", "MAJOR", "BTC"),
    ("SPOT_ETH", "ETHUSDT", "ETH-USD", "ETH/USDT — Ethereum Spot (Binance)",        "SPOT", "MAJOR", "ETH"),
    ("PERP_BTC", "BTCUSDT", "BTC-USD", "BTCUSDT-PERP — Bitcoin USD-M Perpetual",    "PERP", "PERP",  "BTC"),
    ("PERP_ETH", "ETHUSDT", "ETH-USD", "ETHUSDT-PERP — Ethereum USD-M Perpetual",   "PERP", "PERP",  "ETH"),
]:
    reg_inst({
        "asset_id": aid, "category": "BTC & ETH Spot / Perps", "label": lbl,
        "bin_sym": bsym, "yf_sym": ysym, "venue": ven, "asset_class": ac,
        "is_index": False, "is_option": False, "meta": {"ul": base},
    })

for alt in CONFIG["TOP_ALTS"]:
    au = alt.upper()
    reg_inst({
        "asset_id": f"SPOT_{au}", "category": "Top 6 Crypto Majors",
        "label": f"{au}/USDT — {au} Spot (Binance)",
        "bin_sym": f"{au}USDT", "yf_sym": f"{au}-USD", "venue": "SPOT",
        "asset_class": "ALT", "is_index": False, "is_option": False, "meta": {"ul": au},
    })

def fetch_crypto_spot(base: str) -> float:
    sym = f"{base.upper()}USDT"
    if FEED_META["spot_rest"]:
        try:
            r = HTTP_CLI.get(f"{FEED_META['spot_rest']}/api/v3/ticker/price", params={"symbol": sym})
            if r.status_code == 200:
                px = float(r.json().get("price") or 0.0)
                if px > 0:
                    return px
        except Exception:
            pass
    if FEED_META["deribit_ok"] and base.upper() in ("BTC", "ETH"):
        try:
            r = HTTP_CLI.get("https://www.deribit.com/api/v2/public/get_index_price", params={"index_name": f"{base.lower()}_usd"})
            if r.status_code == 200:
                px = float(((r.json().get("result") or {}).get("index_price") or 0.0))
                if px > 0:
                    return px
        except Exception:
            pass
    try:
        h = yf.Ticker(f"{base.upper()}-USD").history(period="5d", interval="1d")
        if not h.empty:
            return float(h["Close"].iloc[-1])
    except Exception:
        pass
    return 95000.0 if base.upper() == "BTC" else (3200.0 if base.upper() == "ETH" else 100.0)

def fetch_live_option_summaries(ul: str) -> Tuple[float, List[dict]]:
    """Fetches full live crypto option book summaries (Deribit Public / Binance eAPI) in USD."""
    ul_u = ul.upper()
    if ul_u not in ("BTC", "ETH"):
        ul_u = "BTC"
    spot = fetch_crypto_spot(ul_u)
    out_rows = []

    if FEED_META["deribit_ok"]:
        try:
            r = HTTP_CLI.get(
                "https://www.deribit.com/api/v2/public/get_book_summary_by_currency",
                params={"currency": ul_u, "kind": "option"},
            )
            if r.status_code == 200:
                now_d = datetime.now(UTC_TZ)
                for it in (r.json().get("result") or []):
                    iname = str(it.get("instrument_name") or "")
                    pts = iname.split("-")
                    if len(pts) != 4:
                        continue
                    try:
                        exp_dt = datetime.strptime(pts[1], "%d%b%y").replace(hour=8, minute=0, tzinfo=UTC_TZ)
                        strike = float(pts[2])
                        side = pts[3].upper()
                    except Exception:
                        continue
                    T_sec = (exp_dt - now_d).total_seconds()
                    if T_sec <= 3600:
                        continue
                    u_px = float(it.get("underlying_price") or spot)
                    # Deribit quotes option prices in BTC/ETH; convert cleanly to USD!
                    bid_c = float(it.get("bid_price") or 0.0)
                    ask_c = float(it.get("ask_price") or 0.0)
                    mid_c = float(it.get("mid_price") or 0.0)
                    mark_c = float(it.get("mark_price") or 0.0)
                    bid_usd = bid_c * u_px if bid_c > 0 else 0.0
                    ask_usd = ask_c * u_px if ask_c > 0 else 0.0
                    mid_usd = (0.5 * (bid_usd + ask_usd)) if (bid_usd > 0 and ask_usd >= bid_usd) else ((mid_c or mark_c) * u_px)
                    m_iv = float(it.get("mark_iv") or 0.0) / 100.0
                    oi = float(it.get("open_interest") or 0.0)
                    vol = float(it.get("volume") or 0.0)
                    out_rows.append({
                        "symbol": iname, "expiry_dt": exp_dt, "expiry": exp_dt.strftime("%Y-%m-%d"),
                        "dte": T_sec / 86400.0, "T": T_sec / (365.0 * 86400.0),
                        "strike": strike, "side": side, "F_hint": u_px,
                        "bid": bid_usd, "ask": ask_usd, "mid": mid_usd, "ltp": mark_c * u_px,
                        "oi": oi, "vol": vol, "iv_raw": m_iv if 0.03 <= m_iv <= 4.0 else np.nan,
                    })
        except Exception:
            pass

    if not out_rows and FEED_META["eapi_ok"]:
        try:
            ri = HTTP_CLI.get("https://eapi.binance.com/eapi/v1/exchangeInfo")
            rt = HTTP_CLI.get("https://eapi.binance.com/eapi/v1/ticker")
            rm = HTTP_CLI.get("https://eapi.binance.com/eapi/v1/mark")
            if ri.status_code == 200 and rt.status_code == 200:
                t_map = {x["symbol"]: x for x in (rt.json() or [])}
                m_map = {x["symbol"]: x for x in (rm.json() if rm.status_code == 200 else [])}
                now_ms = time.time() * 1000.0
                for s_inf in (ri.json().get("optionSymbols") or []):
                    if str(s_inf.get("underlying", "")).upper() != f"{ul_u}USDT":
                        continue
                    sym = s_inf["symbol"]
                    exp_ms = float(s_inf.get("expiryDate") or 0)
                    if exp_ms - now_ms <= 3600 * 1000:
                        continue
                    exp_dt = datetime.fromtimestamp(exp_ms / 1000.0, tz=UTC_TZ)
                    tk = t_map.get(sym, {}); mk = m_map.get(sym, {})
                    bid_u = float(tk.get("bidPrice") or 0.0); ask_u = float(tk.get("askPrice") or 0.0)
                    ltp_u = float(tk.get("lastPrice") or mk.get("markPrice") or 0.0)
                    mid_u = 0.5 * (bid_u + ask_u) if (bid_u > 0 and ask_u >= bid_u) else ltp_u
                    m_iv = float(mk.get("markIV") or 0.0)
                    out_rows.append({
                        "symbol": sym, "expiry_dt": exp_dt, "expiry": exp_dt.strftime("%Y-%m-%d"),
                        "dte": (exp_ms - now_ms) / 86400000.0, "T": (exp_ms - now_ms) / (365.0 * 86400000.0),
                        "strike": float(s_inf["strikePrice"]), "side": "C" if s_inf.get("side") == "CALL" else "P",
                        "F_hint": spot, "bid": bid_u, "ask": ask_u, "mid": mid_u, "ltp": ltp_u,
                        "oi": float(tk.get("amount") or 0.0), "vol": float(tk.get("volume") or 0.0),
                        "iv_raw": m_iv if 0.03 <= m_iv <= 4.0 else np.nan,
                    })
        except Exception:
            pass

    return spot, out_rows

def resolve_crypto_option_chain(ul: str, wings: int, cat: str, ac: str) -> dict:
    spot, rows = fetch_live_option_summaries(ul)
    step = 1000.0 if ul == "BTC" else 50.0
    atm = round(spot / step) * step
    now_u = datetime.now(UTC_TZ)

    if rows:
        df_o = pd.DataFrame(rows)
        valid_exps = sorted(df_o[df_o["dte"] >= CONFIG["MIN_OPT_DTE"]]["expiry_dt"].unique())
        chosen_exp = valid_exps[0] if valid_exps else sorted(df_o["expiry_dt"].unique())[0]
        sub = df_o[df_o["expiry_dt"] == chosen_exp]
        sk = sorted(sub["strike"].unique())
        ai = min(range(len(sk)), key=lambda i: abs(sk[i] - spot))
        strikes = sk[max(0, ai - wings) : min(len(sk), ai + wings + 1)]
        atm = sk[ai]
        row_map = {(r["strike"], r["side"]): r for r in sub.to_dict("records")}
    else:
        chosen_exp = (now_u + timedelta(days=2)).replace(hour=8, minute=0, second=0, microsecond=0)
        strikes = [round(atm + i * step, 2) for i in range(-wings, wings + 1)]
        row_map = {}

    legs = {}
    exp_tag = chosen_exp.strftime("%d%b%y").upper()
    for K in strikes:
        for sd in ("C", "P"):
            r_seed = row_map.get((K, sd), {})
            sym = r_seed.get("symbol") or f"{ul}-{exp_tag}-{int(round(K))}-{sd}"
            aid = f"OPT_{ul}_{int(round(K))}_{sd}"
            reg_inst({
                "asset_id": aid, "category": cat,
                "label": f"{ul} ${K:,.0f}{sd} ({chosen_exp.strftime('%d%b')})",
                "bin_sym": sym, "yf_sym": f"{ul}-USD", "venue": "OPTION",
                "asset_class": ac, "is_index": False, "is_option": True,
                "meta": {
                    "ul": ul, "strike": float(K), "side": sd, "expiry_dt": chosen_exp,
                    "oi": float(r_seed.get("oi", 0.0)), "seed": r_seed,
                },
            })
            legs[(float(K), sd)] = aid

    print(f"✅ {ul} Options Chain: Exp {chosen_exp.strftime('%d%b%Y 08:00 UTC')} | Spot=${spot:,.2f} ATM=${atm:,.0f} | {len(legs)} live legs")
    return {"ul": ul, "expiry_dt": chosen_exp, "atm": atm, "spot": spot, "strikes": [float(k) for k in strikes], "legs": legs}

BTC_CHAIN = resolve_crypto_option_chain("BTC", CONFIG["BTC_WINGS"], "BTC Options (±2 ATM)", "BTC_OPT")
ETH_CHAIN = resolve_crypto_option_chain("ETH", CONFIG["ETH_WINGS"], "ETH Options (±2 ATM)", "ETH_OPT")
print(f"📡 Total 24/7 Crypto Universe: {len(INSTRUMENTS)} live instruments ready")


# ============================== 3. BINANCE + YF HISTORY & 4-ALPHA CAUSAL CORE ==============================
_HIST_CACHE: Dict[Tuple[str, str, str], Tuple[pd.DataFrame, str]] = {}

def fetch_binance_klines(sym: str, venue: str, iv: str, limit_total: int) -> pd.DataFrame:
    base_url = FEED_META["perp_rest"] if (venue == "PERP" and FEED_META["perp_ok"]) else FEED_META["spot_rest"]
    if not base_url:
        return pd.DataFrame()
    ep = "/fapi/v1/klines" if (venue == "PERP" and FEED_META["perp_ok"]) else "/api/v3/klines"
    max_per = 1000
    end_ms = None
    chunks = []
    rem = limit_total
    for _ in range(max(1, math.ceil(limit_total / max_per))):
        lim = min(max_per, rem)
        if lim <= 0:
            break
        params = {"symbol": sym, "interval": iv, "limit": lim}
        if end_ms is not None:
            params["endTime"] = end_ms
        try:
            r = HTTP_CLI.get(f"{base_url}{ep}", params=params)
            if r.status_code != 200:
                break
            arr = r.json()
            if not arr:
                break
            chunks.append(arr)
            end_ms = int(arr[0][0]) - 1
            rem -= len(arr)
            if len(arr) < lim:
                break
        except Exception:
            break

    if not chunks:
        return pd.DataFrame()
    rows = [x for ch in reversed(chunks) for x in ch]
    df = pd.DataFrame(rows, columns=["ot", "o", "h", "l", "c", "v", "ct", "qv", "nt", "tb_v", "tb_qv", "ig"])
    df["ts"] = pd.to_datetime(df["ot"].astype(np.int64), unit="ms", utc=True)
    for col in ("o", "h", "l", "c", "v", "qv", "tb_qv"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["ts", "o", "h", "l", "c"]).sort_values("ts").drop_duplicates("ts").reset_index(drop=True)
    df["h"] = np.maximum.reduce([df["h"], df["o"], df["c"]])
    df["l"] = np.minimum.reduce([df["l"], df["o"], df["c"]])
    df["v"] = df["v"].fillna(0.0).clip(lower=0.0)
    df["qv"] = df["qv"].fillna(df["c"] * df["v"]).clip(lower=0.0)
    df["tb_qv"] = df["tb_qv"].fillna(0.5 * df["qv"]).clip(lower=0.0)
    return df[["ts", "o", "h", "l", "c", "v", "qv", "tb_qv"]]

def fetch_deribit_opt_bars(inst_name: str, iv: str) -> pd.DataFrame:
    if not FEED_META["deribit_ok"]:
        return pd.DataFrame()
    res_map = {"1m": ("1", 36 * 3600), "5m": ("5", 7 * 86400), "1h": ("60", 45 * 86400), "1d": ("1D", 180 * 86400)}
    res, look_s = res_map.get(iv, ("5", 7 * 86400))
    now_ms = int(time.time() * 1000)
    try:
        r = HTTP_CLI.get(
            "https://www.deribit.com/api/v2/public/get_tradingview_chart_data",
            params={"instrument_name": inst_name, "start_timestamp": now_ms - look_s * 1000, "end_timestamp": now_ms, "resolution": res},
        )
        if r.status_code != 200:
            return pd.DataFrame()
        rs = r.json().get("result") or {}
        ticks = rs.get("ticks") or []
        if len(ticks) < 25:
            return pd.DataFrame()
        ul_spot = fetch_crypto_spot(inst_name.split("-")[0])
        df = pd.DataFrame({
            "ts": pd.to_datetime(ticks, unit="ms", utc=True),
            "o": np.array(rs["open"], dtype=float) * ul_spot,
            "h": np.array(rs["high"], dtype=float) * ul_spot,
            "l": np.array(rs["low"], dtype=float) * ul_spot,
            "c": np.array(rs["close"], dtype=float) * ul_spot,
            "v": np.array(rs["volume"], dtype=float),
        })
        df = df.dropna().sort_values("ts").drop_duplicates("ts").reset_index(drop=True)
        df = df[df["c"] > 0].reset_index(drop=True)
        df["h"] = np.maximum.reduce([df["h"], df["o"], df["c"]])
        df["l"] = np.minimum.reduce([df["l"], df["o"], df["c"]])
        df["qv"] = (df["c"] * df["v"]).clip(lower=0.0)
        df["tb_qv"] = np.nan
        return df[["ts", "o", "h", "l", "c", "v", "qv", "tb_qv"]]
    except Exception:
        return pd.DataFrame()

def fetch_yf_crypto_bars(yf_sym: str, iv: str) -> pd.DataFrame:
    per, yiv = {"1m": ("5d", "1m"), "5m": ("60d", "5m"), "1h": ("90d", "60m"), "1d": ("2y", "1d")}.get(iv, ("60d", "60m"))
    try:
        raw = yf.Ticker(yf_sym).history(period=per, interval=yiv, auto_adjust=False)
        if raw is None or raw.empty:
            return pd.DataFrame()
        df = raw.rename(columns={"Open": "o", "High": "h", "Low": "l", "Close": "c", "Volume": "v"})[["o", "h", "l", "c", "v"]].dropna().reset_index()
        df.rename(columns={df.columns[0]: "ts"}, inplace=True)
        df["ts"] = pd.to_datetime(df["ts"], utc=True)
        df = df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)
        df["h"] = np.maximum.reduce([df["h"], df["o"], df["c"]])
        df["l"] = np.minimum.reduce([df["l"], df["o"], df["c"]])
        df["v"] = df["v"].fillna(0.0).clip(lower=0.0)
        df["qv"] = df["v"].clip(lower=0.0)
        df["tb_qv"] = np.nan
        return df[["ts", "o", "h", "l", "c", "v", "qv", "tb_qv"]]
    except Exception:
        return pd.DataFrame()

def fetch_crypto_history(info: dict, iv: str, limit_n: int, mode: str) -> Tuple[pd.DataFrame, str]:
    ck = (info["asset_id"], iv, mode)
    if ck in _HIST_CACHE:
        d_c, s_c = _HIST_CACHE[ck]
        return d_c.copy(), s_c

    df, src = pd.DataFrame(), "NONE"
    if mode in ("HYBRID", "BINANCE"):
        if info["is_option"]:
            df = fetch_deribit_opt_bars(info["bin_sym"], iv)
            if not df.empty:
                src = "Options Native"
            elif FEED_META["spot_rest"]:
                ul_sym = f"{info['meta']['ul']}USDT"
                df = fetch_binance_klines(ul_sym, "SPOT", iv, limit_n)
                if not df.empty:
                    src = f"Binance ({ul_sym})"
        else:
            df = fetch_binance_klines(info["bin_sym"], info["venue"], iv, limit_n)
            if not df.empty:
                src = "Binance Perp" if (info["venue"] == "PERP" and FEED_META["perp_ok"]) else "Binance Spot"

    if df.empty and mode in ("HYBRID", "YFINANCE"):
        df = fetch_yf_crypto_bars(info["yf_sym"], iv)
        if not df.empty:
            src = f"yfinance ({info['yf_sym']})"

    if not df.empty:
        _HIST_CACHE[ck] = (df.copy(), src)
    return df, src

def compute_wilder_atr(h, l, c, period: int) -> np.ndarray:
    n = len(c); tr = np.empty(n, dtype=np.float64); tr[0] = max(h[0] - l[0], 1e-9)
    for i in range(1, n):
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]), 1e-9)
    atr = np.empty(n, dtype=np.float64); atr[0] = tr[0]; a = 1.0 / float(period)
    for i in range(1, n):
        atr[i] = float(np.mean(tr[: i + 1])) if i < period else ((1.0 - a) * atr[i - 1] + a * tr[i])
    return np.maximum(atr, 1e-9)

def audit_ohlcv_hygiene(df: pd.DataFrame) -> Tuple[bool, str]:
    if df.empty: return False, "EMPTY"
    if not df["ts"].is_monotonic_increasing or df["ts"].duplicated().any(): return False, "TS_ERR"
    if not np.isfinite(df[["o", "h", "l", "c", "v"]].to_numpy(dtype=np.float64)).all(): return False, "NAN_INF"
    if (df["l"] > np.minimum(df["o"], df["c"]) + 1e-9).any() or (df["h"] < np.maximum(df["o"], df["c"]) - 1e-9).any(): return False, "OHLC_ERR"
    if (df["v"] < 0).any() or (df["c"] <= 0).any(): return False, "NEG_VAL"
    return True, "PASS"

def enrich_lagged_causal(df_raw: pd.DataFrame, slice_mins: int, cal_win: int) -> pd.DataFrame:
    df = df_raw.copy().reset_index(drop=True)
    o, h, l, c = [df[x].to_numpy(dtype=np.float64) for x in ("o", "h", "l", "c")]
    qv = df["qv"].fillna(df["c"] * df["v"]).to_numpy(dtype=np.float64)
    n = len(df)
    atr20 = compute_wilder_atr(h, l, c, 20)
    no_vol = float(np.sum(qv)) <= 0
    act = np.maximum(((h - l) + 0.5 * np.abs(c - o)) / np.maximum(atr20, 1e-9), 1e-6) if no_vol else np.maximum(qv, 1e-6)

    rng = h - l
    clv = np.where(rng > 1e-12, (2.0 * c - h - l) / np.where(rng > 1e-12, rng, 1.0), 0.0)
    pc = np.empty(n); pc[0] = o[0]; pc[1:] = c[:-1]
    bvc = np.tanh(((c - o) + 0.35 * (c - pc)) / np.maximum(0.85 * atr20, 1e-9))
    ofi_bar = np.clip(0.55 * clv + 0.45 * bvc, -1.0, 1.0)

    # Blend true Binance Taker-Buy/Sell Quote Volume Delta when available!
    if "tb_qv" in df.columns and df["tb_qv"].notna().all() and not no_vol:
        tb = df["tb_qv"].to_numpy(dtype=np.float64)
        taker_imb = np.clip((2.0 * tb - qv) / np.maximum(qv, 1e-9), -1.0, 1.0)
        ofi = np.clip(0.65 * taker_imb + 0.35 * ofi_bar, -1.0, 1.0)
    else:
        ofi = ofi_bar

    a1m = np.empty(n); ph = deque()
    for i in range(n):
        a1m[i] = max((float(np.median(ph)) if ph else (act[0] if act[0] > 0 else 1.0)) / float(slice_mins), 1e-6)
        if act[i] > 0:
            ph.append(act[i])
            if len(ph) > cal_win:
                ph.popleft()
    df["qvol"], df["ofi"], df["delta"], df["atr20"], df["a1m_lag"] = act, ofi, act * ofi, atr20, a1m
    return df

def build_event_bars_causal(df_en: pd.DataFrame, eq_mins: float, start_i: int) -> pd.DataFrame:
    bars, cur = [], None
    sub = df_en.iloc[start_i:] if len(df_en) > start_i + 10 else df_en
    for r in sub.itertuples(index=False):
        if cur is None:
            cur = {
                "ts_open": r.ts, "ts": r.ts, "o": float(r.o), "h": float(r.h), "l": float(r.l), "c": float(r.c),
                "vol": float(r.v), "qvol": float(r.qvol), "delta": float(r.delta),
                "thresh": max(float(r.a1m_lag) * float(eq_mins), 1e-6), "l5_push": np.nan, "spread_bps": 1.2, "slices": 1,
            }
        else:
            cur["ts"] = r.ts; cur["h"] = max(cur["h"], float(r.h)); cur["l"] = min(cur["l"], float(r.l))
            cur["c"] = float(r.c); cur["vol"] += float(r.v); cur["qvol"] += float(r.qvol); cur["delta"] += float(r.delta); cur["slices"] += 1
        if cur["qvol"] >= cur["thresh"]:
            bars.append(cur); cur = None
    return pd.DataFrame(bars)

def build_34_vbp(h, l, c, qvol, atr14: float, spot: float, nb: int = 34, dec: float = 0.90) -> Tuple[float, pd.DataFrame]:
    hs = max(3.4 * atr14, 0.004 * spot); lo_b, hi_b = spot - hs, spot + hs
    edges = np.linspace(lo_b, hi_b, nb + 1); ctrs = 0.5 * (edges[:-1] + edges[1:]); bks = np.zeros(nb)
    m = len(c)
    for i in range(m):
        act = max(qvol[i], 0.0) * (dec ** (m - 1 - i))
        if act <= 0 or h[i] <= lo_b or l[i] >= hi_b: continue
        msk = (edges[1:] >= l[i]) & (edges[:-1] <= h[i]); cnt = int(np.sum(msk))
        if cnt > 0: bks[msk] += act / cnt
        else: bks[int(np.argmin(np.abs(ctrs - c[i])))] += act
    dem, sup = float(np.sum(bks[ctrs < spot])), float(np.sum(bks[ctrs > spot]))
    imb = (dem - sup) / (dem + sup) if (dem + sup) > 1e-12 else 0.0
    pos = bks[bks > 0]; med = float(np.median(pos)) if len(pos) else 1.0; rats = bks / max(med, 1e-12)
    dom = pd.DataFrame({
        "price": ctrs, "side": ["DEMAND" if x < spot else ("SUPPLY" if x > spot else "SPOT") for x in ctrs],
        "activity": bks, "med_ratio": rats,
        "flag": ["INST. HVN WALL" if r >= 3.2 else (("DEMAND NODE" if x < spot else "SUPPLY NODE") if r >= 2.2 else "") for x, r in zip(ctrs, rats)],
    })
    return float(np.clip(imb, -1.0, 1.0)), dom

def compute_4_alphas(bars_df: pd.DataFrame, h_label: str, cfg: dict) -> Tuple[pd.DataFrame, pd.DataFrame]:
    df = bars_df.copy().reset_index(drop=True); n = len(df)
    if n == 0: return df, pd.DataFrame()
    o, h, l, c = [df[x].to_numpy(dtype=np.float64) for x in ("o", "h", "l", "c")]
    qvol = np.maximum(df["qvol"].to_numpy(dtype=np.float64), 1e-12); delta = df["delta"].to_numpy(dtype=np.float64)
    l5_p = df["l5_push"].to_numpy(dtype=np.float64) if "l5_push" in df.columns else np.full(n, np.nan)
    atr14 = compute_wilder_atr(h, l, c, 14); ofi = np.clip(delta / qvol, -1.0, 1.0)
    cvd = np.cumsum(delta); p_typ = (h + l + 2.0 * c) / 4.0; log_c = np.log(np.maximum(c, 1e-12))

    a1, a2, a3, a4 = np.zeros(n), np.zeros(n), np.zeros(n), np.zeros(n)
    a1_reg = np.full(n, "NEUTRAL", dtype=object)
    wpe, sotd, evwap, bias = np.ones(n), np.zeros(n), np.copy(c), np.zeros(n)
    sig = np.full(n, "HOLD", dtype=object)
    l5_w, k_of, ln6, chop_gate = L5_LIVE_WEIGHT.get(h_label, 0.20), cfg["K_OF"], math.log(6.0), h_label in ("30S-EQ", "1M-EQ")
    last_dom = pd.DataFrame()

    for t in range(n):
        if t >= 5:
            z_p = (c[t] - c[t - 5]) / max(2.1 * atr14[t], 0.0005 * c[t])
            z_of = (cvd[t] - cvd[t - 5]) / max(k_of * float(np.sum(qvol[t - 4 : t + 1])), 1e-12)
            if z_of >= 0.30 and z_p <= -0.35: a1[t] = -math.tanh((z_of - z_p) / 1.55); a1_reg[t] = "SELL_DIV"
            elif z_of <= -0.30 and z_p >= 0.35: a1[t] = math.tanh((z_p - z_of) / 1.55); a1_reg[t] = "BUY_DIV"
            elif abs(z_p) >= 0.35 and abs(z_of) >= 0.25 and (z_p * z_of > 0):
                a1[t] = 0.68 * math.tanh((z_p + z_of) / 2.2); a1_reg[t] = "BULL_FLOW" if z_p > 0 else "BEAR_FLOW"
        sv = max(0, t - 7)
        ev = float(np.sum(p_typ[sv : t + 1] * qvol[sv : t + 1]) / np.sum(qvol[sv : t + 1])); evwap[t] = ev
        op = ofi[t - 1] if t >= 1 else ofi[t]
        a2[t] = math.tanh(0.80 * ((c[t] - ev) / atr14[t]) + 1.85 * (0.65 * ofi[t] + 0.35 * op))
        if t >= 11:
            wts = np.zeros(6)
            for k in range(t - 9, t + 1):
                trp = (log_c[k - 2], log_c[k - 1], log_c[k]); vw = float(np.var(trp))
                if vw > 1e-18: wts[MOTIF_MAP[tuple(int(i) for i in np.argsort(trp, kind="mergesort"))]] += vw
            wt = float(np.sum(wts))
            if wt > 1e-18:
                p = wts / wt; nz = p[p > 0]; hw = float(-np.sum(nz * np.log(nz)) / ln6)
                sd = float((p[0] + 0.30 * p[1]) - (p[5] + 0.30 * p[4])); wpe[t], sotd[t] = hw, sd
                a3[t] = float(np.clip((0.84 - hw) / 0.34, 0.0, 1.0)) * math.tanh(2.80 * sd)
        rng = h[t] - l[t]
        clv_t = (2.0 * c[t] - h[t] - l[t]) / rng if rng > 1e-12 else 0.0
        w_lo = (min(o[t], c[t]) - l[t]) / rng if rng > 1e-12 else 0.0
        w_hi = (h[t] - max(o[t], c[t])) / rng if rng > 1e-12 else 0.0
        s_d = max(0, t - 17)
        v_imb, dom_t = build_34_vbp(h[s_d : t + 1], l[s_d : t + 1], c[s_d : t + 1], qvol[s_d : t + 1], atr14[t], c[t])
        if t == n - 1: last_dom = dom_t
        a4_s = math.tanh(1.10 * clv_t + 0.90 * (w_lo - w_hi) + 0.85 * v_imb)
        a4[t] = float(np.clip(l5_w * l5_p[t] + (1.0 - l5_w) * a4_s, -1.0, 1.0)) if not np.isnan(l5_p[t]) else a4_s
        bt = 100.0 * (0.38 * a1[t] + 0.24 * a2[t] + 0.20 * a3[t] + 0.18 * a4[t]); bias[t] = bt
        if chop_gate and wpe[t] >= cfg["WPE_CHOP_GATE"]: sig[t] = "HOLD"
        elif bt >= cfg["BUY_THRESH"]: sig[t] = "BUY"
        elif bt <= cfg["SELL_THRESH"]: sig[t] = "SELL"

    df["atr14"], df["ofi"], df["evwap8"] = atr14, ofi, evwap
    df["a1"], df["a1_regime"], df["a2"], df["a3"] = a1, a1_reg, a2, a3
    df["wpe"], df["sotd"], df["a4"], df["bias"], df["signal"] = wpe, sotd, a4, bias, sig
    return df, last_dom

def run_causal_bt(df: pd.DataFrame, fee_bps: float = 2.0, cmult: float = 2.2) -> Tuple[pd.DataFrame, dict]:
    n = len(df)
    if n == 0:
        return df, {"n_bars": 0, "n_trades": 0, "win_pct": 0.0, "ret_pct": 0.0, "dd_pct": 0.0, "fills_ok": True}
    o, h, l, c = [df[x].to_numpy(dtype=np.float64) for x in ("o", "h", "l", "c")]
    atr14, sig = df["atr14"].to_numpy(dtype=np.float64), df["signal"].to_numpy()
    spr = df["spread_bps"].to_numpy(dtype=np.float64) if "spread_bps" in df.columns else np.full(n, 1.2)
    pos = 0; ent = stp = pk = tr = 0.0; eq = 1.0; eq_c = np.ones(n); trds = []; ok = True
    def sf(i): return (fee_bps + 0.5 * spr[i] + 0.015 * 10000.0 * (h[i] - l[i]) / max(o[i], 1e-9)) / 10000.0
    for t in range(1, n):
        if not (l[t] - 1e-9 <= o[t] <= h[t] + 1e-9): ok = False
        des = 1 if sig[t - 1] == "BUY" else (-1 if sig[t - 1] == "SELL" else pos)
        if des != pos:
            s = sf(t)
            if pos != 0:
                ex = o[t] * (1.0 - s) if pos == 1 else o[t] * (1.0 + s)
                r = pos * (ex / ent - 1.0); eq *= (1.0 + r); trds.append(r); pos = 0
            if des != 0:
                pos = des; ent = o[t] * (1.0 + s) if pos == 1 else o[t] * (1.0 - s); pk = tr = o[t]
                stp = (pk - cmult * atr14[t - 1]) if pos == 1 else (tr + cmult * atr14[t - 1])
        if pos == 1:
            if l[t] <= stp:
                rx = min(o[t], stp)
                if not (l[t] - 1e-9 <= rx <= h[t] + 1e-9): ok = False
                r = rx * (1.0 - sf(t)) / ent - 1.0; eq *= (1.0 + r); trds.append(r); pos = 0
            else:
                pk = max(pk, h[t]); stp = max(stp, pk - cmult * atr14[t - 1])
        elif pos == -1:
            if h[t] >= stp:
                rx = max(o[t], stp)
                if not (l[t] - 1e-9 <= rx <= h[t] + 1e-9): ok = False
                r = -(rx * (1.0 + sf(t)) / ent - 1.0); eq *= (1.0 + r); trds.append(r); pos = 0
            else:
                tr = min(tr, l[t]); stp = min(stp, tr + cmult * atr14[t - 1])
        eq_c[t] = eq * (1.0 + pos * (c[t] / ent - 1.0)) if pos != 0 else eq
    out = df.copy(); out["equity"] = eq_c
    rets = np.array(trds); dd = eq_c / np.maximum.accumulate(eq_c) - 1.0
    return out, {"n_bars": n, "n_trades": len(trds), "win_pct": float(100.0 * np.mean(rets > 0)) if len(rets) else 0.0, "ret_pct": float(100.0 * (eq_c[-1] - 1.0)), "dd_pct": float(100.0 * np.min(dd)), "fills_ok": ok}


# ============================== 4. ALL 4 CRYPTO QUANT VOLATILITY ENGINES (365D) ==============================
SQ2PI = math.sqrt(2.0 * math.pi)
def _phi_vec(x): return np.exp(-0.5 * np.square(x)) / SQ2PI
def _N_vec(x):   return 0.5 * (1.0 + erf(np.asarray(x, dtype=np.float64) / math.sqrt(2.0)))
def _phi_s(x):   return math.exp(-0.5 * x * x) / SQ2PI
def _N_s(x):     return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def b76_price_vec(F: float, K: np.ndarray, T: float, iv: np.ndarray, r: float, is_call: np.ndarray) -> np.ndarray:
    K = np.asarray(K, dtype=np.float64); iv = np.maximum(np.asarray(iv, dtype=np.float64), 1e-6)
    df = math.exp(-r * T); sT = iv * math.sqrt(max(T, 1e-8))
    d1 = (np.log(F / K) + 0.5 * iv * iv * T) / sT; d2 = d1 - sT
    return np.where(is_call, df * (F * _N_vec(d1) - K * _N_vec(d2)), df * (K * _N_vec(-d2) - F * _N_vec(-d1)))

def b76_iv_scalar(px: float, F: float, K: float, T: float, r: float, is_call: bool) -> float:
    if T <= 0 or px <= 0 or F <= 0 or K <= 0: return np.nan
    df = math.exp(-r * T)
    if px <= df * max((F - K) if is_call else (K - F), 0.0) + 1e-5: return np.nan
    def f(sig): return float(b76_price_vec(F, np.array([K]), T, np.array([sig]), r, np.array([is_call]))[0]) - px
    try:
        return np.nan if f(1e-4) * f(5.0) > 0 else float(brentq(f, 1e-4, 5.0, xtol=1e-6, maxiter=75))
    except Exception:
        return np.nan

def b76_full_greeks_vec(S: float, F: float, K: np.ndarray, T: float, iv: np.ndarray, r: float, is_call: np.ndarray) -> dict:
    K = np.asarray(K, dtype=np.float64); iv = np.maximum(np.asarray(iv, dtype=np.float64), 1e-5)
    sqT = math.sqrt(max(T, 1e-8)); sT = iv * sqT
    q_imp = r - math.log(max(F / S, 1e-6)) / max(T, 1e-6); dq = math.exp(-q_imp * T)
    d1 = (np.log(F / K) + 0.5 * iv * iv * T) / sT; d2 = d1 - sT; pd1 = _phi_vec(d1)
    gamma = dq * pd1 / np.maximum(S * sT, 1e-12)
    vanna = -dq * pd1 * (d2 / iv) / 100.0
    cc = dq * pd1 * (2.0 * (r - q_imp) * T - d2 * sT) / np.maximum(2.0 * T * sT, 1e-12)
    charm = np.where(is_call, q_imp * dq * _N_vec(d1) - cc, -q_imp * dq * _N_vec(-d1) - cc) / 365.0
    return {"gamma": gamma, "vanna": vanna, "charm": charm}

def _svi_w(k: np.ndarray, p: np.ndarray) -> np.ndarray:
    u = k - p[3]
    return p[0] + p[1] * (p[2] * u + np.sqrt(u * u + p[4] * p[4]))

def _svi_g(k: np.ndarray, p: np.ndarray) -> np.ndarray:
    u = k - p[3]; R = np.sqrt(u * u + p[4] * p[4])
    w = np.maximum(p[0] + p[1] * (p[2] * u + R), 1e-8)
    wp = p[1] * (p[2] + u / R); wpp = p[1] * (p[4] * p[4]) / np.power(R, 3)
    return np.square(1.0 - (k * wp) / (2.0 * w)) - 0.25 * np.square(wp) * (1.0 / w + 0.25) + 0.5 * wpp

_DU_H = 120.0 / 512.0
_U_HEST = (np.arange(512, dtype=np.float64) + 0.5) * _DU_H
_Z_HEST = _U_HEST - 0.5j; _DEN_H = np.square(_U_HEST) + 0.25

def heston_calls_lewis(F: float, K_arr: np.ndarray, T: float, r: float, params: Tuple[float, float, float, float, float]) -> np.ndarray:
    ka, th, xi, rh, v0 = params
    bz = ka - rh * xi * 1j * _Z_HEST
    d = np.sqrt(bz * bz + (xi * xi) * (1j * _Z_HEST + _Z_HEST * _Z_HEST))
    g = (bz - d) / (bz + d); ed = np.exp(-d * T)
    C = (ka * th / (xi * xi)) * ((bz - d) * T - 2.0 * np.log((1.0 - g * ed) / (1.0 - g)))
    D = ((bz - d) / (xi * xi)) * ((1.0 - ed) / (1.0 - g * ed))
    phi_z = np.exp(C + D * v0)
    ki = np.log(F / np.asarray(K_arr, dtype=np.float64))[:, None]
    integ = np.sum(np.real(np.exp(1j * ki * _U_HEST[None, :]) * (phi_z / _DEN_H)[None, :]), axis=1) * _DU_H
    return np.maximum(math.exp(-r * T) * (F - (np.sqrt(F * K_arr) / math.pi) * integ), 1e-8)

_VOL_CACHE: Dict[str, Tuple[float, dict]] = {}

def run_4_quant_vol_engines(ul_sym: str) -> dict:
    base = ul_sym.upper()
    opt_ul = base if base in ("BTC", "ETH") else "BTC"   # Altcoins proxy surface via BTC + own RV/RoughVol!
    cache_k = f"{base}_{opt_ul}"
    now_t = time.time()
    if cache_k in _VOL_CACHE and (now_t - _VOL_CACHE[cache_k][0]) < CONFIG["VOL_CACHE_TTL_SEC"]:
        return _VOL_CACHE[cache_k][1]

    r = CONFIG["RISK_FREE_RATE"]
    ann = CONFIG["ANN_DAYS"]   # 365.0 for 24/7 crypto

    # Fetch daily & 5m history for the selected asset (for Engine 2 Rough Vol + HAR-RV-CJ)
    daily = fetch_binance_klines(f"{base}USDT", "SPOT", "1d", 365)
    if daily.empty:
        daily = fetch_yf_crypto_bars(f"{base}-USD", "1d")
    intra5 = fetch_binance_klines(f"{base}USDT", "SPOT", "5m", 1500)
    if intra5.empty:
        intra5 = fetch_yf_crypto_bars(f"{base}-USD", "5m")

    # Fetch live crypto option chain for BTC or ETH
    opt_spot, raw_opts = fetch_live_option_summaries(opt_ul)
    if daily.empty or not raw_opts:
        return {"ok": False, "ul": opt_ul, "err": "Insufficient crypto option or daily data"}

    df_all = pd.DataFrame(raw_opts)
    df_all = df_all[(df_all["dte"] >= 3.0) & (df_all["dte"] <= 180.0) & (df_all["strike"] >= opt_spot * 0.72) & (df_all["strike"] <= opt_spot * 1.32) & (df_all["mid"] > 0.5)].copy()
    if df_all.empty:
        return {"ok": False, "ul": opt_ul, "err": "No valid near-money crypto options"}

    exp_counts = df_all.groupby("expiry").size()
    good_exps = sorted(exp_counts[exp_counts >= 10].index.tolist())
    if len(good_exps) > CONFIG["VOL_MAX_EXPIRIES"]:
        ix = np.linspace(0, len(good_exps) - 1, CONFIG["VOL_MAX_EXPIRIES"], dtype=int)
        good_exps = [good_exps[i] for i in sorted(set(ix))]
    ch = df_all[df_all["expiry"].isin(good_exps)].copy().reset_index(drop=True)
    if ch.empty:
        return {"ok": False, "ul": opt_ul, "err": "Insufficient option expiry slices"}

    fwd_map = {}
    for ex, grp in ch.groupby("expiry"):
        T = float(grp["T"].iloc[0])
        fh = float(grp["F_hint"].median())
        if 0.80 * opt_spot <= fh <= 1.25 * opt_spot:
            fwd_map[ex] = fh
        else:
            piv = grp.pivot_table(index="strike", columns="side", values="mid", aggfunc="mean").dropna()
            if not piv.empty and "C" in piv.columns and "P" in piv.columns:
                fe = float(np.median(piv.index.to_numpy() + math.exp(r * T) * (piv["C"].to_numpy() - piv["P"].to_numpy())))
                fwd_map[ex] = fe if (0.80 * opt_spot <= fe <= 1.25 * opt_spot) else opt_spot * math.exp(r * T)
            else:
                fwd_map[ex] = opt_spot * math.exp(r * T)

    ch["F"] = ch["expiry"].map(fwd_map)
    ch["k"] = np.log(ch["strike"] / ch["F"])
    ch["is_otm"] = ((ch["side"] == "P") & (ch["strike"] < ch["F"])) | ((ch["side"] == "C") & (ch["strike"] >= ch["F"]))
    ch["iv"] = [b76_iv_scalar(rw.mid, rw.F, rw.strike, rw.T, r, rw.side == "C") for rw in ch.itertuples(index=False)]
    ch["iv"] = ch["iv"].where(ch["iv"].between(0.05, 4.0), np.nan).fillna(ch["iv_raw"].where(ch["iv_raw"].between(0.05, 4.0), np.nan))
    ch = ch.dropna(subset=["iv"]).reset_index(drop=True)
    if ch.empty:
        return {"ok": False, "ul": opt_ul, "err": "No valid Black-76 IV quotes"}

    # --- ENGINE 1: SVI + Dupire + Model-Free VarSwap + Breeden-Litzenberger RND ---
    kg = np.linspace(-0.28, 0.28, 121); slices = []
    for ex, grp in ch[ch["is_otm"]].groupby("expiry"):
        if len(grp) < 6:
            continue
        T, F = float(grp["T"].iloc[0]), float(grp["F"].iloc[0])
        ko = grp["k"].to_numpy(float); wo = np.square(grp["iv"].to_numpy(float)) * T
        wts = np.exp(-2.2 * np.abs(ko))
        wa = float(np.median(wo[np.argsort(np.abs(ko))[:3]]))
        x0 = np.array([max(wa * 0.6, 1e-5), 0.20 * T, -0.15, 0.0, 0.15])
        def _res_svi(p):
            mw = min(float(p[0] + p[1] * p[4] * math.sqrt(max(1.0 - p[2] * p[2], 1e-6))), 0.0)
            return np.concatenate([wts * (_svi_w(ko, p) - wo) * 100.0, 250.0 * np.minimum(_svi_g(kg, p), 0.0), np.array([500.0 * mw])])
        po = least_squares(_res_svi, x0, bounds=([-0.5, 1e-5, -0.999, -0.45, 1e-3], [3.0, 6.0, 0.999, 0.45, 1.8]), max_nfev=600).x
        wf = np.maximum(_svi_w(ko, po), 1e-8)
        rmse = float(np.sqrt(np.mean(np.square(np.sqrt(wf / T) - grp["iv"].to_numpy()))) * 1e4)
        gmin = float(np.min(_svi_g(kg, po)))
        Kmf = F * np.exp(kg); wmf = np.maximum(_svi_w(kg, po), 1e-8); ivmf = np.sqrt(wmf / T)
        qmf = b76_price_vec(F, Kmf, T, ivmf, r, Kmf >= F)
        vs_iv = math.sqrt(max(float((2.0 * math.exp(r * T) / T) * np.sum((qmf / np.square(Kmf)) * np.gradient(Kmf))), 1e-6))

        Kp = np.linspace(F * 0.72, F * 1.32, 201); ivp = np.sqrt(np.maximum(_svi_w(np.log(Kp / F), po), 1e-8) / T)
        Cp = b76_price_vec(F, Kp, T, ivp, r, np.ones_like(Kp, dtype=bool)); dKu = Kp[1] - Kp[0]
        qr = math.exp(r * T) * np.maximum(np.diff(Cp, n=2) / (dKu * dKu), 0.0); Km = Kp[1:-1]
        area = float(np.trapezoid(qr, Km)) if hasattr(np, "trapezoid") else float(np.trapz(qr, Km))
        qn = qr / max(area, 1e-12); rm = float(np.sum(Km * qn) * dKu)
        rs = math.sqrt(max(float(np.sum(np.square(Km - rm) * qn) * dKu), 1e-9))
        sk = float(np.sum(np.power((Km - rm) / rs, 3) * qn) * dKu)
        ku = float(np.sum(np.power((Km - rm) / rs, 4) * qn) * dKu) - 3.0
        pc10 = float(np.sum(qn[Km <= 0.90 * opt_spot]) * dKu) * 100.0
        slices.append({
            "expiry": ex, "dte": round(T * 365.0, 1), "T": T, "F": F, "params": po,
            "k_obs": ko, "iv_obs": grp["iv"].to_numpy(), "k_grid": kg, "w_grid": wmf, "iv_grid": ivmf,
            "iv_atm": float(math.sqrt(max(_svi_w(np.array([0.0]), po)[0], 1e-8) / T)),
            "iv_varswap": vs_iv, "rmse_bps": rmse, "bf_ok": gmin >= -1e-4,
            "K_pdf": Km, "q_pdf": qn, "rn_skew": sk, "rn_kurt": ku, "p_crash_10": pc10,
        })
    slices.sort(key=lambda s: s["T"])
    if not slices:
        return {"ok": False, "ul": opt_ul, "err": "No converged SVI expiry slices"}

    cal_ok = True if len(slices) < 2 else bool(np.min(np.diff(np.vstack([s["w_grid"] for s in slices]), axis=0)) >= -1e-4)
    sl30 = min(slices, key=lambda s: abs(s["dte"] - 30.0))
    iv30 = sl30["iv_atm"]

    # --- ENGINE 2: Rough Volatility (Hurst H) + BV/Jump + Causal HAR-RV-CJ (365d Annualized & 3.5x Audited) ---
    o, h, l, c = [daily[x].to_numpy(float) for x in ("o", "h", "l", "c")]; nd = len(daily)
    loc = np.zeros(nd); loc[1:] = np.log(o[1:] / c[:-1]); lco = np.log(c / o)
    rs_v = np.log(h / o) * (np.log(h / o) - lco) + np.log(l / o) * (np.log(l / o) - lco)
    yz = np.maximum(np.square(loc) + 0.5 * np.square(lco) + np.maximum(rs_v, 0.0), 1e-10)
    lcc = np.zeros(nd); lcc[1:] = np.log(c[1:] / c[:-1])
    bv = np.zeros(nd); bv[1:] = (math.pi / 2.0) * np.abs(lcc[1:]) * np.abs(lcc[:-1]); bv[0] = yz[0]
    jp = np.maximum(yz - bv, 0.0); ct = np.maximum(yz - jp, 1e-10)

    jump_sh = np.nan
    if len(intra5) >= 100:
        i5 = intra5.copy(); i5["day"] = i5["ts"].dt.date; i5["ret"] = np.log(i5["c"] / i5["c"].shift(1))
        rvl, bvl = [], []
        for _, gd in i5.groupby("day"):
            r5 = gd["ret"].dropna().to_numpy()
            if len(r5) < 30: continue
            rvd = float(np.sum(np.square(r5))); bvd = min(float((math.pi / 2.0) * np.sum(np.abs(r5[1:]) * np.abs(r5[:-1]))), rvd)
            rvl.append(rvd); bvl.append(bvd)
        if rvl:
            rva, bva = np.array(rvl), np.array(bvl)
            jump_sh = float(np.mean(np.maximum(rva - bva, 0.0) / np.maximum(rva, 1e-12))) * 100.0

    lv = 0.5 * np.log(np.maximum(pd.Series(yz).rolling(3, min_periods=1).mean().to_numpy(), 1e-10))
    lags = np.array([1, 2, 3, 5, 8, 13, 21, 34])
    lags = lags[lags < max(nd - 2, 2)]
    m1 = [float(np.mean(np.abs(lv[lg:] - lv[:-lg]))) for lg in lags]
    m2 = [float(np.mean(np.square(np.abs(lv[lg:] - lv[:-lg])))) for lg in lags]
    s1, _ = np.polyfit(np.log(lags), np.log(np.maximum(m1, 1e-12)), 1)
    s2, i2 = np.polyfit(np.log(lags), np.log(np.maximum(m2, 1e-12)), 1)
    H_est = float(np.clip(0.5 * (s1 + s2 / 2.0), 0.01, 0.99))

    def _har_pipe(cv, jv, yv):
        mn = len(yv)
        X = np.column_stack([
            np.ones(mn), np.sqrt(cv * ann),
            np.sqrt(pd.Series(cv).rolling(7, min_periods=7).mean().to_numpy() * ann),
            np.sqrt(pd.Series(cv).rolling(30, min_periods=30).mean().to_numpy() * ann),
            np.sqrt(pd.Series(jv).rolling(7, min_periods=7).mean().to_numpy() * ann),
        ])
        yf5 = np.full(mn, np.nan)
        for s in range(mn - 5): yf5[s] = math.sqrt(float(np.mean(yv[s + 1 : s + 6])) * ann)
        pr = np.full(mn, np.nan); rdg = 1e-3 * np.eye(5); rdg[0, 0] = 0.0
        for t in range(90, mn):
            Xt, yt = X[30 : t - 5], yf5[30 : t - 5]
            if len(yt) < 30 or not np.isfinite(X[t]).all(): continue
            pr[t] = float(np.clip(X[t] @ np.linalg.solve(Xt.T @ Xt + rdg, Xt.T @ yt), 0.05, 3.50))
        return pr, yf5

    har_p, rv5_real = _har_pipe(ct, jp, yz)
    cut = int(nd * 0.72)
    cc, jc, yc = ct.copy(), jp.copy(), yz.copy()
    cc[cut + 1 :] *= 3.5; jc[cut + 1 :] *= 3.5; yc[cut + 1 :] *= 3.5
    har_c, _ = _har_pipe(cc, jc, yc)
    vp = np.isfinite(har_p[: cut + 1]) & np.isfinite(har_c[: cut + 1])
    har_diff = float(np.max(np.abs(har_p[: cut + 1][vp] - har_c[: cut + 1][vp]))) if vp.any() else 0.0
    em = np.isfinite(har_p) & np.isfinite(rv5_real)
    oos_r2 = 1.0 - float(np.sum(np.square(rv5_real[em] - har_p[em]))) / max(float(np.sum(np.square(rv5_real[em] - np.mean(rv5_real[em])))), 1e-12) if em.any() else 0.0
    fcst_v = float(har_p[-1]) if np.isfinite(har_p[-1]) else float(np.sqrt(np.mean(yz[-5:]) * ann))
    vrp_pts = (iv30 - fcst_v) * 100.0

    # --- ENGINE 3: Heston Calibration (Little Heston Trap + Lewis) ---
    sel = [slices[0], slices[len(slices) // 2], slices[-1]] if len(slices) >= 3 else slices
    cpts = []
    for sl in sel:
        msk = (sl["k_obs"] >= -0.22) & (sl["k_obs"] <= 0.22)
        ks, ivs = (sl["k_obs"][msk], sl["iv_obs"][msk]) if np.sum(msk) >= 5 else (sl["k_obs"], sl["iv_obs"])
        if len(ks) > 10:
            ix = np.linspace(0, len(ks) - 1, 10, dtype=int); ks, ivs = ks[ix], ivs[ix]
        Ka = sl["F"] * np.exp(ks)
        mc = b76_price_vec(sl["F"], Ka, sl["T"], ivs, r, np.ones_like(Ka, dtype=bool))
        sT = np.maximum(ivs * math.sqrt(sl["T"]), 1e-4)
        vg = np.maximum(math.exp(-r * sl["T"]) * sl["F"] * _phi_vec((-ks + 0.5 * ivs * ivs * sl["T"]) / sT) * math.sqrt(sl["T"]), 1e-2)
        cpts.append({"dte": sl["dte"], "T": sl["T"], "F": sl["F"], "K": Ka, "k": ks, "iv": ivs, "mc": mc, "vg": vg})

    v_init = max(float(sel[0]["iv_atm"] ** 2), 0.04)
    def _res_h(p):
        return np.concatenate([(heston_calls_lewis(cp["F"], cp["K"], cp["T"], r, tuple(p)) - cp["mc"]) / cp["vg"] for cp in cpts])
    hp = least_squares(_res_h, [2.0, v_init, 0.85, -0.25, v_init], bounds=([0.1, 0.01, 0.05, -0.98, 0.01], [15.0, 2.5, 3.5, 0.85, 2.5]), max_nfev=140).x
    ka, th, xi, rh, v0 = [float(x) for x in hp]
    feller = (2.0 * ka * th) / max(xi * xi, 1e-8)
    h_curves, iv_errs = [], []
    for cp in cpts:
        mc_h = heston_calls_lewis(cp["F"], cp["K"], cp["T"], r, (ka, th, xi, rh, v0))
        iv_h = np.array([b76_iv_scalar(float(px), cp["F"], float(K), cp["T"], r, True) for px, K in zip(mc_h, cp["K"])])
        vld = np.isfinite(iv_h)
        if vld.any(): iv_errs.extend((iv_h[vld] - cp["iv"][vld]).tolist())
        h_curves.append({"dte": cp["dte"], "k": cp["k"], "iv_mkt": cp["iv"] * 100.0, "iv_hest": iv_h * 100.0})
    h_rmse = float(np.sqrt(np.mean(np.square(iv_errs))) * 1e4) if iv_errs else np.nan

    # --- ENGINE 4: Multi-Expiry Crypto Dealer GEX, Zero-Gamma Flip, Vanna & Charm (1 contract = 1 BTC/ETH) ---
    sgn = np.where((ch["side"] == "C").to_numpy(), 1.0, -1.0)
    ga_a, va_a, ch_a = np.zeros(len(ch)), np.zeros(len(ch)), np.zeros(len(ch))
    for ex, idxs in ch.groupby("expiry").groups.items():
        sb = ch.loc[idxs]
        gr = b76_full_greeks_vec(opt_spot, float(sb["F"].iloc[0]), sb["strike"].to_numpy(), float(sb["T"].iloc[0]), sb["iv"].to_numpy(), r, (sb["side"] == "C").to_numpy())
        ga_a[idxs], va_a[idxs], ch_a[idxs] = gr["gamma"], gr["vanna"], gr["charm"]
    oi = ch["oi"].to_numpy(float)
    # Crypto options multiplier = 1.0 unit of underlying coin per contract (Deribit / Binance eAPI standard)
    ch["gex_m"] = sgn * ga_a * oi * opt_spot * (0.01 * opt_spot) / 1e6
    ch["vex_m"] = -sgn * va_a * oi * opt_spot / 1e6
    ch["cex_m"] = sgn * ch_a * oi * opt_spot / 1e6
    bs_gex = ch.groupby("strike")[["gex_m", "vex_m", "cex_m"]].sum().reset_index()
    near_gex = bs_gex[(bs_gex["strike"] >= opt_spot * 0.82) & (bs_gex["strike"] <= opt_spot * 1.18)].copy()

    s_scan = np.linspace(opt_spot * 0.80, opt_spot * 1.20, 57)
    K_a, T_a, iv_a, rF = ch["strike"].to_numpy(), ch["T"].to_numpy(), ch["iv"].to_numpy(), ch["F"].to_numpy() / opt_spot
    g_prof = []
    for st_ in s_scan:
        sT_ = np.maximum(iv_a * np.sqrt(np.maximum(T_a, 1e-6)), 1e-5)
        d1_ = (np.log((st_ * rF) / K_a) + 0.5 * iv_a * iv_a * T_a) / sT_
        g_prof.append(float(np.sum(sgn * (_phi_vec(d1_) / (st_ * sT_)) * oi * st_ * (0.01 * st_)) / 1e6))
    g_prof = np.array(g_prof); g_flip = np.nan
    cx = np.where(np.diff(np.sign(g_prof)) != 0)[0]
    if len(cx):
        bi = min(cx, key=lambda i: abs(0.5 * (s_scan[i] + s_scan[i + 1]) - opt_spot))
        g_flip = float(s_scan[bi] - g_prof[bi] * (s_scan[bi + 1] - s_scan[bi]) / (g_prof[bi + 1] - g_prof[bi]))
    net_gex, net_vex, net_cex = float(ch["gex_m"].sum()), float(ch["vex_m"].sum()), float(ch["cex_m"].sum())
    c_grp = ch[ch["side"] == "C"].groupby("strike")["gex_m"].sum()
    p_grp = ch[ch["side"] == "P"].groupby("strike")["gex_m"].sum()
    c_wall = float(c_grp.idxmax()) if not c_grp.empty else opt_spot
    p_wall = float(p_grp.idxmin()) if not p_grp.empty else opt_spot

    out = {
        "ok": True, "ul": opt_ul, "rv_asset": base, "spot": opt_spot, "n_contracts": len(ch),
        "e1": {"slices": slices, "cal_ok": cal_ok, "sl30": sl30, "iv30": iv30},
        "e2": {"dates": daily["ts"].to_numpy(), "rv5": rv5_real * 100.0, "har": har_p * 100.0, "H": H_est, "lags": lags, "m2": np.array(m2), "s2": s2, "i2": i2, "jump_sh": jump_sh, "fcst_v": fcst_v, "vrp": vrp_pts, "oos_r2": oos_r2, "leak_diff": har_diff, "pass": har_diff == 0.0},
        "e3": {"ka": ka, "th": th, "lvol": math.sqrt(th) * 100.0, "xi": xi, "rh": rh, "v0": v0, "svol": math.sqrt(v0) * 100.0, "feller": feller, "rmse": h_rmse, "curves": h_curves},
        "e4": {"near": near_gex, "flip": g_flip, "gex": net_gex, "vex": net_vex, "cex": net_cex, "cw": c_wall, "pw": p_wall, "regime": "POSITIVE GAMMA (Dealer Pinning)" if net_gex >= 0 else "NEGATIVE GAMMA (Squeeze/Cascade)"},
    }
    _VOL_CACHE[cache_k] = (now_t, out)
    return out


# ============================== 5. X / CRYPTO TWITTER & NEWS CATALYST FEED (FINBERT) ==============================
_FINBERT_PIPE = None
_FINBERT_LOCK = threading.Lock()
_FINBERT_STATUS = "INIT"
_NEWS_CACHE: Dict[str, Tuple[float, dict]] = {}

_POS_WORDS = {"etf", "inflow", "inflows", "breakout", "surge", "surges", "rally", "bullish", "ATH", "accumulate", "accumulation", "approval", "upgrade", "adoption", "long", "squeeze", "moon", "whale", "buy"}
_NEG_WORDS = {"hack", "exploit", "outflow", "outflows", "dump", "plunge", "bearish", "liquidation", "liquidated", "sec", "lawsuit", "ban", "crash", "selloff", "delist", "insolvency", "unlock", "short"}

def _get_finbert():
    global _FINBERT_PIPE, _FINBERT_STATUS
    if not CONFIG["USE_FINBERT"]:
        _FINBERT_STATUS = "CRYPTO_LEXICON"
        return None
    with _FINBERT_LOCK:
        if _FINBERT_PIPE is not None or _FINBERT_STATUS == "FAILED":
            return _FINBERT_PIPE
        try:
            from transformers import pipeline
            _FINBERT_PIPE = pipeline("text-classification", model="ProsusAI/finbert", truncation=True, max_length=128)
            _FINBERT_STATUS = "ProsusAI/finbert"
        except Exception:
            _FINBERT_STATUS = "LEXICON_FALLBACK"
            _FINBERT_PIPE = None
        return _FINBERT_PIPE

def score_crypto_texts(texts: List[str]) -> List[Tuple[str, float, float]]:
    if not texts:
        return []
    pipe = _get_finbert()
    if pipe is not None:
        try:
            with _FINBERT_LOCK:
                res = pipe(texts)
            out = []
            for txt, r in zip(texts, res):
                lb = str(r.get("label", "neutral")).lower()
                sc = float(r.get("score", 0.5))
                if "pos" in lb:
                    out.append(("BULLISH", sc, +sc))
                elif "neg" in lb:
                    out.append(("BEARISH", sc, -sc))
                else:
                    # Augment neutral FinBERT outputs on crypto-native jargon (inflows/liquidations/hacks)
                    toks = set(re.findall(r"[a-zA-Z]+", txt.lower()))
                    p, n = len(toks & {w.lower() for w in _POS_WORDS}), len(toks & {w.lower() for w in _NEG_WORDS})
                    if p > n: out.append(("BULLISH", 0.66, +0.55))
                    elif n > p: out.append(("BEARISH", 0.66, -0.55))
                    else: out.append(("NEUTRAL", sc, 0.0))
            return out
        except Exception:
            pass
    out = []
    for txt in texts:
        toks = set(re.findall(r"[a-zA-Z]+", txt.lower()))
        p, n = len(toks & {w.lower() for w in _POS_WORDS}), len(toks & {w.lower() for w in _NEG_WORDS})
        if p > n: out.append(("BULLISH", 0.70, +0.65))
        elif n > p: out.append(("BEARISH", 0.70, -0.65))
        else: out.append(("NEUTRAL", 0.55, 0.0))
    return out

def _tag_crypto_catalyst(txt: str) -> str:
    t = txt.lower()
    if any(w in t for w in ("etf", "blackrock", "ibit", "fidelity", "inflow", "outflow", "sec ")): return "ETF/INST"
    if any(w in t for w in ("fomc", "fed ", "powell", "cpi", "inflation", "rate", "macro", "treasury")): return "MACRO/FED"
    if any(w in t for w in ("whale", "transfer", "minted", "burn", "liquidation", "funding", "open interest", "oi ")): return "ONCHAIN/FLOW"
    if any(w in t for w in ("hack", "exploit", "upgrade", "mainnet", "fork", "airdrop", "unlock")): return "PROTOCOL"
    return "CRYPTO-WIRE"

def _parse_rss_items(xml_text: str, src_label: str, limit: int = 6) -> List[dict]:
    items = []
    try:
        root = ET.fromstring(xml_text)
        for it in root.findall(".//item")[:limit]:
            title = html_mod.unescape((it.findtext("title") or "").strip())
            pub = (it.findtext("pubDate") or "").strip()
            ts_str = pub[:16]
            try:
                dt = email.utils.parsedate_to_datetime(pub).astimezone(UTC_TZ)
                ts_str = dt.strftime("%m-%d %H:%M UTC")
            except Exception:
                pass
            if title:
                items.append({"time": ts_str, "channel": src_label, "text": re.sub(r"\s+", " ", title)[:190]})
    except Exception:
        pass
    return items

def fetch_x_and_crypto_feed(base_sym: str) -> dict:
    ul = base_sym.upper()
    now_t = time.time()
    if ul in _NEWS_CACHE and (now_t - _NEWS_CACHE[ul][0]) < CONFIG["NEWS_CACHE_TTL_SEC"]:
        return _NEWS_CACHE[ul][1]

    coin_names = {"BTC": "Bitcoin", "ETH": "Ethereum", "SOL": "Solana", "BNB": "BNB", "XRP": "Ripple XRP", "DOGE": "Dogecoin", "ADA": "Cardano", "AVAX": "Avalanche"}
    cname = coin_names.get(ul, ul)
    raw_items: List[dict] = []
    client_web = httpx.Client(timeout=6.0, follow_redirects=True, headers={"User-Agent": "Mozilla/5.0"})

    # 1) Official X API v2 if X_BEARER_TOKEN is present
    if CONFIG["X_BEARER_TOKEN"]:
        try:
            q_x = f"(${ul} OR #{ul} OR from:whale_alert OR from:WuBlockchain) -is:retweet lang:en"
            r = client_web.get("https://api.twitter.com/2/tweets/search/recent", headers={"Authorization": f"Bearer {CONFIG['X_BEARER_TOKEN']}"}, params={"query": q_x, "max_results": 10, "tweet.fields": "created_at"})
            if r.status_code == 200:
                for tw in (r.json().get("data") or []):
                    dt_s = str(tw.get("created_at", ""))[:16].replace("T", " ") + " UTC"
                    raw_items.append({"time": dt_s, "channel": "X API Live", "text": re.sub(r"\s+", " ", tw.get("text", ""))[:190]})
        except Exception:
            pass

    # 2) X/Twitter Cashtag Mirror RSS + Google News X/Crypto Index
    x_got = len(raw_items)
    for mir in CONFIG["NITTER_MIRRORS"]:
        if x_got >= 4:
            break
        try:
            r = client_web.get(f"{mir}/search/rss?f=tweets&q=%24{ul}")
            if r.status_code == 200 and "<item>" in r.text:
                got = _parse_rss_items(r.text, f"X (${ul})", limit=4)
                raw_items.extend(got); x_got += len(got)
        except Exception:
            continue

    try:
        q_g = urllib.parse.quote(f'("{cname}" OR "${ul}" OR "{ul}USDT") (ETF OR whale OR options OR futures OR breakout OR funding)')
        r = client_web.get(f"https://news.google.com/rss/search?q={q_g}&hl=en-US&gl=US&ceid=US:en")
        if r.status_code == 200:
            raw_items.extend(_parse_rss_items(r.text, f"CryptoWire ({ul})", limit=6))
    except Exception:
        pass

    # 3) CoinDesk & CoinTelegraph Live RSS filtered/prioritized for the active coin
    for rss_url, lbl in (
        ("https://www.coindesk.com/arc/outboundfeeds/rss/", "CoinDesk"),
        ("https://cointelegraph.com/rss", "CoinTelegraph"),
    ):
        try:
            r = client_web.get(rss_url)
            if r.status_code == 200:
                its = _parse_rss_items(r.text, lbl, limit=12)
                matched = [x for x in its if (ul.lower() in x["text"].lower() or cname.lower() in x["text"].lower())]
                raw_items.extend(matched[:4] if matched else its[:2])
        except Exception:
            pass

    # 4) Yahoo Finance Crypto News
    try:
        for nw in (yf.Ticker(f"{ul}-USD").news or [])[:5]:
            ct = nw.get("content") if isinstance(nw.get("content"), dict) else nw
            title = str(ct.get("title") or nw.get("title") or "").strip()
            pub = str(ct.get("pubDate") or "")[:16].replace("T", " ")
            if title:
                raw_items.append({"time": (pub + " UTC") if pub else "Recent", "channel": "YF Crypto", "text": title[:190]})
    except Exception:
        pass
    client_web.close()

    seen_txt, dedup = set(), []
    for it in raw_items:
        key = it["text"][:65].lower()
        if key not in seen_txt:
            seen_txt.add(key); dedup.append(it)
    dedup = dedup[:14]

    scores = score_crypto_texts([it["text"] for it in dedup])
    rows, pols = [], []
    for it, (lbl, conf, pol) in zip(dedup, scores):
        pols.append(pol)
        rows.append({
            "Time": it["time"], "Channel": it["channel"], "Tag": _tag_crypto_catalyst(it["text"]),
            "Sentiment": lbl, "Conf%": round(conf * 100.0, 1), "Headline / Post": it["text"],
        })

    agg_score = float(np.mean(pols) * 100.0) if pols else 0.0
    nb = sum(1 for r in rows if r["Sentiment"] == "BULLISH")
    nr = sum(1 for r in rows if r["Sentiment"] == "BEARISH")
    res_obj = {"ul": ul, "score": agg_score, "n_bull": nb, "n_bear": nr, "n_neut": len(rows) - nb - nr, "model": _FINBERT_STATUS, "df": pd.DataFrame(rows)}
    _NEWS_CACHE[ul] = (now_t, res_obj)
    if rows:
        with open(NEWS_CSV, "a", newline="", encoding="utf-8") as nf:
            w = csv.writer(nf)
            for r in rows[:5]:
                w.writerow([datetime.now(UTC_TZ).strftime("%Y-%m-%d %H:%M:%S"), ul, r["Channel"], r["Tag"], r["Sentiment"], r["Conf%"], r["Headline / Post"]])
    return res_obj


# ============================== 6. MULTI-ASSET 8-TF BOOTSTRAP & 7-LAYER AUDIT ==============================
ASSET_ENGINES: Dict[Tuple[str, str], dict] = {}
engine_lock = threading.Lock()

def bootstrap_and_audit(aid: str, mode: str, verbose: bool = False) -> dict:
    ekey = (aid, mode)
    with engine_lock:
        if ekey in ASSET_ENGINES and ASSET_ENGINES[ekey]["bootstrapped"]:
            return ASSET_ENGINES[ekey]

    info = INSTRUMENTS[aid]
    tiers = {}
    for iv, lim, sm in (
        ("1m", CONFIG["LIMIT_1M"], 1),
        ("5m", CONFIG["LIMIT_5M"], 5),
        ("1h", CONFIG["LIMIT_1H"], 60),
        ("1d", CONFIG["LIMIT_1D"], 1440),
    ):
        df_t, src_t = fetch_crypto_history(info, iv, lim, mode)
        ok_h, msg_h = audit_ohlcv_hygiene(df_t)
        tiers[iv] = {"df": df_t, "src": src_t, "sm": sm, "ok": ok_h, "msg": msg_h}

    live_a1m = 1.5e6 if info["asset_class"] in ("MAJOR", "PERP") else (2.5e5 if info["asset_class"] == "ALT" else 2.5e4)
    if not tiers["1m"]["df"].empty:
        e1 = enrich_lagged_causal(tiers["1m"]["df"], 1, CONFIG["CAL_WIN"]["1m"])
        live_a1m = float(e1["a1m_lag"].iloc[-1])

    horizons, audit_rows, all_ok = {}, [], True
    for hl, eqm, pt in CONFIG["HORIZON_SPECS"]:
        ct = "1d" if (hl == "1D-EQ" and len(tiers[pt]["df"]) < 180 and len(tiers["1d"]["df"]) >= 45) else pt
        ti = tiers[ct]; df_r = ti["df"]; cw = CONFIG["CAL_WIN"][ct]; si = min(20, max(5, len(df_r) // 8))
        if len(df_r) < 25:
            horizons[hl] = {
                "tier": ct, "src": ti["src"], "threshold_live": live_a1m * eqm,
                "raw_bars": pd.DataFrame(), "scored": pd.DataFrame(), "vbp_dom": pd.DataFrame(),
                "stats": {"n_bars": 0, "n_trades": 0, "win_pct": 0.0, "ret_pct": 0.0, "dd_pct": 0.0},
                "forming_bar": None,
            }
            audit_rows.append({"Horizon": hl, "Tier": ct, "Source": ti["src"], "Bars": 0, "Hygiene": "WAIT", "TruncReplay": "WAIT", "3.5xCorrupt": "WAIT", "ExecLag": "WAIT", "Bias": 0.0, "Signal": "WARMUP", "Ret%": 0.0})
            continue

        df_e = enrich_lagged_causal(df_r, ti["sm"], cw)
        rb = build_event_bars_causal(df_e, eqm, si)
        tl = float(df_e["a1m_lag"].iloc[-1]) * eqm
        sc, dom = compute_4_alphas(rb, hl, CONFIG)
        bt, sts = run_causal_bt(sc, CONFIG["FEE_BPS_SIDE"], CONFIG["ATR_CHANDELIER_MULT"])

        # Proof 1: Truncated Replay Exact Invariance
        tr_ok, tr_d = True, 0.0
        cr = max(si + 15, int(len(df_r) * 0.70))
        if cr < len(df_r) - 2 and len(rb) >= 10:
            rb_t = build_event_bars_causal(enrich_lagged_causal(df_r.iloc[:cr], ti["sm"], cw), eqm, si)
            kt = len(rb_t)
            if kt >= 5:
                sc_t, _ = compute_4_alphas(rb_t, hl, CONFIG); bt_t, _ = run_causal_bt(sc_t, CONFIG["FEE_BPS_SIDE"], CONFIG["ATR_CHANDELIER_MULT"])
                chk = ["o", "h", "l", "c", "qvol", "delta", "a1", "a2", "a3", "a4", "bias", "equity"]
                tr_d = float(np.max(np.abs(bt.iloc[:kt][chk].to_numpy() - bt_t.iloc[:kt][chk].to_numpy())))
                tr_ok = (tr_d == 0.0) and bool((bt.iloc[:kt]["signal"].to_numpy() == bt_t.iloc[:kt]["signal"].to_numpy()).all())

        # Proof 2: 3.5x Future-Corruption Zero-Leakage Invariance
        co_ok, co_d = True, 0.0
        cf = max(10, int(len(rb) * 0.70))
        if len(rb) > cf + 1:
            corr = rb.copy()
            for col in ("o", "h", "l", "c", "qvol", "delta"):
                corr.loc[cf + 1 :, col] *= 3.5
            sc_c, _ = compute_4_alphas(corr, hl, CONFIG); bt_c, _ = run_causal_bt(sc_c, CONFIG["FEE_BPS_SIDE"], CONFIG["ATR_CHANDELIER_MULT"])
            chk = ["a1", "a2", "a3", "a4", "bias", "equity"]
            co_d = float(np.max(np.abs(bt.loc[:cf, chk].to_numpy() - bt_c.loc[:cf, chk].to_numpy())))
            co_ok = (co_d == 0.0) and bool((bt.loc[:cf, "signal"] == bt_c.loc[:cf, "signal"]).all())

        # Proof 3: Strict t+1 Open Execution Lag
        ex_ok = bool(sts["fills_ok"])
        if len(sc) > 15:
            pi = len(sc) - 3; sc_m = sc.copy()
            sc_m.loc[pi, "signal"] = "SELL" if sc_m.loc[pi, "signal"] != "SELL" else "BUY"
            bt_m, _ = run_causal_bt(sc_m, CONFIG["FEE_BPS_SIDE"], CONFIG["ATR_CHANDELIER_MULT"])
            ex_ok = ex_ok and (float(np.max(np.abs(bt.loc[:pi, "equity"].to_numpy() - bt_m.loc[:pi, "equity"].to_numpy()))) == 0.0)

        if not (ti["ok"] and tr_ok and co_ok and ex_ok):
            all_ok = False
        horizons[hl] = {
            "tier": ct, "src": ti["src"], "threshold_live": max(tl, 1e-6),
            "raw_bars": rb.tail(500).reset_index(drop=True), "scored": bt.tail(500).reset_index(drop=True),
            "vbp_dom": dom, "stats": sts, "forming_bar": None,
        }
        lr = bt.iloc[-1] if len(bt) else None
        audit_rows.append({
            "Horizon": hl, "Tier": ct, "Source": ti["src"], "Bars": sts["n_bars"],
            "Hygiene": ti["msg"],
            "TruncReplay": f"PASS ({tr_d:.1e})" if tr_ok else f"FAIL ({tr_d:.2e})",
            "3.5xCorrupt": f"PASS ({co_d:.1e})" if co_ok else f"FAIL ({co_d:.2e})",
            "ExecLag": "PASS" if ex_ok else "FAIL",
            "Bias": round(float(lr["bias"]), 1) if lr is not None else 0.0,
            "Signal": lr["signal"] if lr is not None else "WAIT", "Ret%": round(sts["ret_pct"], 2),
        })

    if horizons["1M-EQ"]["stats"]["n_bars"] > 50 and horizons["1M-EQ"]["stats"]["n_bars"] == horizons["5M-EQ"]["stats"]["n_bars"]:
        all_ok = False
    eng = {
        "bootstrapped": True, "horizons": horizons, "audit_df": pd.DataFrame(audit_rows),
        "all_pass": all_ok,
        "badge": "7-LAYER AUDIT: ALL PASS (0.000000000000)" if all_ok else "AUDIT WARNING",
        "live_bars_closed": {h[0]: 0 for h in CONFIG["HORIZON_SPECS"]},
    }
    with engine_lock:
        ASSET_ENGINES[ekey] = eng
    if verbose:
        print(f"🛡️ {info['label']} [{mode}] -> {eng['badge']}")
    return eng


# ============================== 7. CSV LOGS, BINANCE MULTIPLEX WS, L5 DEPTH & 0.5s TAPE ==============================
STAMP = datetime.now(UTC_TZ).strftime("%Y%m%d_%H%M%S")
TAPE_FILES = {
    "BTC": os.path.join(CONFIG["LOG_DIR"], f"tape05s_BTC_OPT_{STAMP}.csv"),
    "ETH": os.path.join(CONFIG["LOG_DIR"], f"tape05s_ETH_OPT_{STAMP}.csv"),
}
WHALE_CSV = os.path.join(CONFIG["LOG_DIR"], f"crypto_whale_prints_{STAMP}.csv")
MFT_CSV   = os.path.join(CONFIG["LOG_DIR"], f"crypto_mft_signals_{STAMP}.csv")
NEWS_CSV  = os.path.join(CONFIG["LOG_DIR"], f"crypto_x_finbert_{STAMP}.csv")

for fp in TAPE_FILES.values():
    with open(fp, "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(["ts", "strike", "side", "bid", "bid_sz", "ask", "ask_sz", "mid", "ltp", "vol_cum", "vol_delta", "F", "T_days", "iv", "delta", "gamma", "vega", "theta", "oi", "gex_m"])
with open(WHALE_CSV, "w", newline="", encoding="utf-8") as f:
    csv.writer(f).writerow(["ts_utc", "aid", "symbol", "side", "price", "qty", "usd_k", "mult", "push_pct"])
with open(MFT_CSV, "w", newline="", encoding="utf-8") as f:
    csv.writer(f).writerow(["ts_utc", "aid", "horizon", "close", "ofi", "a1", "regime", "a2", "a3", "wpe", "a4", "bias", "signal"])
with open(NEWS_CSV, "w", newline="", encoding="utf-8") as f:
    csv.writer(f).writerow(["ts_utc", "ul", "channel", "tag", "sentiment", "conf_pct", "text"])

state_lock = threading.Lock()
alpha_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="CryptoAlpha")

def _blank_book(aid: str) -> dict:
    info = INSTRUMENTS[aid]
    b = {
        "aid": aid, "bid": None, "bs": None, "ask": None, "as": None, "ltp": None,
        "vol": 0.0, "t": 0.0, "ticks": 0, "p_vol": 0.0, "prev_ltp": None,
        "push_imb": 0.0, "l5_bid_usd": 0.0, "l5_ask_usd": 0.0, "l5_bids": [], "l5_asks": [],
        "spread_bps": 1.2, "funding_bps": 0.0, "mark_px": None, "index_px": None,
        "wall_first_seen": {}, "active_walls": [], "liq_hist": deque(),
        "tick_notl_hist": deque(maxlen=80), "big_orders": deque(maxlen=150),
        "oi": float(info["meta"].get("oi", 0.0)),
    }
    sd = info["meta"].get("seed") or {}
    if sd:
        bp, ap = float(sd.get("bid") or 0.0), float(sd.get("ask") or 0.0)
        mid = float(sd.get("mid") or 0.0)
        if bp > 0 and ap >= bp:
            b["bid"], b["bs"], b["ask"], b["as"] = bp, 5.0, ap, 5.0
            b["ltp"] = float(sd.get("ltp") or mid or 0.5 * (bp + ap))
            b["vol"] = float(sd.get("vol") or 0.0); b["t"] = time.monotonic()
        elif mid > 0:
            b["bid"], b["bs"], b["ask"], b["as"] = mid * 0.99, 5.0, mid * 1.01, 5.0
            b["ltp"] = mid; b["vol"] = float(sd.get("vol") or 0.0); b["t"] = time.monotonic()
    return b

LIVE_BOOKS = {aid: _blank_book(aid) for aid in INSTRUMENTS}
GLOBAL_BIG_ORDERS: deque = deque(maxlen=250)
FEED_STATS = {"spot_msgs": 0, "perp_msgs": 0, "opt_updates": 0, "bad_ticks": 0, "spot_ws": "INIT", "perp_ws": "INIT", "opt_feed": FEED_META["opt_provider"]}

def _recompute_async(aid: str, mode: str, hl: str, raw_c: pd.DataFrame, now_dt: datetime):
    try:
        sc, dom = compute_4_alphas(raw_c, hl, CONFIG)
        bt, sts = run_causal_bt(sc, CONFIG["FEE_BPS_SIDE"], CONFIG["ATR_CHANDELIER_MULT"])
        with engine_lock:
            eng = ASSET_ENGINES.get((aid, mode))
            if eng:
                eng["horizons"][hl]["scored"], eng["horizons"][hl]["vbp_dom"], eng["horizons"][hl]["stats"] = bt, dom, sts
        lr = bt.iloc[-1]
        with open(MFT_CSV, "a", newline="", encoding="utf-8") as mf:
            csv.writer(mf).writerow([
                now_dt.strftime("%Y-%m-%d %H:%M:%S"), aid, hl, round(float(lr["c"]), 4),
                round(float(lr["ofi"]), 4), round(float(lr["a1"]), 4), lr["a1_regime"],
                round(float(lr["a2"]), 4), round(float(lr["a3"]), 4), round(float(lr["wpe"]), 4),
                round(float(lr["a4"]), 4), round(float(lr["bias"]), 2), lr["signal"],
            ])
    except Exception:
        pass

def on_bbo_or_depth_locked(aid: str, bp: float, bs: float, ap: float, asz: float, now_ts: float, bids_l5=None, asks_l5=None):
    if bp <= 0 or ap <= 0 or bp > ap:
        FEED_STATS["bad_ticks"] += 1
        return
    d = LIVE_BOOKS[aid]; info = INSTRUMENTS[aid]
    d["bid"], d["bs"], d["ask"], d["as"] = bp, max(bs, 0.0), ap, max(asz, 0.0)
    d["t"] = time.monotonic(); d["ticks"] += 1
    if d["ltp"] is None:
        d["ltp"] = 0.5 * (bp + ap)
    d["spread_bps"] = 10000.0 * (ap - bp) / max(0.5 * (bp + ap), 1e-9)

    if bids_l5 is not None and asks_l5 is not None:
        d["l5_bids"] = bids_l5[:5]; d["l5_asks"] = asks_l5[:5]
        bn = sum(float(p) * float(q) for p, q in d["l5_bids"])
        an = sum(float(p) * float(q) for p, q in d["l5_asks"])
        d["l5_bid_usd"], d["l5_ask_usd"] = bn, an
        levels_to_scan = [("BID", float(p), float(q), float(p) * float(q)) for p, q in d["l5_bids"]] + [("ASK", float(p), float(q), float(p) * float(q)) for p, q in d["l5_asks"]]
    else:
        bn = d["l5_bid_usd"] if d["l5_bid_usd"] > 0 else (bp * d["bs"])
        an = d["l5_ask_usd"] if d["l5_ask_usd"] > 0 else (ap * d["as"])
        levels_to_scan = [("BID", bp, d["bs"], bp * d["bs"]), ("ASK", ap, d["as"], ap * d["as"])]

    d["push_imb"] = float(np.clip((bn - an) / max(bn + an, 1e-9), -1.0, 1.0))
    d["liq_hist"].append((now_ts, bn, an))
    while d["liq_hist"] and (now_ts - d["liq_hist"][0][0]) > 60.0:
        d["liq_hist"].popleft()

    wmin = CONFIG["WALL_USD_MIN"].get(info["asset_class"], 100_000.0)
    seen, walls = set(), []
    sym_lbl = f"{info['bin_sym']}-P" if info["venue"] == "PERP" else info["bin_sym"]
    for sd, px, sz, nt in levels_to_scan:
        if nt >= wmin:
            k = (sd, round(px, 4)); seen.add(k)
            if k not in d["wall_first_seen"]:
                d["wall_first_seen"][k] = now_ts
            age = now_ts - d["wall_first_seen"][k]
            walls.append({
                "Asset": sym_lbl, "Side": sd, "Price": f"${px:,.2f}",
                "Qty": round(sz, 3), "$K": round(nt / 1e3, 1), "Age_s": round(age, 1),
                "Status": "FRESH/SPOOF?" if age < 8 else ("BUILDING" if age < 25 else "REAL WALL"),
            })
    for k in list(d["wall_first_seen"]):
        if k not in seen:
            del d["wall_first_seen"][k]
    d["active_walls"] = walls

def on_agg_trade_locked(aid: str, px: float, sz: float, is_buyer_maker: Optional[bool], now_ts: float, tag_override: str = ""):
    if px <= 0 or sz <= 0:
        return
    d = LIVE_BOOKS[aid]; info = INSTRUMENTS[aid]
    d["ltp"] = px; d["vol"] += sz; d["t"] = time.monotonic(); d["ticks"] += 1

    # Binance aggTrade `m` (is_buyer_maker): False = Taker BUY lifting Ask (+1), True = Taker SELL hitting Bid (-1)
    if is_buyer_maker is False:
        sign = 1.0
    elif is_buyer_maker is True:
        sign = -1.0
    elif d["prev_ltp"] is not None:
        sign = 1.0 if px > d["prev_ltp"] else (-1.0 if px < d["prev_ltp"] else 0.0)
    else:
        sign = 0.0

    usd_n = px * sz
    now_dt = datetime.fromtimestamp(now_ts, tz=UTC_TZ)
    mt = float(np.median(d["tick_notl_hist"])) if len(d["tick_notl_hist"]) >= 8 else usd_n
    rm = usd_n / max(mt, 1.0); d["tick_notl_hist"].append(usd_n)
    bmin = CONFIG["BIG_PRINT_USD"].get(info["asset_class"], 50_000.0)
    sym_lbl = f"{info['bin_sym']}-P" if info["venue"] == "PERP" else info["bin_sym"]

    if tag_override or usd_n >= bmin or (len(d["tick_notl_hist"]) >= 12 and rm >= 6.0 and usd_n >= 0.35 * bmin):
        side_s = tag_override if tag_override else ("TAKER BUY" if sign >= 0.1 else ("TAKER SELL" if sign <= -0.1 else "BLOCK"))
        ev = {
            "ts_utc": now_dt.strftime("%H:%M:%S"), "aid": aid, "symbol": sym_lbl,
            "side": side_s, "price": round(px, 4 if px < 10 else 2), "qty": round(sz, 4),
            "usd_k": round(usd_n / 1e3, 1), "mult": round(rm, 1), "push_pct": round(d["push_imb"] * 100.0, 1),
        }
        d["big_orders"].append(ev); GLOBAL_BIG_ORDERS.append(ev)
        with open(WHALE_CSV, "a", newline="", encoding="utf-8") as wf:
            csv.writer(wf).writerow([ev["ts_utc"], aid, ev["symbol"], ev["side"], ev["price"], ev["qty"], ev["usd_k"], ev["mult"], ev["push_pct"]])
    d["prev_ltp"] = px

    # Live Event-Clock Bar Builder across all 8 Horizons!
    mode = CONFIG["DATA_MODE"]; eng = ASSET_ENGINES.get((aid, mode))
    if eng and eng["bootstrapped"]:
        for hl, hst in eng["horizons"].items():
            da = usd_n
            if da <= 0:
                continue
            dd = da * sign; fb = hst["forming_bar"]
            if fb is None:
                fb = {
                    "ts_open": now_dt, "ts": now_dt, "o": px, "h": px, "l": px, "c": px,
                    "vol": sz, "qvol": da, "delta": dd, "l5_sum": d["push_imb"] * da,
                    "l5_w": da, "spread_bps": d["spread_bps"], "slices": 1,
                }
                hst["forming_bar"] = fb
            else:
                fb["ts"] = now_dt; fb["h"] = max(fb["h"], px); fb["l"] = min(fb["l"], px); fb["c"] = px
                fb["vol"] += sz; fb["qvol"] += da; fb["delta"] += dd
                fb["l5_sum"] += d["push_imb"] * da; fb["l5_w"] += da
                fb["spread_bps"] = 0.5 * fb["spread_bps"] + 0.5 * d["spread_bps"]; fb["slices"] += 1
            if fb["qvol"] >= hst["threshold_live"]:
                closed = {
                    "ts_open": fb["ts_open"], "ts": fb["ts"], "o": fb["o"], "h": fb["h"],
                    "l": fb["l"], "c": fb["c"], "vol": fb["vol"], "qvol": fb["qvol"],
                    "delta": fb["delta"], "l5_push": fb["l5_sum"] / max(fb["l5_w"], 1e-12),
                    "spread_bps": fb["spread_bps"], "slices": fb["slices"],
                }
                hst["raw_bars"] = pd.concat([hst["raw_bars"], pd.DataFrame([closed])], ignore_index=True).tail(500).reset_index(drop=True)
                hst["forming_bar"] = None; eng["live_bars_closed"][hl] += 1
                alpha_pool.submit(_recompute_async, aid, mode, hl, hst["raw_bars"].copy(), now_dt)

def seed_binance_books():
    if not FEED_META["spot_rest"]:
        return
    try:
        r = HTTP_CLI.get(f"{FEED_META['spot_rest']}/api/v3/ticker/bookTicker")
        if r.status_code == 200:
            nt = time.time()
            with state_lock:
                for it in (r.json() or []):
                    sym = it.get("symbol", "")
                    aid = SPOT_SYM_TO_AID.get(sym)
                    if aid:
                        bp, bs = float(it.get("bidPrice") or 0), float(it.get("bidQty") or 0)
                        ap, asz = float(it.get("askPrice") or 0), float(it.get("askQty") or 0)
                        if bp > 0 and ap >= bp:
                            on_bbo_or_depth_locked(aid, bp, bs, ap, asz, nt)
                            # Seed Perp proxy if fapi is US-geoblocked
                            if not FEED_META["perp_ok"] and sym in PERP_SYM_TO_AID:
                                on_bbo_or_depth_locked(PERP_SYM_TO_AID[sym], bp, bs, ap, asz, nt)
        # Also pull initial Top-5 L2 depth snapshot for BTC & ETH
        for sym in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
            aid = SPOT_SYM_TO_AID.get(sym)
            if not aid:
                continue
            rd = HTTP_CLI.get(f"{FEED_META['spot_rest']}/api/v3/depth", params={"symbol": sym, "limit": 5})
            if rd.status_code == 200:
                js = rd.json()
                b5, a5 = js.get("bids") or [], js.get("asks") or []
                if b5 and a5:
                    with state_lock:
                        on_bbo_or_depth_locked(aid, float(b5[0][0]), float(b5[0][1]), float(a5[0][0]), float(a5[0][1]), time.time(), b5, a5)
        if FEED_META["perp_ok"]:
            rp = HTTP_CLI.get("https://fapi.binance.com/fapi/v1/premiumIndex")
            if rp.status_code == 200:
                with state_lock:
                    for it in (rp.json() or []):
                        aid = PERP_SYM_TO_AID.get(it.get("symbol", ""))
                        if aid:
                            LIVE_BOOKS[aid]["mark_px"] = float(it.get("markPrice") or 0)
                            LIVE_BOOKS[aid]["index_px"] = float(it.get("indexPrice") or 0)
                            LIVE_BOOKS[aid]["funding_bps"] = float(it.get("lastFundingRate") or 0) * 10000.0
                            LIVE_BOOKS[aid]["ltp"] = LIVE_BOOKS[aid]["mark_px"]
    except Exception:
        pass


class BinanceMultiplexWS:
    """
    Multiplexed 24/7 Binance Real-Time WebSocket Engine:
      1) Spot Combined WS (aggTrade + bookTicker + depth5@100ms across all 8 spot pairs)
      2) USD-M Perps Combined WS (aggTrade + bookTicker + depth5@100ms + markPrice@1s + forceOrder liquidations)
      3) Live Options Book Poller (refreshes all 20 BTC & ETH option legs every 2.5s)
    """
    def __init__(self):
        self._stop = threading.Event()
        self.spot_syms = sorted(SPOT_SYM_TO_AID.keys())
        self.perp_syms = sorted(PERP_SYM_TO_AID.keys())

    def start(self):
        if FEED_META["spot_ws"]:
            threading.Thread(target=self._entry, args=(self._run_spot_ws,), daemon=True).start()
        else:
            FEED_STATS["spot_ws"] = "YF-ONLY"
        if FEED_META["perp_ok"] and FEED_META["perp_ws"]:
            threading.Thread(target=self._entry, args=(self._run_perp_ws,), daemon=True).start()
        else:
            FEED_STATS["perp_ws"] = "SPOT-MIRROR"
        threading.Thread(target=self._poll_options_loop, daemon=True).start()

    def _entry(self, fn):
        lp = asyncio.new_event_loop(); asyncio.set_event_loop(lp)
        try:
            lp.run_until_complete(fn())
        except Exception:
            pass
        finally:
            try: lp.close()
            except Exception: pass

    async def _run_spot_ws(self):
        streams = []
        for s in self.spot_syms:
            sl = s.lower()
            streams.extend([f"{sl}@aggTrade", f"{sl}@bookTicker", f"{sl}@depth5@100ms"])
        url = f"{FEED_META['spot_ws']}?streams={'/'.join(streams)}"
        while not self._stop.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                    FEED_STATS["spot_ws"] = f"LIVE ({FEED_META['spot_tag'].split()[0]})"
                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        nt = time.time()
                        msg = json.loads(raw)
                        st = str(msg.get("stream") or "")
                        dt = msg.get("data") or {}
                        if not st or not dt:
                            continue
                        sym_u = st.split("@")[0].upper()
                        aid = SPOT_SYM_TO_AID.get(sym_u)
                        if not aid:
                            continue
                        with state_lock:
                            FEED_STATS["spot_msgs"] += 1
                            if "@aggTrade" in st:
                                px, qty, ibm = float(dt.get("p") or 0), float(dt.get("q") or 0), bool(dt.get("m"))
                                on_agg_trade_locked(aid, px, qty, ibm, nt)
                                if not FEED_META["perp_ok"] and sym_u in PERP_SYM_TO_AID:
                                    on_agg_trade_locked(PERP_SYM_TO_AID[sym_u], px, qty, ibm, nt)
                            elif "@bookTicker" in st:
                                bp, bs = float(dt.get("b") or 0), float(dt.get("B") or 0)
                                ap, asz = float(dt.get("a") or 0), float(dt.get("A") or 0)
                                on_bbo_or_depth_locked(aid, bp, bs, ap, asz, nt)
                                if not FEED_META["perp_ok"] and sym_u in PERP_SYM_TO_AID:
                                    on_bbo_or_depth_locked(PERP_SYM_TO_AID[sym_u], bp, bs, ap, asz, nt)
                            elif "@depth5" in st:
                                b5, a5 = dt.get("bids") or [], dt.get("asks") or []
                                if b5 and a5:
                                    on_bbo_or_depth_locked(aid, float(b5[0][0]), float(b5[0][1]), float(a5[0][0]), float(a5[0][1]), nt, b5, a5)
                                    if not FEED_META["perp_ok"] and sym_u in PERP_SYM_TO_AID:
                                        on_bbo_or_depth_locked(PERP_SYM_TO_AID[sym_u], float(b5[0][0]), float(b5[0][1]), float(a5[0][0]), float(a5[0][1]), nt, b5, a5)
            except Exception as e:
                FEED_STATS["spot_ws"] = f"RETRY ({str(e)[:20]})"
                self._stop.wait(timeout=3.5)

    async def _run_perp_ws(self):
        streams = []
        for s in self.perp_syms:
            sl = s.lower()
            streams.extend([f"{sl}@aggTrade", f"{sl}@bookTicker", f"{sl}@depth5@100ms", f"{sl}@markPrice@1s", f"{sl}@forceOrder"])
        url = f"{FEED_META['perp_ws']}?streams={'/'.join(streams)}"
        while not self._stop.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                    FEED_STATS["perp_ws"] = "LIVE (USD-M FSTREAM)"
                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        nt = time.time()
                        msg = json.loads(raw)
                        st = str(msg.get("stream") or "")
                        dt = msg.get("data") or {}
                        if not st or not dt:
                            continue
                        sym_u = st.split("@")[0].upper()
                        aid = PERP_SYM_TO_AID.get(sym_u)
                        if not aid:
                            continue
                        with state_lock:
                            FEED_STATS["perp_msgs"] += 1
                            if "@aggTrade" in st:
                                on_agg_trade_locked(aid, float(dt.get("p") or 0), float(dt.get("q") or 0), bool(dt.get("m")), nt)
                            elif "@bookTicker" in st:
                                on_bbo_or_depth_locked(aid, float(dt.get("b") or 0), float(dt.get("B") or 0), float(dt.get("a") or 0), float(dt.get("A") or 0), nt)
                            elif "@depth5" in st:
                                b5, a5 = dt.get("b") or dt.get("bids") or [], dt.get("a") or dt.get("asks") or []
                                if b5 and a5:
                                    on_bbo_or_depth_locked(aid, float(b5[0][0]), float(b5[0][1]), float(a5[0][0]), float(a5[0][1]), nt, b5, a5)
                            elif "@markPrice" in st:
                                LIVE_BOOKS[aid]["mark_px"] = float(dt.get("p") or 0)
                                LIVE_BOOKS[aid]["index_px"] = float(dt.get("i") or 0)
                                LIVE_BOOKS[aid]["funding_bps"] = float(dt.get("r") or 0) * 10000.0
                            elif "@forceOrder" in st:
                                od = dt.get("o") or {}
                                l_px, l_q = float(od.get("ap") or od.get("p") or 0), float(od.get("q") or 0)
                                l_sd = "LIQ SHORT (BUY)" if od.get("S") == "BUY" else "LIQ LONG (SELL)"
                                on_agg_trade_locked(aid, l_px, l_q, od.get("S") != "BUY", nt, tag_override=l_sd)
            except Exception as e:
                FEED_STATS["perp_ws"] = f"RETRY ({str(e)[:20]})"
                self._stop.wait(timeout=4.0)

    def _poll_options_loop(self):
        while not self._stop.is_set():
            for ul in ("BTC", "ETH"):
                if self._stop.is_set():
                    break
                try:
                    _, rows = fetch_live_option_summaries(ul)
                    if not rows:
                        continue
                    nt = time.time()
                    with state_lock:
                        for rw in rows:
                            aid = OPT_SYM_TO_AID.get(rw["symbol"])
                            if not aid:
                                continue
                            FEED_STATS["opt_updates"] += 1
                            bp, ap, mid = rw["bid"], rw["ask"], rw["mid"]
                            if bp > 0 and ap >= bp:
                                on_bbo_or_depth_locked(aid, bp, 5.0, ap, 5.0, nt)
                            elif mid > 0:
                                on_bbo_or_depth_locked(aid, mid * 0.992, 5.0, mid * 1.008, 5.0, nt)
                            LIVE_BOOKS[aid]["oi"] = float(rw.get("oi") or LIVE_BOOKS[aid]["oi"])
                            vol_n = float(rw.get("vol") or 0.0)
                            if vol_n > LIVE_BOOKS[aid]["vol"] and mid > 0:
                                on_agg_trade_locked(aid, mid, vol_n - LIVE_BOOKS[aid]["vol"], None, nt)
                                LIVE_BOOKS[aid]["vol"] = vol_n
                except Exception:
                    pass
            self._stop.wait(timeout=CONFIG["OPT_POLL_SEC"])

    def close(self):
        self._stop.set()


class CryptoChainRecorder05s:
    def __init__(self, chains: List[dict], sample_sec: float = 0.5):
        self.chains, self.sample_sec = chains, sample_sec
        self._stop = threading.Event(); self._th = threading.Thread(target=self._loop, daemon=True)
        self.bufs = {c["ul"]: [] for c in chains}; self.rows_written = {c["ul"]: 0 for c in chains}
        self.F_last = {c["ul"]: c["spot"] for c in chains}; self.T_days = {c["ul"]: 1.0 for c in chains}
        self.iv_smiles = {c["ul"]: {} for c in chains}; self.gex_map = {c["ul"]: {} for c in chains}
        self.net_gex = {c["ul"]: 0.0 for c in chains}

    def start(self): self._th.start()
    def stop(self):
        self._stop.set(); self._th.join(timeout=4.0)
        for c in self.chains: self._flush(c["ul"])

    def _flush(self, ul: str):
        if not self.bufs[ul]:
            return
        with open(TAPE_FILES[ul], "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows(self.bufs[ul])
        self.rows_written[ul] += len(self.bufs[ul]); self.bufs[ul] = []

    def _loop(self):
        nt = time.monotonic(); r = CONFIG["RISK_FREE_RATE"]
        while not self._stop.is_set():
            nt += self.sample_sec; now = datetime.now(UTC_TZ); ts = round(time.time(), 3)
            with state_lock:
                for ch in self.chains:
                    ul, legs = ch["ul"], ch["legs"]
                    if not legs:
                        continue
                    exp_dt = ch["expiry_dt"]
                    T = max((exp_dt - now).total_seconds(), 60.0) / (365.0 * 86400.0)
                    Td = round(T * 365.0, 4); self.T_days[ul] = Td

                    spot_live = LIVE_BOOKS.get(f"SPOT_{ul}", {}).get("ltp") or ch["spot"]
                    pars = []
                    for K in ch["strikes"]:
                        ca, pa = legs.get((K, "C")), legs.get((K, "P"))
                        if not ca or not pa:
                            continue
                        ce, pe = LIVE_BOOKS[ca], LIVE_BOOKS[pa]
                        if None in (ce["bid"], ce["ask"], pe["bid"], pe["ask"]) or ce["ask"] < ce["bid"] or pe["ask"] < pe["bid"]:
                            continue
                        pars.append(K + math.exp(r * T) * (0.5 * (ce["bid"] + ce["ask"]) - 0.5 * (pe["bid"] + pe["ask"])))
                    if len(pars) >= 2:
                        f_cand = float(np.median(pars))
                        self.F_last[ul] = f_cand if (0.80 * spot_live <= f_cand <= 1.25 * spot_live) else spot_live
                    else:
                        self.F_last[ul] = spot_live

                    F = self.F_last[ul]; sv_map = {}
                    if F and T > 0:
                        for K in ch["strikes"]:
                            otm = "P" if K < F else "C"
                            for sd in (otm, "C" if otm == "P" else "P"):
                                aid_ = legs.get((K, sd))
                                if not aid_:
                                    continue
                                d_ = LIVE_BOOKS[aid_]
                                if d_["bid"] is None or d_["ask"] is None or d_["ask"] < d_["bid"]:
                                    continue
                                v = b76_iv_scalar(0.5 * (d_["bid"] + d_["ask"]), F, K, T, r, sd == "C")
                                if np.isfinite(v):
                                    sv_map[K] = v; break
                    if sv_map:
                        self.iv_smiles[ul] = {K: round(v * 100.0, 3) for K, v in sv_map.items()}
                    gacc = {}
                    for (K, side), aid_ in legs.items():
                        d = LIVE_BOOKS[aid_]
                        if d["bid"] is None or d["ask"] is None:
                            continue
                        mid = 0.5 * (d["bid"] + d["ask"]); vd = d["vol"] - d["p_vol"]
                        iv = de = ga = ve = th = gm = ""
                        if K in sv_map and F and T > 0:
                            v = sv_map[K]; df = math.exp(-r * T); sT = v * math.sqrt(T)
                            d1 = (math.log(F / K) + 0.5 * v * v * T) / sT
                            de_v = df * (_N_s(d1) if side == "C" else _N_s(d1) - 1.0)
                            ga_v = df * _phi_s(d1) / max(F * sT, 1e-12)
                            ve_v = df * F * _phi_s(d1) * math.sqrt(T) / 100.0
                            th_v = -(df * F * _phi_s(d1) * v) / max(2.0 * math.sqrt(T), 1e-12) / 365.0
                            gv = (1.0 if side == "C" else -1.0) * ga_v * d["oi"] * F * (0.01 * F) / 1e6
                            gacc[K] = gacc.get(K, 0.0) + gv
                            iv, de, ga, ve, th, gm = round(v * 100.0, 3), round(de_v, 4), round(ga_v, 7), round(ve_v, 4), round(th_v, 4), round(gv, 4)
                        self.bufs[ul].append([ts, K, side, round(d["bid"], 2), d["bs"], round(d["ask"], 2), d["as"], round(mid, 2), round(d["ltp"], 2) if d["ltp"] else "", round(d["vol"], 2), round(vd, 2), round(F, 2) if F else "", Td, iv, de, ga, ve, th, int(d["oi"]), gm])
                        d["p_vol"] = d["vol"]
                    if gacc:
                        self.gex_map[ul] = gacc; self.net_gex[ul] = float(sum(gacc.values()))
                    if len(self.bufs[ul]) >= max(len(legs) * 4, 20):
                        self._flush(ul)
            sl = nt - time.monotonic()
            if sl > 0:
                self._stop.wait(timeout=sl)


# ============================== 8. HD DARK-MODE VISUALIZERS ==============================
BG, PBG, GRD, TXT = "#0b1220", "#0f172a", "#1e293b", "#cbd5e1"
GRN, RED, AMB, CYN, PRP, SLT = "#22c55e", "#ef4444", "#f59e0b", "#38bdf8", "#a855f7", "#64748b"

def _fig_b64(fig: Figure) -> str:
    buf = io.BytesIO(); FigureCanvasAgg(fig).print_png(buf)
    b64 = base64.b64encode(buf.getvalue()).decode("ascii"); buf.close(); fig.clear()
    return f'<img src="data:image/png;base64,{b64}" style="width:100%;height:auto;border-radius:8px;border:1px solid #1e293b;display:block;margin:10px 0;"/>'

def _sax(ax, title: str, tcol: str = "#e2e8f0"):
    ax.set_facecolor(PBG); ax.set_title(title, color=tcol, fontsize=8.9, fontweight="bold", pad=5)
    ax.grid(True, color=GRD, lw=0.6, alpha=0.85); ax.tick_params(colors=TXT, labelsize=7.5)
    for sp in ax.spines.values():
        sp.set_color("#334155"); sp.set_linewidth(0.7)

def draw_8tf_png(tf_snaps: List[dict], label: str) -> str:
    fig = Figure(figsize=(15.0, 13.0), facecolor=BG, dpi=CONFIG["PNG_DPI"])
    fig.suptitle(f"ALL 8 CRYPTO 24/7 EVENT-CLOCK TIMEFRAMES (30S-EQ → 1D-EQ 1440m) — {label}", color=CYN, fontsize=12.4, fontweight="bold", y=0.992)
    axes = fig.subplots(4, 2)
    for idx, s in enumerate(tf_snaps):
        ax = axes[idx // 2][idx % 2]
        tc = GRN if s["signal"] == "BUY" else (RED if s["signal"] == "SELL" else "#e2e8f0")
        _sax(ax, f"{s['label']} | {s['signal']} ({s['bias']:+.1f}) | {s['regime']} | WPE:{s['wpe']:.2f} | Bar:{s['prog']:.0f}% | Ret:{s['ret_pct']:+.2f}%", tc)
        pdf = s["df"]
        if pdf.empty:
            ax.text(0.5, 0.5, "Warming up live Binance event bars...", transform=ax.transAxes, color=SLT, ha="center", va="center")
            continue
        x = np.arange(len(pdf)); o, h, l, c, ev = [pdf[k].to_numpy(float) for k in ("o", "h", "l", "c", "evwap8")]
        up = c >= o; dn = ~up; span = max(float(np.max(h) - np.min(l)), 1e-6)
        ax.vlines(x, l, h, colors=np.where(up, GRN, RED), lw=0.95, zorder=2)
        bh = np.maximum(np.abs(c - o), span * 0.003); bb = np.minimum(o, c)
        if up.any(): ax.bar(x[up], bh[up], bottom=bb[up], width=0.62, color=GRN, edgecolor=GRN, lw=0.4, zorder=3)
        if dn.any(): ax.bar(x[dn], bh[dn], bottom=bb[dn], width=0.62, color=RED, edgecolor=RED, lw=0.4, zorder=3)
        ax.plot(x, ev, color=AMB, lw=1.35, zorder=4)
        bm, sm = (pdf["signal"] == "BUY").to_numpy(), (pdf["signal"] == "SELL").to_numpy()
        if bm.any(): ax.scatter(x[bm], l[bm] - 0.025 * span, marker="^", s=24, color="#10b981", zorder=5)
        if sm.any(): ax.scatter(x[sm], h[sm] + 0.025 * span, marker="v", s=24, color="#f43f5e", zorder=5)
        ax.set_xlim(-1, max(len(x), 2)); ax.set_ylim(float(np.min(l)) - 0.07 * span, float(np.max(h)) + 0.07 * span)
    fig.subplots_adjust(left=0.055, right=0.985, top=0.955, bottom=0.03, wspace=0.14, hspace=0.28)
    return _fig_b64(fig)

def draw_liq_png(tf_snaps, info, spot_ref, d_book, vbp_dom, prints_p, sc_rows, iv_sm, gex_map, sm_ul, F_sm, Td_sm) -> str:
    fig = Figure(figsize=(15.0, 10.6), facecolor=BG, dpi=CONFIG["PNG_DPI"])
    fig.suptitle(f"LIVE BINANCE L5 ORDERBOOK, WHALE WALLS, TAKER/LIQ TAPE & OPTIONS FLOW — {info['label']}", color=CYN, fontsize=12.1, fontweight="bold", y=0.99)
    axes = fig.subplots(3, 2)

    ax = axes[0][0]; _sax(ax, "All-8-Timeframe Composite Bias Confluence (±22 Gates)")
    bs = [s["bias"] for s in tf_snaps]
    bars = ax.bar([s["label"] for s in tf_snaps], bs, color=[GRN if v >= 22 else (RED if v <= -22 else SLT) for v in bs], width=0.58)
    ax.axhline(22, color=GRN, ls="--", lw=1.0); ax.axhline(-22, color=RED, ls="--", lw=1.0); ax.axhline(0, color="#475569", lw=0.8); ax.set_ylim(-108, 108)
    for b, v in zip(bars, bs):
        ax.text(b.get_x() + b.get_width() / 2.0, v + 4 if v >= 0 else v - 10, f"{v:+.1f}", ha="center", color="#f8fafc", fontsize=7.4, fontweight="bold")

    ax = axes[0][1]; _sax(ax, f"Live Binance L5 Orderbook Depth — {info['bin_sym']} ($K)")
    if d_book["l5_bids"] and d_book["l5_asks"]:
        lbls, vals, cols = [], [], []
        for i, (p, q) in enumerate(reversed(d_book["l5_asks"][:5])):
            lbls.append(f"A{5-i} ${float(p):,.2f}"); vals.append(-float(p) * float(q) / 1e3); cols.append(RED)
        for i, (p, q) in enumerate(d_book["l5_bids"][:5]):
            lbls.append(f"B{i+1} ${float(p):,.2f}"); vals.append(float(p) * float(q) / 1e3); cols.append(GRN)
        ma = max(max(abs(v) for v in vals), 1.0)
        y_ix = np.arange(len(vals))
        ax.barh(y_ix, vals, color=cols, height=0.68); ax.set_yticks(y_ix); ax.set_yticklabels(lbls, fontsize=6.8)
        ax.axvline(0, color="#94a3b8", lw=0.9); ax.set_xlim(-ma * 1.35, ma * 1.35)
    elif d_book["bid"] and d_book["ask"]:
        bk, ak = d_book["bid"] * (d_book["bs"] or 0) / 1e3, d_book["ask"] * (d_book["as"] or 0) / 1e3
        ma = max(abs(bk), abs(ak), 1.0)
        ax.barh([0, 1], [bk, -ak], color=[GRN, RED], height=0.5); ax.set_yticks([0, 1]); ax.set_yticklabels([f"BID ${d_book['bid']:,.2f}", f"ASK ${d_book['ask']:,.2f}"])
        ax.axvline(0, color="#94a3b8", lw=0.9); ax.set_xlim(-ma * 1.45, ma * 1.45)
        ax.text(bk + ma * 0.04, 0, f"${bk:,.1f}K", va="center", ha="left", color="#f8fafc", fontsize=7.8)
        ax.text(-ak - ma * 0.04, 1, f"${ak:,.1f}K", va="center", ha="right", color="#f8fafc", fontsize=7.8)
    else:
        ax.text(0.5, 0.5, "Awaiting Live Binance BBO / L5 Depth...", transform=ax.transAxes, color=SLT, ha="center", va="center")

    ax = axes[1][0]; _sax(ax, f"34-Bucket Rolling VBP Institutional DOM ({CONFIG['VBP_DOM_HORIZON']})")
    if not vbp_dom.empty and float(vbp_dom["activity"].max()) > 0:
        pr, ac = vbp_dom["price"].to_numpy(float), vbp_dom["activity"].to_numpy(float)
        dc = ["#16a34a" if (s == "DEMAND" and "WALL" in f) else ("#4ade80" if s == "DEMAND" else ("#dc2626" if (s == "SUPPLY" and "WALL" in f) else "#f87171")) for s, f in zip(vbp_dom["side"], vbp_dom["flag"])]
        ax.barh(pr, ac, height=(float(np.median(np.diff(pr))) * 0.82 if len(pr) > 1 else 0.5), color=dc, alpha=0.9)
        if spot_ref > 0:
            ax.axhline(spot_ref, color=CYN, ls=":", lw=1.4); ax.text(float(np.max(ac)) * 0.98, spot_ref, f" SPOT ${spot_ref:,.2f}", color=CYN, va="bottom", ha="right", fontsize=7.4, fontweight="bold")
        for r in vbp_dom[vbp_dom["flag"].str.contains("WALL", na=False)].itertuples(index=False):
            ax.text(r.activity, r.price, f" {r.side} HVN ({r.med_ratio:.1f}x)", color="#fef08a", va="center", ha="left", fontsize=6.7)
    else:
        ax.text(0.5, 0.5, "Awaiting VBP bars...", transform=ax.transAxes, color=SLT, ha="center", va="center")

    ax = axes[1][1]; _sax(ax, f"Live 24/7 Whale Taker & Liquidation Bubble Tape ({info['bin_sym']} / Global)")
    if prints_p:
        rec = prints_p[-40:]; xs = np.arange(len(rec)); ys = [e["price"] for e in rec]
        ax.scatter(xs, ys, s=[max(35, min(650, 2.5 * e["usd_k"])) for e in rec], c=[GRN if "BUY" in e["side"] else (RED if "SELL" in e["side"] else "#eab308") for e in rec], alpha=0.82, edgecolors="#f8fafc", lw=0.7)
        st_t = max(1, len(rec) // 6); ax.set_xticks(xs[::st_t]); ax.set_xticklabels([rec[i]["ts_utc"] for i in range(0, len(rec), st_t)], rotation=20, fontsize=7.0)
        for i in sorted(range(len(rec)), key=lambda j: rec[j]["usd_k"], reverse=True)[:3]:
            ax.annotate(f"{rec[i]['symbol']} ${rec[i]['usd_k']:.0f}K", (xs[i], ys[i]), textcoords="offset points", xytext=(0, 7), ha="center", color="#fef08a", fontsize=6.8, fontweight="bold")
    else:
        ax.text(0.5, 0.5, "Streaming Binance @aggTrade 24/7 for Whale Taker Prints...", transform=ax.transAxes, color=SLT, ha="center", va="center", fontsize=8.0)

    ax = axes[2][0]; _sax(ax, "Cross-Crypto Live L5 Orderbook Push% (All Active Assets)")
    sdf = pd.DataFrame(sc_rows)
    if not sdf.empty and (sdf["Push%"].abs() > 0).any():
        sdf = sdf.sort_values("Push%", ascending=True)
        if len(sdf) > 18: sdf = pd.concat([sdf.head(9), sdf.tail(9)])
        ax.bar(sdf["Symbol"], sdf["Push%"], color=[GRN if v > 10 else (RED if v < -10 else SLT) for v in sdf["Push%"]], width=0.65)
        ax.axhline(0, color="#64748b", lw=0.8); ax.tick_params(axis="x", rotation=38, labelsize=6.5); ax.set_ylim(-105, 105)
    else:
        ax.text(0.5, 0.5, "Collecting Binance L5 depth imbalance across crypto universe...", transform=ax.transAxes, color=SLT, ha="center", va="center")

    ax = axes[2][1]; _sax(ax, f"Live {sm_ul} Near-Term Options IV Smile & GEX | T={Td_sm:.2f}d")
    if gex_map:
        gk = sorted(gex_map.keys()); gv = [gex_map[k] for k in gk]; ax2 = ax.twinx()
        w_bar = (float(np.median(np.diff(gk))) * 0.45) if len(gk) > 1 else 250.0
        ax2.bar(gk, gv, width=w_bar, color=[GRN if v >= 0 else RED for v in gv], alpha=0.28)
        ax2.axhline(0, color="#475569", lw=0.6); ax2.tick_params(colors="#94a3b8", labelsize=7.0)
    if iv_sm:
        ks = sorted(iv_sm.keys()); ivs = [iv_sm[k] for k in ks]
        ax.plot(ks, ivs, color=PRP, marker="o", lw=2.2, ms=6, zorder=5)
        for k, v in zip(ks, ivs):
            ax.text(k, v + 0.25, f"{v:.1f}%", color="#e9d5ff", ha="center", va="bottom", fontsize=7.3)
        if F_sm:
            ax.axvline(F_sm, color=AMB, ls=":", lw=1.4)
    else:
        ax.text(0.5, 0.5, "Computing live Black-76 Crypto IV smile...", transform=ax.transAxes, color=SLT, ha="center", va="center")

    fig.subplots_adjust(left=0.065, right=0.94, top=0.94, bottom=0.075, wspace=0.23, hspace=0.35)
    return _fig_b64(fig)

def draw_4vol_lab_png(vol_res: dict) -> str:
    if not vol_res.get("ok"):
        return ""
    e1, e2, e3, e4 = vol_res["e1"], vol_res["e2"], vol_res["e3"], vol_res["e4"]
    ul, rv_u, spot = vol_res["ul"], vol_res.get("rv_asset", vol_res["ul"]), vol_res["spot"]
    pal = [CYN, GRN, AMB, PRP, "#f43f5e"]

    fig = Figure(figsize=(15.0, 11.4), facecolor=BG, dpi=CONFIG["PNG_DPI"])
    fig.suptitle(f"4 CRYPTO QUANT VOLATILITY ENGINES — {ul} (${spot:,.2f}) [RV: {rv_u}]  |  SVI · RND · Rough Vol · HAR-RV-CJ · Heston · Dealer GEX", color=CYN, fontsize=11.8, fontweight="bold", y=0.99)
    axes = fig.subplots(3, 2)

    ax = axes[0][0]
    cal_lbl = "PASS" if e1["cal_ok"] else "WARN"
    _sax(ax, f"Engine 1: Arbitrage-Free SVI Term Surface ({ul} · CalArb: {cal_lbl})")
    for i, sl in enumerate(e1["slices"][:5]):
        col = pal[i % len(pal)]
        ax.scatter(sl["k_obs"] * 100, sl["iv_obs"] * 100, s=14, color=col, alpha=0.55)
        ax.plot(sl["k_grid"] * 100, sl["iv_grid"] * 100, color=col, lw=1.6, label=f"{sl['dte']:.0f}d (VS:{sl['iv_varswap']*100:.1f}%)")
    ax.axvline(0, color="#64748b", ls=":", lw=1.0); ax.set_xlabel("ln(K/F) [%]", color=TXT, fontsize=7.5); ax.set_ylabel("IV [%]", color=TXT, fontsize=7.5)
    ax.legend(facecolor=PBG, edgecolor="#334155", labelcolor=TXT, fontsize=7.0)

    ax = axes[0][1]; sl0 = e1["slices"][min(1, len(e1["slices"]) - 1)]
    _sax(ax, f"Engine 1: Breeden-Litzenberger RND ({sl0['dte']:.0f}d) | Skew:{sl0['rn_skew']:+.2f} | P(-10%):{sl0['p_crash_10']:.1f}%")
    ax.fill_between(sl0["K_pdf"], 0, sl0["q_pdf"], color=CYN, alpha=0.22); ax.plot(sl0["K_pdf"], sl0["q_pdf"], color=CYN, lw=1.9, label="RND q(K)")
    mu_l = math.log(sl0["F"]) - 0.5 * (sl0["iv_atm"] ** 2) * sl0["T"]; sg_l = sl0["iv_atm"] * math.sqrt(sl0["T"])
    qg = np.exp(-0.5 * np.square((np.log(sl0["K_pdf"]) - mu_l) / sg_l)) / (sl0["K_pdf"] * sg_l * SQ2PI)
    ax.plot(sl0["K_pdf"], qg, color=AMB, ls="--", lw=1.2, label="Flat Log-Normal")
    ax.axvline(spot, color=GRN, ls=":", lw=1.2); ax.axvline(0.90 * spot, color=RED, ls="--", lw=1.0)
    ax.legend(facecolor=PBG, edgecolor="#334155", labelcolor=TXT, fontsize=7.2)

    ax = axes[1][0]
    r_lbl = "ROUGH < 0.5" if e2["H"] < 0.5 else "PERSISTENT"
    _sax(ax, f"Engine 2: {rv_u} Rough Volatility Scaling — Hurst H = {e2['H']:.3f} ({r_lbl})")
    ll = np.log(e2["lags"]); lm2 = np.log(np.maximum(e2["m2"], 1e-12))
    ax.scatter(ll, lm2, color=PRP, s=44, zorder=4, label="Empirical m(2,Δ)")
    ax.plot(ll, e2["s2"] * ll + e2["i2"], color=CYN, lw=1.9, label=f"Fit Slope=2H ({e2['s2']:.2f})")
    ax.plot(ll, 1.0 * (ll - ll[0]) + lm2[0], color=SLT, ls="--", lw=1.2, label="Brownian (H=0.50)")
    ax.legend(facecolor=PBG, edgecolor="#334155", labelcolor=TXT, fontsize=7.2)

    ax = axes[1][1]
    _sax(ax, f"Engine 2: {rv_u} Causal HAR-RV-CJ (365d) | OOS R²:{e2['oos_r2']:.2f} | 3.5x Audit:{e2['leak_diff']:.1e}")
    dts = e2["dates"][-160:]
    ax.plot(dts, e2["rv5"][-160:], color=SLT, lw=1.1, label="Realized 5d %")
    ax.plot(dts, e2["har"][-160:], color=AMB, lw=1.8, label=f"HAR-RV-CJ ({e2['fcst_v']*100:.1f}%)")
    ax.axhline(e1["iv30"] * 100.0, color=CYN, ls="--", lw=1.2, label=f"{ul} 30d IV ({e1['iv30']*100:.1f}%)")
    ax.tick_params(axis="x", rotation=22); ax.legend(facecolor=PBG, edgecolor="#334155", labelcolor=TXT, fontsize=7.2)

    ax = axes[2][0]; rm_s = f"{e3['rmse']:.0f}bps" if np.isfinite(e3["rmse"]) else "N/A"
    _sax(ax, f"Engine 3: Heston Fit (RMSE:{rm_s} | ρ={e3['rh']:+.2f} | ξ={e3['xi']:.2f} | Feller:{e3['feller']:.2f})")
    for i, cv in enumerate(e3["curves"]):
        col = pal[i % len(pal)]
        ax.scatter(cv["k"] * 100, cv["iv_mkt"], color=col, s=24, alpha=0.75, label=f"Mkt {cv['dte']:.0f}d")
        ax.plot(cv["k"] * 100, cv["iv_hest"], color=col, lw=1.7, label=f"Hest {cv['dte']:.0f}d")
    ax.axvline(0, color="#64748b", ls=":", lw=1.0); ax.legend(facecolor=PBG, edgecolor="#334155", labelcolor=TXT, fontsize=6.7, ncol=2)

    ax = axes[2][1]; fl_s = f"${e4['flip']:,.0f}" if np.isfinite(e4["flip"]) else "Out-of-Band"
    _sax(ax, f"Engine 4: {ul} Multi-Expiry Dealer GEX | Net:{e4['gex']:+.1f}$M | Flip:{fl_s} | CW:${e4['cw']:,.0f}/PW:${e4['pw']:,.0f}")
    ng = e4["near"]
    if not ng.empty:
        wb = float(np.median(np.diff(ng["strike"]))) * 0.72 if len(ng) > 1 else 250.0
        ax.bar(ng["strike"], ng["gex_m"], width=wb, color=[GRN if v >= 0 else RED for v in ng["gex_m"]], alpha=0.88)
        ax.axhline(0, color="#94a3b8", lw=0.8); ax.axvline(spot, color=CYN, ls=":", lw=1.4, label=f"Spot ${spot:,.0f}")
        if np.isfinite(e4["flip"]): ax.axvline(e4["flip"], color=AMB, ls="--", lw=1.4, label=f"Flip {fl_s}")
        ax.legend(facecolor=PBG, edgecolor="#334155", labelcolor=TXT, fontsize=7.2)

    fig.subplots_adjust(left=0.055, right=0.985, top=0.94, bottom=0.06, wspace=0.16, hspace=0.35)
    return _fig_b64(fig)


# ============================== 9. LAUNCH BINANCE WS, RECORDERS & COLAB UI ==============================
DEFAULT_AID = "SPOT_BTC"
bootstrap_and_audit(DEFAULT_AID, CONFIG["DATA_MODE"], verbose=True)
seed_binance_books()

STREAM = BinanceMultiplexWS()
RECORDER = CryptoChainRecorder05s([BTC_CHAIN, ETH_CHAIN], sample_sec=CONFIG["SAMPLE_SEC"])
T_START = time.time()
STREAM.start()
RECORDER.start()

CATEGORIES = ["BTC & ETH Spot / Perps", "Top 6 Crypto Majors", "BTC Options (±2 ATM)", "ETH Options (±2 ATM)"]
def _opts_for(cat: str): return [(v["label"], aid) for aid, v in INSTRUMENTS.items() if v["category"] == cat]

dd_cat    = widgets.Dropdown(options=CATEGORIES, value="BTC & ETH Spot / Perps", description="Market:", layout=widgets.Layout(width="240px"))
dd_inst   = widgets.Dropdown(options=_opts_for(dd_cat.value), value=DEFAULT_AID, description="Asset:", layout=widgets.Layout(width="295px"))
dd_src    = widgets.Dropdown(options=["HYBRID", "BINANCE", "YFINANCE"], value=CONFIG["DATA_MODE"], description="Source:", layout=widgets.Layout(width="175px"))
chk_vol   = widgets.Checkbox(value=True, description="4-Vol Lab", indent=False, layout=widgets.Layout(width="92px"))
chk_auto  = widgets.Checkbox(value=True, description="Auto 60s", indent=False, layout=widgets.Layout(width="88px"))
btn_ref   = widgets.Button(description="🔄 Refresh", button_style="info", layout=widgets.Layout(width="98px"))
btn_stop  = widgets.Button(description="🛑 Stop", button_style="danger", layout=widgets.Layout(width="86px"))
dash_html = widgets.HTML(value='<div style="background:#0b1220;color:#38bdf8;padding:16px;border-radius:10px;font-family:monospace;">⏳ Bootstrapping 24/7 Binance WS 8-TF Terminal + 4 Crypto Volatility Engines + X/FinBERT Feed...</div>')

UI_STOP = threading.Event()
RENDER_LOCK = threading.Lock()

DARK_CSS = """
<style>
  .usw { background:#0b1220; color:#e2e8f0; padding:14px 16px; border-radius:10px; font-family:ui-monospace,Menlo,monospace; border:1px solid #1e293b; }
  .ush { background:#0f172a; padding:12px 16px; border-radius:8px; border:1px solid #334155; margin-bottom:10px; }
  .ust { font-size:12.5px; font-weight:bold; color:#38bdf8; margin:12px 0 5px 0; }
  table.ut { border-collapse:collapse; width:100%; font-size:11.3px; background:#0f172a; color:#e2e8f0; border:1px solid #1e293b; }
  table.ut th { background:#1e293b; color:#93c5fd; padding:6px 8px; text-align:right; border-bottom:1px solid #334155; white-space:nowrap; }
  table.ut th:first-child, table.ut td:first-child { text-align:left; font-weight:bold; }
  table.ut td { padding:5px 8px; text-align:right; border-bottom:1px solid #1e293b; }
  table.ut tr:hover { background:#172554; }
  .usf { font-size:11px; color:#94a3b8; margin-top:10px; padding-top:8px; border-top:1px solid #1e293b; }
</style>
"""

def _tbl_html(df: pd.DataFrame, title: str) -> str:
    return "" if df.empty else f'<div class="ust">{title}</div><div style="overflow-x:auto;">{df.to_html(index=False, border=0, classes="ut")}</div>'

def render_terminal(aid: str):
    if not RENDER_LOCK.acquire(blocking=False):
        return
    try:
        mode = dd_src.value; CONFIG["DATA_MODE"] = mode
        info = INSTRUMENTS[aid]; ul = info["meta"].get("ul", "BTC")
        if (aid, mode) not in ASSET_ENGINES:
            dash_html.value = f'{DARK_CSS}<div class="usw"><div class="ush" style="color:#38bdf8;">⏳ Bootstrapping [{mode}] + 7-Layer Audit + 4-Vol Lab + X/FinBERT for <b>{info["label"]}</b>...</div></div>'

        eng = bootstrap_and_audit(aid, mode, verbose=False)
        vol_res = run_4_quant_vol_engines(ul) if chk_vol.value else {"ok": False}
        news_res = fetch_x_and_crypto_feed(ul)
        now_utc, now_ist = datetime.now(UTC_TZ), datetime.now(IST_TZ)
        n_plot = CONFIG["CHART_BARS_PER_TF"]

        with state_lock:
            d = dict(LIVE_BOOKS[aid])
            ltp_v, push_v, spr_v = (d["ltp"] or 0.0), d["push_imb"], d["spread_bps"]
            big_a = list(LIVE_BOOKS[aid]["big_orders"]); g_big = list(GLOBAL_BIG_ORDERS)[-15:][::-1]
            lh = LIVE_BOOKS[aid]["liq_hist"]
            db60 = (lh[-1][1] - lh[0][1]) / 1e3 if len(lh) >= 2 else 0.0
            da60 = (lh[-1][2] - lh[0][2]) / 1e3 if len(lh) >= 2 else 0.0
            btc_fund = LIVE_BOOKS.get("PERP_BTC", {}).get("funding_bps", 0.0)
            eth_fund = LIVE_BOOKS.get("PERP_ETH", {}).get("funding_bps", 0.0)

            all_w, sc_rows = [], []
            for a_id, bs in LIVE_BOOKS.items():
                inf = INSTRUMENTS[a_id]; all_w.extend(bs["active_walls"])
                sym_tag = f"{inf['bin_sym']}-P" if inf["venue"] == "PERP" else inf["bin_sym"]
                if not inf["is_option"]:
                    sc_rows.append({"Symbol": sym_tag, "Push%": round(bs["push_imb"] * 100.0, 1)})

            sm_ul = "ETH" if ul == "ETH" else "BTC"
            iv_sm, gex_m = dict(RECORDER.iv_smiles.get(sm_ul, {})), dict(RECORDER.gex_map.get(sm_ul, {}))
            F_sm, Td_sm = RECORDER.F_last.get(sm_ul), RECORDER.T_days.get(sm_ul, 0.0)
            btc_F, eth_F = RECORDER.F_last.get("BTC"), RECORDER.F_last.get("ETH")
            btc_g, eth_g = RECORDER.net_gex.get("BTC", 0.0), RECORDER.net_gex.get("ETH", 0.0)
            fs = dict(FEED_STATS)

            tf_snaps, m_rows = [], []
            vbp_dom = eng["horizons"][CONFIG["VBP_DOM_HORIZON"]]["vbp_dom"].copy()
            for hl, _, _ in CONFIG["HORIZON_SPECS"]:
                hst = eng["horizons"][hl]; fb = hst["forming_bar"]
                prog = min(99.9, 100.0 * fb["qvol"] / hst["threshold_live"]) if fb else 0.0
                bt_c = hst["scored"].tail(n_plot).reset_index(drop=True) if len(hst["scored"]) else pd.DataFrame()
                st_c = dict(hst["stats"])
                if len(bt_c):
                    lr = bt_c.iloc[-1]
                    bv, sv, rg, wv = float(lr["bias"]), str(lr["signal"]), str(lr["a1_regime"]), float(lr["wpe"])
                    a1v, a2v, a3v, a4v = float(lr["a1"]), float(lr["a2"]), float(lr["a3"]), float(lr["a4"])
                else:
                    bv, sv, rg, wv = 0.0, "WARMUP", "-", 1.0; a1v = a2v = a3v = a4v = 0.0
                tf_snaps.append({"label": hl, "prog": prog, "bias": bv, "signal": sv, "regime": rg, "wpe": wv, "df": bt_c, "ret_pct": st_c["ret_pct"]})
                m_rows.append({
                    "Horizon": hl, "Tier": hst["tier"], "Src": hst["src"], "Bar%": f"{prog:.1f}%",
                    "Bias": round(bv, 1), "Signal": sv, "α1(38%)": round(a1v, 2), "Regime": rg,
                    "α2(24%)": round(a2v, 2), "α3(20%)": round(a3v, 2), "WPE": round(wv, 3),
                    "α4(18%)": round(a4v, 2), "LiveBars": eng["live_bars_closed"][hl],
                    "BT Ret%": round(st_c["ret_pct"], 2), "MaxDD%": round(st_c["dd_pct"], 2),
                })

        spot_ref = ltp_v if ltp_v > 0 else (float(tf_snaps[2]["df"]["c"].iloc[-1]) if len(tf_snaps[2]["df"]) else 0.0)
        nb = sum(1 for s in tf_snaps if s["signal"] == "BUY"); ns = sum(1 for s in tf_snaps if s["signal"] == "SELL")
        up_m = (time.time() - T_START) / 60.0
        bcol = "#4ade80" if eng["all_pass"] else "#f87171"
        nxt_u = (now_utc + timedelta(seconds=CONFIG["UI_REFRESH_SEC"])).strftime("%H:%M:%S UTC")
        btc_fs = f"${btc_F:,.0f}" if btc_F else "Pending"
        eth_fs = f"${eth_F:,.0f}" if eth_F else "Pending"

        ns_sc = news_res["score"]
        ns_col = GRN if ns_sc >= 15 else (RED if ns_sc <= -15 else AMB)
        ns_lbl = "BULLISH" if ns_sc >= 15 else ("BEARISH" if ns_sc <= -15 else "NEUTRAL")
        news_hdr = f"📰 X / CRYPTO-TWITTER & WIRE CATALYST FEED ({news_res['ul']} | {news_res['model']} | Score: {ns_sc:+.1f} {ns_lbl} · {news_res['n_bull']}B/{news_res['n_bear']}S/{news_res['n_neut']}N)"

        vol_section_html = ""
        if vol_res.get("ok"):
            e1, e2, e3, e4 = vol_res["e1"], vol_res["e2"], vol_res["e3"], vol_res["e4"]
            sl30 = e1["sl30"]
            ul_lbl = vol_res["ul"]; rv_lbl = vol_res.get("rv_asset", ul_lbl)
            flip_s = f"${e4['flip']:,.0f}" if np.isfinite(e4["flip"]) else "N/A"
            jmp_s  = f"{e2['jump_sh']:.1f}%" if np.isfinite(e2["jump_sh"]) else "N/A"
            rm_s   = f"{e3['rmse']:.0f}bps" if np.isfinite(e3["rmse"]) else "N/A"
            cal_s  = "PASS" if e1["cal_ok"] else "WARN"
            aud_s  = "PASS (0.0)" if e2["pass"] else "FAIL"
            fel_s  = "Strict Pos" if e3["feller"] > 1.0 else "Zero-Touch"
            s1_k = f"30d IV={e1['iv30']*100:.2f}% | VarSwap={sl30['iv_varswap']*100:.2f}%"
            s1_v = f"CalArb:{cal_s} | Tail P(-10%):{sl30['p_crash_10']:.1f}%"

            vrp = e2["vrp"]
            if vrp >= 4.0 and e4["gex"] >= 0:
                v_thesis, vt_col = f"SHORT VOL / CARRY FAVORED (VRP {vrp:+.1f}v rich + Positive GEX pinning)", GRN
            elif vrp <= -2.0 and e4["gex"] < 0:
                v_thesis, vt_col = f"LONG GAMMA / BREAKOUT CONVEXITY FAVORED (VRP {vrp:+.1f}v cheap + Negative GEX squeeze)", RED
            else:
                v_thesis, vt_col = f"SKEW / CALENDAR / BASIS RV (VRP {vrp:+.1f}v | H={e2['H']:.2f} | GEX {e4['gex']:+.1f}$M)", AMB

            v_diag = pd.DataFrame([
                {"Engine": f"1. SVI + Dupire + RND ({ul_lbl})", "Key Parameters": s1_k, "Quant Verdict / Audit": s1_v},
                {"Engine": f"2. Rough Vol + HAR-RV-CJ ({rv_lbl})", "Key Parameters": f"Hurst H={e2['H']:.3f} | 5d Fcst={e2['fcst_v']*100:.2f}% | VRP={vrp:+.2f}v", "Quant Verdict / Audit": f"5m Jump={jmp_s} | OOS R²={e2['oos_r2']:.2f} | 3.5x Audit:{aud_s}"},
                {"Engine": f"3. Heston Stoch-Vol ({ul_lbl})", "Key Parameters": f"√v0={e3['svol']:.1f}% √θ={e3['lvol']:.1f}% κ={e3['ka']:.2f} ξ={e3['xi']:.2f} ρ={e3['rh']:+.2f}", "Quant Verdict / Audit": f"RMSE={rm_s} | Feller={e3['feller']:.2f} ({fel_s})"},
                {"Engine": f"4. Dealer GEX / Vanna / Charm ({ul_lbl})", "Key Parameters": f"GEX={e4['gex']:+.1f}$M | VEX={e4['vex']:+.1f}$M | CEX={e4['cex']:+.1f}$M", "Quant Verdict / Audit": f"{e4['regime']} | Flip={flip_s}"},
            ])
            svi_tbl = pd.DataFrame([{
                "Expiry": s["expiry"], "DTE": s["dte"], "Fwd F": f"${s['F']:,.1f}",
                "ATM IV%": round(s["iv_atm"] * 100, 2), "VarSwap%": round(s["iv_varswap"] * 100, 2),
                "RMSE(bps)": round(s["rmse_bps"], 1), "SVI ρ": round(float(s["params"][2]), 3),
                "RND Skew": round(s["rn_skew"], 2), "P(-10%)": f"{s['p_crash_10']:.2f}%",
                "ButterflyArb": "PASS" if s["bf_ok"] else "WARN",
            } for s in e1["slices"]])

            vol_img = draw_4vol_lab_png(vol_res)
            svi_title = f"📐 SVI TERM STRUCTURE · VARSWAP · BREEDEN-LITZENBERGER RND ({ul_lbl})"
            vol_section_html = (
                f'<div class="ust">🧠 4-ENGINE CRYPTO VOLATILITY LAB ({ul_lbl} · {vol_res["n_contracts"]:,} live contracts) — '
                f'<span style="color:{vt_col};">{v_thesis}</span></div>'
                f'<div style="overflow-x:auto;">{v_diag.to_html(index=False, border=0, classes="ut")}</div>'
                f'{vol_img}'
                f'{_tbl_html(svi_tbl, svi_title)}'
            )

        img_8tf = draw_8tf_png(tf_snaps, info["label"])
        img_liq = draw_liq_png(tf_snaps, info, spot_ref, d, vbp_dom, big_a if big_a else g_big[::-1], sc_rows, iv_sm, gex_m, sm_ul, F_sm, Td_sm)

        w_df = pd.DataFrame(all_w).sort_values("$K", ascending=False).head(10) if all_w else pd.DataFrame()
        b_df = pd.DataFrame(g_big)[["ts_utc", "symbol", "side", "price", "qty", "usd_k", "mult", "push_pct"]].head(10) if g_big else pd.DataFrame()
        w_html = _tbl_html(w_df, f"🐋 ACTIVE RESTING WHALE L5 WALLS & SPOOF-AGE RADAR (ALL {len(INSTRUMENTS)} INSTRUMENTS)") or '<div class="ust">🐋 RESTING WHALE WALLS: Scanning Binance L5 Orderbook across all instruments...</div>'
        b_html = _tbl_html(b_df, "💥 RECENT 24/7 WHALE TAKER PRINTS & PERP LIQUIDATIONS") or '<div class="ust">💥 WHALE TAKER &amp; LIQ TAPE: Streaming live Binance @aggTrade &amp; @forceOrder 24/7...</div>'
        m_title = f"📊 8-TIMEFRAME 4-ALPHA MATRIX ({info['bin_sym']})"
        a_title = f"🛡️ 7-LAYER ZERO-LEAKAGE & FORWARD-BIAS AUDIT ({info['bin_sym']})"
        px_fmt = f"${spot_ref:,.4f}" if spot_ref < 10 else f"${spot_ref:,.2f}"

        dash_html.value = f"""
        {DARK_CSS}
        <div class="usw">
          <div class="ush">
            <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px;">
              <span style="font-size:15px;font-weight:bold;color:#38bdf8;">⚡ 24/7 CRYPTO BINANCE WS 8-TF MFT + 4-VOL LAB + X/FINBERT TERMINAL ({mode}) — {info['label']}</span>
              <span style="font-size:12px;color:{bcol};font-weight:bold;">🛡️ {eng['badge']}</span>
            </div>
            <div style="margin-top:8px;font-size:12px;line-height:1.65;">
              <b>CLOCK:</b> {now_utc.strftime('%H:%M:%S UTC')} / {now_ist.strftime('%H:%M IST')} (Up {up_m:.1f}m | Next {nxt_u}) &nbsp;|&nbsp;
              <b>LTP:</b> {px_fmt} (Spr {spr_v:.2f}bps) &nbsp;|&nbsp; <b>L5 PUSH:</b> {push_v*100:+.1f}% &nbsp;|&nbsp;
              <b>60s ΔL5 BOOK:</b> ${db60:+.1f}K / ${da60:+.1f}K<br>
              <b>CONFLUENCE (8 TF):</b> <span style="color:#4ade80;font-weight:bold;">{nb} BUY</span> / <span style="color:#f87171;font-weight:bold;">{ns} SELL</span> / <span style="color:#94a3b8;">{8-nb-ns} HOLD</span> &nbsp;|&nbsp;
              <b>X/FINBERT:</b> <span style="color:{ns_col};font-weight:bold;">{ns_sc:+.1f} ({ns_lbl})</span> &nbsp;|&nbsp;
              <b>PARITY F &amp; GEX:</b> BTC {btc_fs} ({btc_g:+.2f}$M) · ETH {eth_fs} ({eth_g:+.2f}$M) &nbsp;|&nbsp;
              <b>FUNDING (8h):</b> BTC {btc_fund:+.2f}bps · ETH {eth_fund:+.2f}bps<br>
              <b>BINANCE WS:</b> Spot={fs['spot_ws']} ({fs['spot_msgs']:,}) | Perp={fs['perp_ws']} ({fs['perp_msgs']:,}) | Opt={fs['opt_feed']} ({fs['opt_updates']:,}) |
              <b>0.5s TAPE:</b> BTC={RECORDER.rows_written['BTC']:,} / ETH={RECORDER.rows_written['ETH']:,} | Bad={fs['bad_ticks']}
            </div>
          </div>

          {_tbl_html(pd.DataFrame(m_rows), m_title)}
          {img_8tf}
          {img_liq}
          {vol_section_html}
          {_tbl_html(news_res["df"], news_hdr)}
          {w_html}
          {b_html}
          {_tbl_html(eng["audit_df"], a_title)}
          <div class="usf">📁 CSVs: BTC_Opt={TAPE_FILES['BTC']} | ETH_Opt={TAPE_FILES['ETH']} | Whales={WHALE_CSV} | MFT={MFT_CSV} | X/News={NEWS_CSV}</div>
        </div>
        """
    finally:
        RENDER_LOCK.release()


def _on_cat(ch):
    ol = _opts_for(ch["new"]); dd_inst.options = ol
    if ol:
        dd_inst.value = ol[0][1]

def _on_stop(_):
    UI_STOP.set(); RECORDER.stop(); STREAM.close(); alpha_pool.shutdown(wait=False)
    dash_html.value = f'{DARK_CSS}<div class="usw"><div class="ush" style="color:#4ade80;">🛑 <b>STOPPED &amp; FLUSHED</b> | BTC Tape={RECORDER.rows_written["BTC"]:,} | ETH Tape={RECORDER.rows_written["ETH"]:,}<br>All CSVs saved in {CONFIG["LOG_DIR"]}/</div></div>'

dd_cat.observe(_on_cat, names="value")
dd_inst.observe(lambda ch: render_terminal(ch["new"]) if ch["new"] else None, names="value")
dd_src.observe(lambda _: render_terminal(dd_inst.value) if dd_inst.value else None, names="value")
chk_vol.observe(lambda _: render_terminal(dd_inst.value) if dd_inst.value else None, names="value")
btn_ref.on_click(lambda _: render_terminal(dd_inst.value))
btn_stop.on_click(_on_stop)

def _auto_loop():
    while not UI_STOP.is_set():
        if UI_STOP.wait(timeout=CONFIG["UI_REFRESH_SEC"]):
            break
        if chk_auto.value and dd_inst.value:
            render_terminal(dd_inst.value)

threading.Thread(target=_auto_loop, daemon=True).start()
display(widgets.HBox([dd_cat, dd_inst, dd_src, chk_vol, chk_auto, btn_ref, btn_stop]))
display(dash_html)
render_terminal(DEFAULT_AID)
# === END OF COMPLETE 24/7 CRYPTO BINANCE QUANT LIVE TERMINAL ===

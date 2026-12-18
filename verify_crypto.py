import ast, builtins, math
from collections import deque
import numpy as np
import pandas as pd

SRC_PATH = r"C:\Users\samma\.gemini\antigravity\scratch\crypto-live-terminal\crypto_live_terminal.py"
src = open(SRC_PATH, encoding="utf-8").read()
tree = ast.parse(src)

# 1. Static Symbol / Scope Sanity Check
defined_globals = set(dir(builtins))
for node in ast.walk(tree):
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        defined_globals.add(node.name)
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        for arg in node.args.args + node.args.kwonlyargs:
            defined_globals.add(arg.arg)
        if node.args.vararg:
            defined_globals.add(node.args.vararg.arg)
        if node.args.kwarg:
            defined_globals.add(node.args.kwarg.arg)
    elif isinstance(node, (ast.Import, ast.ImportFrom)):
        for alias in node.names:
            defined_globals.add((alias.asname or alias.name).split(".")[0])
    elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
        defined_globals.add(node.id)

undefined = set()
for node in ast.walk(tree):
    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
        if node.id not in defined_globals:
            undefined.add(node.id)

assert not undefined, f"Undefined symbols detected: {undefined}"
print("STATIC SCOPE CHECK: 0 undefined symbols")

# 2. Functional & Zero-Leakage Mathematical Verification
wanted = {
    "compute_wilder_atr", "audit_ohlcv_hygiene", "enrich_lagged_causal",
    "build_event_bars_causal", "build_34_vbp", "compute_4_alphas",
    "run_causal_bt", "_svi_w", "_svi_g", "heston_calls_lewis",
}
ns = {
    "np": np, "pd": pd, "math": math, "deque": deque,
    "Tuple": tuple, "List": list, "Dict": dict, "Optional": object,
    "MOTIF_MAP": {(0,1,2):0,(1,0,2):1,(0,2,1):2,(1,2,0):3,(2,0,1):4,(2,1,0):5},
    "L5_LIVE_WEIGHT": {"5M-EQ": 0.42, "30S-EQ": 0.60},
    "_DU_H": 120.0 / 512.0,
    "_U_HEST": (np.arange(512, dtype=np.float64) + 0.5) * (120.0 / 512.0),
}
ns["_Z_HEST"] = ns["_U_HEST"] - 0.5j
ns["_DEN_H"] = np.square(ns["_U_HEST"]) + 0.25

for node in tree.body:
    if isinstance(node, ast.FunctionDef) and node.name in wanted:
        exec(compile(ast.Module(body=[node], type_ignores=[]), "<verify>", "exec"), ns)

rng = np.random.default_rng(42)
n = 750
ts = pd.date_range("2026-12-16", periods=n, freq="1min", tz="UTC")
rets = rng.normal(0, 0.0014, n)
c = 96000.0 * np.exp(np.cumsum(rets))
o = np.roll(c, 1); o[0] = 96000.0
h = np.maximum(o, c) * (1.0 + rng.uniform(0.0001, 0.0018, n))
l = np.minimum(o, c) * (1.0 - rng.uniform(0.0001, 0.0018, n))
v = rng.uniform(5.0, 50.0, n)
qv = c * v
tb_qv = qv * rng.uniform(0.30, 0.70, n)
df_raw = pd.DataFrame({"ts": ts, "o": o, "h": h, "l": l, "c": c, "v": v, "qv": qv, "tb_qv": tb_qv})

ok_h, msg_h = ns["audit_ohlcv_hygiene"](df_raw)
assert ok_h and msg_h == "PASS", f"Hygiene failed: {msg_h}"

cfg = {
    "K_OF": 0.14, "BUY_THRESH": 22.0, "SELL_THRESH": -22.0,
    "WPE_CHOP_GATE": 0.84, "FEE_BPS_SIDE": 2.0, "ATR_CHANDELIER_MULT": 2.2,
}
df_e = ns["enrich_lagged_causal"](df_raw, 1, 120)
rb = ns["build_event_bars_causal"](df_e, 5.0, 20)
sc, dom = ns["compute_4_alphas"](rb, "5M-EQ", cfg)
bt, sts = ns["run_causal_bt"](sc, 2.0, 2.2)

# Truncated Replay Proof
cr = int(len(df_raw) * 0.70)
rb_t = ns["build_event_bars_causal"](ns["enrich_lagged_causal"](df_raw.iloc[:cr], 1, 120), 5.0, 20)
kt = len(rb_t)
sc_t, _ = ns["compute_4_alphas"](rb_t, "5M-EQ", cfg)
bt_t, _ = ns["run_causal_bt"](sc_t, 2.0, 2.2)
chk = ["o", "h", "l", "c", "qvol", "delta", "a1", "a2", "a3", "a4", "bias", "equity"]
tr_d = float(np.max(np.abs(bt.iloc[:kt][chk].to_numpy() - bt_t.iloc[:kt][chk].to_numpy())))
assert tr_d == 0.0 and (bt.iloc[:kt]["signal"].to_numpy() == bt_t.iloc[:kt]["signal"].to_numpy()).all()

# 3.5x Future Corruption Proof
cf = int(len(rb) * 0.70)
corr = rb.copy()
for col in ("o", "h", "l", "c", "qvol", "delta"):
    corr.loc[cf + 1 :, col] *= 3.5
sc_c, _ = ns["compute_4_alphas"](corr, "5M-EQ", cfg)
bt_c, _ = ns["run_causal_bt"](sc_c, 2.0, 2.2)
co_d = float(np.max(np.abs(bt.loc[:cf, ["a1", "a2", "a3", "a4", "bias", "equity"]].to_numpy() - bt_c.loc[:cf, ["a1", "a2", "a3", "a4", "bias", "equity"]].to_numpy())))
assert co_d == 0.0 and (bt.loc[:cf, "signal"] == bt_c.loc[:cf, "signal"]).all()

# Strict t+1 Execution Lag Proof
pi = len(sc) - 4
sc_m = sc.copy()
sc_m.loc[pi, "signal"] = "SELL" if sc_m.loc[pi, "signal"] != "SELL" else "BUY"
bt_m, _ = ns["run_causal_bt"](sc_m, 2.0, 2.2)
ex_d = float(np.max(np.abs(bt.loc[:pi, "equity"].to_numpy() - bt_m.loc[:pi, "equity"].to_numpy())))
assert ex_d == 0.0 and sts["fills_ok"]

# Heston Lewis & SVI g(k) Butterfly Density Test
hc = ns["heston_calls_lewis"](96000.0, np.array([90000.0, 96000.0, 102000.0]), 30.0 / 365.0, 0.045, (2.0, 0.30, 0.85, -0.25, 0.28))
assert np.all(np.isfinite(hc)) and hc[0] > hc[1] > hc[2] > 0
gk = ns["_svi_g"](np.linspace(-0.25, 0.25, 51), np.array([0.02, 0.08, -0.2, 0.0, 0.15]))
assert np.all(gk > 0), f"SVI butterfly density failed: min={np.min(gk)}"

print(f"ALL VERIFICATIONS PASSED | Bars={len(rb)} | Trades={sts['n_trades']} | Trunc={tr_d} | Corrupt={co_d} | ExecLag={ex_d} | HestonATM=${hc[1]:,.2f}")

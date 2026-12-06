"""
Multi-Exchange Read-Only Funding, Spread & Rule-Change Risk Monitor
-------------------------------------------------------------------
Production-style read-only monitoring engine polling 4 live perpetual venues
concurrently (Hyperliquid, OKX, Gate.io, Bitget) with ZERO private keys or
trading custody:
- Cross-exchange mark price spread detection (bps & %)
- Annualized funding rate differential & settlement-interval mismatch detection (1h vs 4h vs 8h)
- Exchange rule-change & delisting flag checks (e.g. Gate `in_delisting`, funding caps)
- Graceful degradation on geo-restricted / 403 / 451 endpoints
- Telegram-ready structured Markdown alert payload generation

Usage: python risk_monitor.py
"""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests

SYMBOLS = ["BTC", "ETH", "SOL", "DOGE", "SUI", "XRP", "AVAX", "LINK"]
TIMEOUT = 8


@dataclass
class VenueQuote:
    exchange: str
    symbol: str
    mark_price: float
    funding_rate_pct: float  # per settlement interval, in %
    interval_hours: int
    annualized_apr_pct: float
    delisting_flag: bool = False
    max_funding_pct: Optional[float] = None


def fetch_hyperliquid(symbols: List[str]) -> Tuple[Dict[str, VenueQuote], Dict[str, object]]:
    t0 = time.perf_counter()
    url = "https://api.hyperliquid.xyz/info"
    out: Dict[str, VenueQuote] = {}
    try:
        r = requests.post(url, json={"type": "metaAndAssetCtxs"}, timeout=TIMEOUT)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        if r.status_code != 200:
            return out, {"exchange": "Hyperliquid", "status": r.status_code, "latency_ms": ms}
        meta, ctxs = r.json()
        idx = {u["name"]: i for i, u in enumerate(meta["universe"])}
        for sym in symbols:
            if sym in idx:
                c = ctxs[idx[sym]]
                rate = float(c["funding"])
                out[sym] = VenueQuote(
                    exchange="Hyperliquid",
                    symbol=sym,
                    mark_price=float(c["markPx"]),
                    funding_rate_pct=round(rate * 100, 5),
                    interval_hours=1,
                    annualized_apr_pct=round(rate * 24 * 365 * 100, 2),
                )
        return out, {"exchange": "Hyperliquid", "status": 200, "latency_ms": ms, "pairs": len(out)}
    except Exception as exc:
        return out, {"exchange": "Hyperliquid", "status": 0, "error": type(exc).__name__}


def fetch_okx(symbols: List[str]) -> Tuple[Dict[str, VenueQuote], Dict[str, object]]:
    t0 = time.perf_counter()
    out: Dict[str, VenueQuote] = {}
    try:
        tk = requests.get("https://www.okx.com/api/v5/market/tickers?instType=SWAP", timeout=TIMEOUT)
        if tk.status_code != 200:
            return out, {"exchange": "OKX", "status": tk.status_code, "latency_ms": round((time.perf_counter() - t0) * 1000, 1)}
        price_map = {d["instId"]: float(d["last"]) for d in tk.json().get("data", []) if d.get("last")}

        def _one_fund(sym: str) -> Optional[VenueQuote]:
            inst = f"{sym}-USDT-SWAP"
            if inst not in price_map:
                return None
            fr = requests.get(f"https://www.okx.com/api/v5/public/funding-rate?instId={inst}", timeout=TIMEOUT)
            if fr.status_code != 200:
                return None
            data = fr.json().get("data", [])
            if not data:
                return None
            d = data[0]
            rate = float(d["fundingRate"])
            ft = int(d["fundingTime"])
            nft = int(d["nextFundingTime"])
            interval_h = max(1, round((nft - ft) / 3_600_000))
            max_cap = float(d["maxFundingRate"]) * 100 if d.get("maxFundingRate") else None
            return VenueQuote(
                exchange="OKX",
                symbol=sym,
                mark_price=price_map[inst],
                funding_rate_pct=round(rate * 100, 5),
                interval_hours=interval_h,
                annualized_apr_pct=round(rate * (24 / interval_h) * 365 * 100, 2),
                max_funding_pct=round(max_cap, 3) if max_cap is not None else None,
            )

        with ThreadPoolExecutor(max_workers=len(symbols)) as pool:
            for q in pool.map(_one_fund, symbols):
                if q:
                    out[q.symbol] = q

        ms = round((time.perf_counter() - t0) * 1000, 1)
        return out, {"exchange": "OKX", "status": 200, "latency_ms": ms, "pairs": len(out)}
    except Exception as exc:
        return out, {"exchange": "OKX", "status": 0, "error": type(exc).__name__}


def fetch_gate(symbols: List[str]) -> Tuple[Dict[str, VenueQuote], Dict[str, object]]:
    t0 = time.perf_counter()
    out: Dict[str, VenueQuote] = {}
    try:
        r = requests.get("https://api.gateio.ws/api/v4/futures/usdt/contracts", timeout=TIMEOUT)
        ms = round((time.perf_counter() - t0) * 1000, 1)
        if r.status_code != 200:
            return out, {"exchange": "Gate.io", "status": r.status_code, "latency_ms": ms}
        by_name = {c["name"]: c for c in r.json()}
        for sym in symbols:
            c = by_name.get(f"{sym}_USDT")
            if not c:
                continue
            rate = float(c["funding_rate"])
            interval_h = max(1, round(int(c.get("funding_interval", 28800)) / 3600))
            cap = float(c["funding_cap_ratio"]) * 100 if c.get("funding_cap_ratio") else None
            out[sym] = VenueQuote(
                exchange="Gate.io",
                symbol=sym,
                mark_price=float(c["mark_price"]),
                funding_rate_pct=round(rate * 100, 5),
                interval_hours=interval_h,
                annualized_apr_pct=round(rate * (24 / interval_h) * 365 * 100, 2),
                delisting_flag=bool(c.get("in_delisting", False)),
                max_funding_pct=round(cap, 3) if cap is not None else None,
            )
        return out, {"exchange": "Gate.io", "status": 200, "latency_ms": ms, "pairs": len(out)}
    except Exception as exc:
        return out, {"exchange": "Gate.io", "status": 0, "error": type(exc).__name__}


def fetch_bitget(symbols: List[str]) -> Tuple[Dict[str, VenueQuote], Dict[str, object]]:
    t0 = time.perf_counter()
    out: Dict[str, VenueQuote] = {}
    try:
        tk = requests.get("https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES", timeout=TIMEOUT)
        if tk.status_code != 200:
            return out, {"exchange": "Bitget", "status": tk.status_code, "latency_ms": round((time.perf_counter() - t0) * 1000, 1)}
        price_map = {d["symbol"]: float(d["markPrice"]) for d in tk.json().get("data", []) if d.get("markPrice")}

        def _one_fund(sym: str) -> Optional[VenueQuote]:
            pair = f"{sym}USDT"
            if pair not in price_map:
                return None
            fr = requests.get(
                f"https://api.bitget.com/api/v2/mix/market/current-fund-rate?symbol={pair}&productType=USDT-FUTURES",
                timeout=TIMEOUT,
            )
            if fr.status_code != 200:
                return None
            data = fr.json().get("data", [])
            if not data:
                return None
            d = data[0]
            rate = float(d["fundingRate"])
            interval_h = max(1, int(d.get("fundingRateInterval", 8)))
            cap = float(d["maxFundingRate"]) * 100 if d.get("maxFundingRate") else None
            return VenueQuote(
                exchange="Bitget",
                symbol=sym,
                mark_price=price_map[pair],
                funding_rate_pct=round(rate * 100, 5),
                interval_hours=interval_h,
                annualized_apr_pct=round(rate * (24 / interval_h) * 365 * 100, 2),
                max_funding_pct=round(cap, 3) if cap is not None else None,
            )

        with ThreadPoolExecutor(max_workers=len(symbols)) as pool:
            for q in pool.map(_one_fund, symbols):
                if q:
                    out[q.symbol] = q

        ms = round((time.perf_counter() - t0) * 1000, 1)
        return out, {"exchange": "Bitget", "status": 200, "latency_ms": ms, "pairs": len(out)}
    except Exception as exc:
        return out, {"exchange": "Bitget", "status": 0, "error": type(exc).__name__}


def run_monitor(out_dir: Path) -> Dict[str, object]:
    out_dir.mkdir(parents=True, exist_ok=True)
    run_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    t_start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=4) as pool:
        f_hl = pool.submit(fetch_hyperliquid, SYMBOLS)
        f_okx = pool.submit(fetch_okx, SYMBOLS)
        f_gate = pool.submit(fetch_gate, SYMBOLS)
        f_bg = pool.submit(fetch_bitget, SYMBOLS)

        hl_q, hl_diag = f_hl.result()
        okx_q, okx_diag = f_okx.result()
        gate_q, gate_diag = f_gate.result()
        bg_q, bg_diag = f_bg.result()

    venue_health = [hl_diag, okx_diag, gate_diag, bg_diag]
    all_by_symbol: Dict[str, List[VenueQuote]] = {s: [] for s in SYMBOLS}
    for src in (hl_q, okx_q, gate_q, bg_q):
        for sym, quote in src.items():
            all_by_symbol[sym].append(quote)

    rows = []
    alerts = []
    for sym in SYMBOLS:
        quotes = all_by_symbol[sym]
        if len(quotes) < 2:
            continue
        hi_px = max(quotes, key=lambda q: q.mark_price)
        lo_px = min(quotes, key=lambda q: q.mark_price)
        spread_bps = round(((hi_px.mark_price - lo_px.mark_price) / lo_px.mark_price) * 10_000, 2)

        hi_apr = max(quotes, key=lambda q: q.annualized_apr_pct)
        lo_apr = min(quotes, key=lambda q: q.annualized_apr_pct)
        apr_diff = round(hi_apr.annualized_apr_pct - lo_apr.annualized_apr_pct, 2)

        intervals = sorted({q.interval_hours for q in quotes})
        interval_mismatch = len(intervals) > 1
        delisting = any(q.delisting_flag for q in quotes)

        risk_flags = []
        if interval_mismatch:
            risk_flags.append(f"INTERVAL_MISMATCH({'/'.join(f'{h}h' for h in intervals)})")
        if spread_bps >= 10.0:
            risk_flags.append(f"SPREAD_{spread_bps}bps")
        if apr_diff >= 10.0:
            risk_flags.append(f"APR_GAP_{apr_diff}%")
        if delisting:
            risk_flags.append("DELISTING_WARNING")

        row = {
            "symbol": sym,
            "venues_count": len(quotes),
            "min_price": lo_px.mark_price,
            "min_venue": lo_px.exchange,
            "max_price": hi_px.mark_price,
            "max_venue": hi_px.exchange,
            "spread_bps": spread_bps,
            "high_apr_venue": hi_apr.exchange,
            "high_apr_pct": hi_apr.annualized_apr_pct,
            "low_apr_venue": lo_apr.exchange,
            "low_apr_pct": lo_apr.annualized_apr_pct,
            "apr_spread_pct": apr_diff,
            "intervals_h": intervals,
            "risk_flags": risk_flags,
            "quotes": [asdict(q) for q in quotes],
        }
        rows.append(row)

        if apr_diff >= 8.0 or spread_bps >= 10.0 or delisting:
            alerts.append(
                f"• {sym}: Spread {spread_bps} bps ({lo_px.exchange} {lo_px.mark_price} -> {hi_px.exchange} {hi_px.mark_price}) | "
                f"Funding APR Gap {apr_diff}% ({lo_apr.exchange} {lo_apr.annualized_apr_pct}% vs {hi_apr.exchange} {hi_apr.annualized_apr_pct}%) | "
                f"Intervals: {'/'.join(f'{h}h' for h in intervals)}"
            )

    rows.sort(key=lambda r: r["apr_spread_pct"], reverse=True)
    total_sec = round(time.perf_counter() - t_start, 2)

    tg_preview = (
        f"[RISK & SPREAD MONITOR] {run_utc}\n"
        f"Mode: Read-Only Public APIs (0 Keys / Non-Custodial)\n"
        f"Venues Online: {sum(1 for v in venue_health if v.get('status') == 200)}/4 | Scan Time: {total_sec}s\n"
        f"Top Divergences & Rule Checks:\n"
        + ("\n".join(alerts[:4]) if alerts else "• All tracked contracts within normal threshold.")
    )

    snapshot = {
        "system": "Multi-Exchange Read-Only Spread, Funding & Rule-Change Risk Monitor",
        "run_utc": run_utc,
        "total_scan_sec": total_sec,
        "venue_health": venue_health,
        "rows": rows,
        "alerts_triggered": len(alerts),
        "telegram_alert_preview": tg_preview,
    }

    snap_path = out_dir / "risk_snapshot.json"
    snap_path.write_text(json.dumps(snapshot, indent=2, ensure_ascii=False), encoding="utf-8")
    (out_dir / "telegram_alert_preview.txt").write_text(tg_preview, encoding="utf-8")

    print(f"[OK] Scan finished in {total_sec}s | Venues: {sum(1 for v in venue_health if v.get('status') == 200)}/4 | Pairs analyzed: {len(rows)}")
    for r in rows[:5]:
        print(
            f"  {r['symbol']:5s} | Spread: {r['spread_bps']:5.2f} bps | "
            f"APR Gap: {r['apr_spread_pct']:6.2f}% ({r['low_apr_venue']} {r['low_apr_pct']}% vs {r['high_apr_venue']} {r['high_apr_pct']}%) | "
            f"Flags: {', '.join(r['risk_flags'])}"
        )
    print(f"[OUT] {snap_path}")
    return snapshot


if __name__ == "__main__":
    from typing import Tuple  # noqa: F401
    run_monitor(Path(__file__).parent / "output")

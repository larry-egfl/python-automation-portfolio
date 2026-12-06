# Multi-Exchange Read-Only Spread, Funding & Rule-Change Risk Monitor

Non-custodial, read-only Python monitoring engine that polls 4 live perpetual venues concurrently (**Hyperliquid, OKX, Gate.io, Bitget**) to detect cross-exchange price spreads, annualized funding rate divergences, settlement interval mismatches (`1h` vs `4h` vs `8h`), and delisting/rule flags.

## Key Capabilities
- **Zero Private Keys / Zero Custody**: Uses public read-only market endpoints only.
- **Concurrent Multi-Venue Polling**: Sub-3-second normalized scan across CEX + Perp DEX APIs.
- **Rule-Change & Interval Guard**: Explicitly surfaces `INTERVAL_MISMATCH` and delisting/funding-cap anomalies that naive scanners miss.
- **Alert-Ready Payloads**: Exports `risk_snapshot.json` and a formatted Telegram Bot alert payload (`telegram_alert_preview.txt`).

## Quick Start
```bash
pip install requests
python risk_monitor.py
```

# Python & RPA Automation Engineering Portfolio

Production-focused Python, Playwright/Browser Automation, Anti-Bot Scraping, Multi-Venue API Integration, and Enterprise E-Commerce RPA systems.

- **Core Focus**: Resilient web scraping, anti-bot diagnostics, Amazon Seller Central / Walmart / ERP automation, and read-only multi-exchange market & risk monitors.
- **Security Posture**: 100% self-hosted code handoff — zero custody of client credentials, API secrets, or private keys.

---

## 1. Resilient Multi-Page Web Scraper & Anti-Bot Pipeline
> Concurrent Python extraction engine with header/proxy rotation, HTTP 403/429 backoff + jitter, schema validation, SHA-256 deduplication, and structured CSV/JSONL export.

![Resilient Web Scraper Pipeline](01_resilient_scraper_pipeline/cover.png)

- **Source & Docs**: [`01_resilient_scraper_pipeline/`](01_resilient_scraper_pipeline/)
- **Verified Live Run**: 5/5 pages (`100%` success, `0` anti-bot blocks) in `0.68s` across 5 workers; `100` clean records exported, `0` schema errors.

---

## 2. Multi-Exchange Read-Only Spread, Funding & Rule Risk Monitor
> Non-custodial Python monitoring engine concurrently polling 4 live perpetual venues (**Hyperliquid, OKX, Gate.io, Bitget**) to surface cross-exchange spreads, annualized funding gaps, settlement-interval mismatches (`1h` vs `8h`), and delisting/rule flags.

![Multi-Exchange Risk Monitor](02_multi_exchange_risk_monitor/cover.png)

- **Source & Docs**: [`02_multi_exchange_risk_monitor/`](02_multi_exchange_risk_monitor/)
- **Verified Live Run**: 4/4 live venues scanned in `2.65s` across 8 perpetual pairs with zero API keys required and Telegram-ready alert formatting.

---

## 3. Amazon, Walmart & ERP Operations Automation Suite (NDA-Safe Case Summary)
> Architectural overview of **60+ production RPA & browser automation workflows** built for cross-border e-commerce, finance, and logistics teams (Amazon Seller Central, ABA Search Terms, FBA Reimbursements, Walmart Ads, Lingxing ERP, Kingdee EAS, COSCO Shipping).

![Amazon, Walmart & ERP Automation Suite](03_ecommerce_rpa_suite/cover.png)

- **Case Overview**: [`03_ecommerce_rpa_suite/`](03_ecommerce_rpa_suite/)

---

## Quick Start (Runnable Demos)
```bash
pip install -r requirements.txt

# 1. Run concurrent web scraping pipeline
python 01_resilient_scraper_pipeline/scraper_pipeline.py --pages 5 --workers 5

# 2. Run live 4-exchange read-only monitor
python 02_multi_exchange_risk_monitor/risk_monitor.py
```

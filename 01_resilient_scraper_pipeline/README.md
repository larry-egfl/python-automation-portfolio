# Resilient Multi-Page Web Scraper & Anti-Bot Diagnostic Pipeline

Lightweight, production-ready Python concurrent scraping pipeline built to demonstrate reliable extraction, rate-limit diagnostics, schema validation, and structured export without fragile no-code wrappers.

## Key Capabilities
- **Concurrent Worker Pool**: Multi-threaded fetching with per-page latency & byte telemetry.
- **Anti-Bot / Rate-Limit Resilience**: Realistic browser User-Agent rotation, exponential backoff + jitter on HTTP 403/429/503, and pluggable proxy support.
- **Clean Data Contracts**: Schema validation + SHA-256 URL deduplication exporting both `catalog_clean.csv` and `catalog_clean.jsonl`.
- **Diagnostic Telemetry**: Per-page status, retry counts, latency, and price statistics saved to `run_report.json`.

## Quick Start
```bash
pip install requests
python scraper_pipeline.py --pages 5 --workers 5
```

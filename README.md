# Exchange Stream Lab

A read-only multi-exchange market-data streaming demo built with Python, FastAPI, asyncio and native WebSockets.

## What it demonstrates

- Public spot ticker streams from Binance, Bybit and OKX (BTC/USDT and ETH/USDT).
- Independent connection supervisors with exponential reconnect backoff (1s to 30s).
- Normalized ticker events and a shared in-memory market store.
- Browser WebSocket fan-out plus REST snapshot, health and metrics endpoints.
- Ingress latency, event counters, reconnect counts and source health.
- Explicitly labelled synthetic fallback mode when public exchange feeds cannot be reached.

## Run locally

```powershell
cd C:\Users\SOBHAN\Projects\ExchangeStreamLab
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m uvicorn app:app --host 127.0.0.1 --port 8765
```

Open http://127.0.0.1:8765

## API

- `GET /api/health` — service status and connected venues.
- `GET /api/snapshot` — current normalized tickers, source states and metrics.
- `GET /api/metrics` — event, latency, client and reconnect counters.
- `WS /ws` — initial snapshot followed by ticker/source events.
- `GET /docs` — interactive OpenAPI documentation.

## Configuration

- `DEMO_FALLBACK=1` enables clearly marked synthetic data after 12 seconds without any real ticker event. Set to `0` to disable it.
- `LOG_LEVEL=INFO` controls application logging.
- `EXCHANGE_STREAM_DISABLE_WORKERS=1` disables external connections for tests.

No API keys are required. No account data is accessed and no orders are placed. Synthetic prices are never represented as exchange quotes.

## Exchange payload adapters

Exchange payload parsing is isolated in `adapters.py` for Binance, Bybit and OKX. Unit tests cover the normalized ticker fields, Bybit percentage conversion, OKX 24-hour change calculation, and ignored symbols.

When the first live exchange tick arrives, simulated ticker entries and their history are removed so synthetic prices cannot remain mixed into a live snapshot.

## Continuous integration

GitHub Actions runs the pytest suite on pushes to `main` and pull requests targeting `main` using Python 3.12.

## Tests

```powershell
python -m pytest -q
```

## Current environment note

The development laptop has Python 3.12 and the required packages installed. Runtime verification confirmed a live Bybit public spot WebSocket feed and browser WebSocket delivery. Binance WebSocket handshakes timed out and OKX rejected the connection with HTTP 403 in this environment. The application reports those connection states honestly and can use the labelled simulator for UI review. Venue availability can vary by network and region.

## Next engineering steps

1. Add unit tests for each exchange message adapter using captured public payload fixtures.
2. Add bounded persistence (SQLite/PostgreSQL) and retention policy.
3. Add configurable symbol subscriptions and exchange-level rate/heartbeat telemetry.
4. Add deployment container and CI pipeline after local behavior is verified.

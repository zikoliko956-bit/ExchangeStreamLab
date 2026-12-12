from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
DEMO_FALLBACK = os.getenv("DEMO_FALLBACK", "1") == "1"
DISABLE_WORKERS = os.getenv("EXCHANGE_STREAM_DISABLE_WORKERS", "0") == "1"
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("exchange-stream-lab")

SYMBOLS = ("BTCUSDT", "ETHUSDT")
STARTED_AT = time.time()


class MarketStore:
    def __init__(self) -> None:
        self.tickers: dict[str, dict[str, Any]] = {}
        self.sources: dict[str, dict[str, Any]] = {
            name: {"name": name, "status": "CONNECTING", "last_message": None, "last_error": None, "events": 0, "reconnects": 0}
            for name in ("Binance", "Bybit", "OKX")
        }
        self.history: dict[str, deque[float]] = {}
        self.clients: set[WebSocket] = set()
        self.mode = "WAITING_FOR_FEEDS"
        self.total_events = 0
        self.latencies: deque[float] = deque(maxlen=500)
        self.demo_started = False

    def set_source(self, name: str, status: str, error: str | None = None) -> None:
        item = self.sources[name]
        item["status"] = status
        item["last_error"] = error
        if status == "RECONNECTING":
            item["reconnects"] += 1

    def update(self, exchange: str, symbol: str, price: float, change_pct: float = 0.0, volume: float = 0.0, received_at: float | None = None, simulated: bool = False, exchange_ts_ms: float | None = None) -> dict[str, Any]:
        if price <= 0 or not symbol:
            raise ValueError("price and symbol must be positive/non-empty")
        now = received_at or time.time()
        key = f"{exchange}:{symbol}"
        previous = self.tickers.get(key, {}).get("price")
        item = {
            "exchange": exchange,
            "symbol": symbol,
            "price": price,
            "change_pct": change_pct,
            "volume_24h": volume,
            "updated_at": now,
            "simulated": simulated,
            "tick_direction": "up" if previous is not None and price > previous else "down" if previous is not None and price < previous else "flat",
        }
        self.tickers[key] = item
        self.history.setdefault(key, deque(maxlen=40)).append(price)
        self.total_events += 1
        if not simulated:
            delay_ms = max(0.0, (time.time() - exchange_ts_ms / 1000) * 1000) if exchange_ts_ms else max(0.0, (time.time() - now) * 1000)
            self.latencies.append(delay_ms)
            self.mode = "LIVE_DATA"
            if exchange in self.sources:
                self.sources[exchange]["events"] += 1
                self.sources[exchange]["last_message"] = now
                self.sources[exchange]["status"] = "CONNECTED"
                self.sources[exchange]["last_error"] = None
        else:
            self.mode = "SIMULATED_DATA"
        return item

    def snapshot(self) -> dict[str, Any]:
        tickers = list(self.tickers.values())
        tickers.sort(key=lambda x: (x["symbol"], x["exchange"]))
        return {
            "mode": self.mode,
            "server_time": time.time(),
            "uptime_seconds": round(time.time() - STARTED_AT, 1),
            "tickers": tickers,
            "sources": list(self.sources.values()),
            "metrics": self.metrics(),
        }

    def metrics(self) -> dict[str, Any]:
        latency = list(self.latencies)
        return {
            "total_events": self.total_events,
            "avg_latency_ms": round(sum(latency) / len(latency), 2) if latency else None,
            "p95_latency_ms": round(sorted(latency)[int((len(latency) - 1) * 0.95)], 2) if latency else None,
            "websocket_clients": len(self.clients),
            "reconnects": sum(x["reconnects"] for x in self.sources.values()),
        }


store = MarketStore()
worker_tasks: list[asyncio.Task] = []


async def publish(payload: dict[str, Any]) -> None:
    dead: list[WebSocket] = []
    for client in tuple(store.clients):
        try:
            await client.send_json(payload)
        except Exception:
            dead.append(client)
    for client in dead:
        store.clients.discard(client)


async def source_loop(name: str, connector) -> None:
    delay = 1
    while True:
        try:
            store.set_source(name, "CONNECTING")
            await publish({"type": "source", "source": store.sources[name]})
            await connector()
            delay = 1
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            message = f"{type(exc).__name__}: {str(exc)[:180]}"
            log.warning("%s stream disconnected: %s", name, message)
            store.set_source(name, "RECONNECTING", message)
            await publish({"type": "source", "source": store.sources[name]})
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


async def binance_stream() -> None:
    url = "wss://stream.binance.com:9443/stream?streams=btcusdt@ticker/ethusdt@ticker"
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, open_timeout=10, close_timeout=5) as ws:
        store.set_source("Binance", "CONNECTED")
        await publish({"type": "source", "source": store.sources["Binance"]})
        async for raw in ws:
            msg = json.loads(raw)
            data = msg.get("data", msg)
            symbol = data.get("s", "")
            if symbol in SYMBOLS:
                store.update("Binance", symbol, float(data.get("c", 0)), float(data.get("P", 0)), float(data.get("v", 0)), exchange_ts_ms=float(data.get("E", 0) or 0))
                await publish({"type": "ticker", "ticker": store.tickers[f"Binance:{symbol}"]})


async def bybit_stream() -> None:
    url = "wss://stream.bybit.com/v5/public/spot"
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, open_timeout=10, close_timeout=5) as ws:
        await ws.send(json.dumps({"op": "subscribe", "args": ["tickers.BTCUSDT", "tickers.ETHUSDT"]}))
        store.set_source("Bybit", "CONNECTED")
        await publish({"type": "source", "source": store.sources["Bybit"]})
        async for raw in ws:
            msg = json.loads(raw)
            data = msg.get("data")
            if not isinstance(data, dict):
                continue
            symbol = data.get("symbol", "")
            if symbol in SYMBOLS and data.get("lastPrice"):
                store.update("Bybit", symbol, float(data["lastPrice"]), float(data.get("price24hPcnt", 0)) * 100, float(data.get("volume24h", 0)), exchange_ts_ms=float(msg.get("ts", 0) or 0))
                await publish({"type": "ticker", "ticker": store.tickers[f"Bybit:{symbol}"]})


async def okx_stream() -> None:
    url = "wss://ws.okx.com:8443/ws/v5/public"
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, open_timeout=10, close_timeout=5) as ws:
        args = [{"channel": "tickers", "instId": "BTC-USDT"}, {"channel": "tickers", "instId": "ETH-USDT"}]
        await ws.send(json.dumps({"op": "subscribe", "args": args}))
        store.set_source("OKX", "CONNECTED")
        await publish({"type": "source", "source": store.sources["OKX"]})
        async for raw in ws:
            msg = json.loads(raw)
            for data in msg.get("data", []):
                inst = data.get("instId", "")
                symbol = inst.replace("-", "")
                last = float(data.get("last", 0) or 0)
                opened = float(data.get("open24h", 0) or 0)
                if symbol in SYMBOLS and last > 0:
                    change = ((last / opened) - 1) * 100 if opened > 0 else 0.0
                    store.update("OKX", symbol, last, change, float(data.get("vol24h", 0) or 0), exchange_ts_ms=float(data.get("ts", 0) or 0))
                    await publish({"type": "ticker", "ticker": store.tickers[f"OKX:{symbol}"]})


async def demo_fallback_loop() -> None:
    # Synthetic values are deliberately labelled; they are never presented as exchange prices.
    base = {"BTCUSDT": 64000.0, "ETHUSDT": 3200.0}
    while True:
        await asyncio.sleep(1)
        if any(not x["simulated"] for x in store.tickers.values()):
            continue
        if time.time() - STARTED_AT < 12:
            continue
        store.demo_started = True
        for symbol, price in tuple(base.items()):
            next_price = price * (1 + random.uniform(-0.0007, 0.0007))
            base[symbol] = next_price
            item = store.update("SIMULATOR", symbol, next_price, random.uniform(-1.2, 1.2), random.uniform(100, 900), simulated=True)
            await publish({"type": "ticker", "ticker": item})


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not DISABLE_WORKERS:
        worker_tasks.extend([
            asyncio.create_task(source_loop("Binance", binance_stream), name="binance-stream"),
            asyncio.create_task(source_loop("Bybit", bybit_stream), name="bybit-stream"),
            asyncio.create_task(source_loop("OKX", okx_stream), name="okx-stream"),
        ])
        if DEMO_FALLBACK:
            worker_tasks.append(asyncio.create_task(demo_fallback_loop(), name="demo-fallback"))
    yield
    for task in worker_tasks:
        task.cancel()
    if worker_tasks:
        await asyncio.gather(*worker_tasks, return_exceptions=True)
    worker_tasks.clear()


app = FastAPI(title="Exchange Stream Lab", version="1.0.0", description="Multi-exchange public market data streaming demo", lifespan=lifespan)


@app.get("/", include_in_schema=False)
async def dashboard():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
async def health():
    connected = [name for name, item in store.sources.items() if item["status"] == "CONNECTED"]
    return {"status": "ok", "mode": store.mode, "connected_exchanges": connected, "uptime_seconds": round(time.time() - STARTED_AT, 1)}


@app.get("/api/snapshot")
async def snapshot():
    return store.snapshot()


@app.get("/api/metrics")
async def metrics():
    return store.metrics()


@app.websocket("/ws")
async def market_socket(websocket: WebSocket):
    await websocket.accept()
    store.clients.add(websocket)
    await websocket.send_json({"type": "snapshot", "data": store.snapshot()})
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        store.clients.discard(websocket)
    except Exception:
        store.clients.discard(websocket)

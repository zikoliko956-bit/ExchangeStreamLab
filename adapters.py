from __future__ import annotations
from typing import Any

SYMBOLS = {"BTCUSDT", "ETHUSDT"}


def parse_binance_ticker(message: dict[str, Any]) -> dict[str, Any] | None:
    data = message.get("data", message)
    symbol = str(data.get("s", "")).upper()
    price = float(data.get("c", 0) or 0)
    if symbol not in SYMBOLS or price <= 0:
        return None
    return {"symbol": symbol, "price": price, "change_pct": float(data.get("P", 0) or 0),
            "volume_24h": float(data.get("v", 0) or 0), "exchange_ts_ms": float(data.get("E", 0) or 0)}


def parse_bybit_ticker(message: dict[str, Any]) -> dict[str, Any] | None:
    data = message.get("data")
    if not isinstance(data, dict):
        return None
    symbol = str(data.get("symbol", "")).upper()
    price = float(data.get("lastPrice", 0) or 0)
    if symbol not in SYMBOLS or price <= 0:
        return None
    return {"symbol": symbol, "price": price, "change_pct": float(data.get("price24hPcnt", 0) or 0) * 100,
            "volume_24h": float(data.get("volume24h", 0) or 0), "exchange_ts_ms": float(message.get("ts", 0) or 0)}


def parse_okx_ticker(message: dict[str, Any]) -> list[dict[str, Any]]:
    parsed = []
    for data in message.get("data", []):
        symbol = str(data.get("instId", "")).replace("-", "").upper()
        price = float(data.get("last", 0) or 0)
        if symbol not in SYMBOLS or price <= 0:
            continue
        opened = float(data.get("open24h", 0) or 0)
        parsed.append({"symbol": symbol, "price": price,
            "change_pct": ((price / opened) - 1) * 100 if opened > 0 else 0.0,
            "volume_24h": float(data.get("vol24h", 0) or 0), "exchange_ts_ms": float(data.get("ts", 0) or 0)})
    return parsed

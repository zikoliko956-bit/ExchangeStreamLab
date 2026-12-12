import os
os.environ["EXCHANGE_STREAM_DISABLE_WORKERS"] = "1"

from fastapi.testclient import TestClient
from app import MarketStore, app


def test_market_store_records_ticker_and_history():
    store = MarketStore()
    item = store.update("Binance", "BTCUSDT", 65000.25, 1.2, 123.0)
    assert item["price"] == 65000.25
    assert item["exchange"] == "Binance"
    assert store.mode == "LIVE_DATA"
    assert store.total_events == 1
    assert len(store.history["Binance:BTCUSDT"]) == 1


def test_market_store_rejects_invalid_price():
    store = MarketStore()
    try:
        store.update("Binance", "BTCUSDT", 0)
    except ValueError:
        pass
    else:
        raise AssertionError("zero price must be rejected")


def test_health_endpoint():
    with TestClient(app) as client:
        response = client.get("/api/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"


def test_snapshot_and_metrics_endpoints():
    with TestClient(app) as client:
        assert client.get("/api/snapshot").status_code == 200
        metrics = client.get("/api/metrics")
        assert metrics.status_code == 200
        assert "total_events" in metrics.json()


def test_dashboard_is_served():
    with TestClient(app) as client:
        response = client.get("/")
        assert response.status_code == 200
        assert "EXCHANGE STREAM LAB" in response.text


from adapters import parse_binance_ticker, parse_bybit_ticker, parse_okx_ticker


def test_parse_binance_combined_stream_payload():
    result = parse_binance_ticker({"stream": "btcusdt@ticker", "data": {
        "s": "BTCUSDT", "c": "67123.45", "P": "1.25", "v": "123.4", "E": 1700000000000
    }})
    assert result == {"symbol": "BTCUSDT", "price": 67123.45, "change_pct": 1.25,
                      "volume_24h": 123.4, "exchange_ts_ms": 1700000000000.0}


def test_parse_bybit_ticker_payload_converts_fraction_to_percent():
    result = parse_bybit_ticker({"ts": 1700000000123, "data": {
        "symbol": "ETHUSDT", "lastPrice": "3200.5", "price24hPcnt": "0.025", "volume24h": "900"
    }})
    assert result["symbol"] == "ETHUSDT"
    assert result["price"] == 3200.5
    assert result["change_pct"] == 2.5
    assert result["exchange_ts_ms"] == 1700000000123.0


def test_parse_okx_ticker_calculates_change_from_open():
    result = parse_okx_ticker({"data": [{
        "instId": "BTC-USDT", "last": "66000", "open24h": "65000",
        "vol24h": "55", "ts": "1700000000456"
    }]})
    assert len(result) == 1
    assert result[0]["symbol"] == "BTCUSDT"
    assert result[0]["change_pct"] == 100 * (66000 / 65000 - 1)


def test_parsers_ignore_unsubscribed_symbols_and_empty_messages():
    assert parse_binance_ticker({"data": {"s": "SOLUSDT", "c": "100"}}) is None
    assert parse_bybit_ticker({"op": "subscribe", "success": True}) is None
    assert parse_okx_ticker({"data": []}) == []


def test_live_tick_removes_simulated_values_from_snapshot():
    store = MarketStore()
    store.update("SIMULATOR", "BTCUSDT", 64000, simulated=True)
    store.update("Bybit", "BTCUSDT", 67000, simulated=False)
    snapshot = store.snapshot()
    assert all(not ticker["simulated"] for ticker in snapshot["tickers"])
    assert "SIMULATOR:BTCUSDT" not in store.history

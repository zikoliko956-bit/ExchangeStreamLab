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

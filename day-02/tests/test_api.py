# 5 simple tests for the API part: retry, give up, token refresh, incremental pull, schema change.
# Run from the project folder:   python3 -m pytest tests/test_api.py -v
# They use a tiny local web server built on the mock API logic, so no real API and no database are needed.

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

import pytest

project_folder = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(project_folder, "mock_api"))
sys.path.insert(0, os.path.join(project_folder, "ingest"))

pytest.importorskip("pydantic")
pytest.importorskip("requests")

from logic import MockState
from auth import TokenManager
from client import ApiClient, ApiError
from models import Order


def start_server(state):
    class Handler(BaseHTTPRequestHandler):
        def send(self, result):
            status, body, headers = result
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            for key in headers:
                self.send_header(key, headers[key])
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
            get = lambda key: form.get(key, [""])[0]
            self.send(state.issue_token(get("grant_type"), get("client_id"), get("client_secret")))

        def do_GET(self):
            url = urlparse(self.path)
            query = parse_qs(url.query)
            self.send(state.get_records(url.path.strip("/"), self.headers.get("Authorization", ""),
                                        query.get("updated_after", [""])[0],
                                        int(query.get("page", ["1"])[0]), int(query.get("page_size", ["500"])[0])))

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, "http://127.0.0.1:" + str(server.server_port)


def make_client(monkeypatch, state):
    monkeypatch.setenv("CLIENT_ID", "demo-client")
    monkeypatch.setenv("CLIENT_SECRET", "demo-secret")
    server, url = start_server(state)
    client = ApiClient(url, TokenManager(url))
    client.waits = []
    client.sleep = lambda seconds: client.waits.append(seconds)     # do not really wait in the tests
    client.rate_sleep = lambda seconds: None
    return server, client


def small_state(**extra):
    return MockState(order_count=30, customer_count=10, bad_orders=3, bad_customers=2, **extra)


def test_retry_with_backoff_then_success(monkeypatch):
    state = small_state()
    original = state.get_records
    calls = {"count": 0}

    def flaky(*args, **kwargs):
        calls["count"] = calls["count"] + 1
        if calls["count"] == 1:
            return 503, {"error": "down"}, {}
        if calls["count"] == 2:
            return 429, {"error": "slow down"}, {}
        return original(*args, **kwargs)

    state.get_records = flaky
    server, client = make_client(monkeypatch, state)
    body = client.get("/orders", {"updated_after": "", "page": 1, "page_size": 10})
    server.shutdown()
    assert len(body["data"]) == 10
    assert calls["count"] == 3
    assert client.waits[:2] == [1, 2]       # waits: 1 second, then 2 seconds


def test_gives_up_cleanly_after_5_retries(monkeypatch):
    state = small_state(fail_rate=1.0)        # every call fails with 500 or 503
    server, client = make_client(monkeypatch, state)
    with pytest.raises(ApiError) as problem:
        client.get("/orders", {"updated_after": "", "page": 1, "page_size": 10})
    server.shutdown()
    assert "failed after 5 retries" in str(problem.value)
    assert client.waits == [1, 2, 4, 8, 16]


def test_token_is_refreshed_when_expired_or_rejected(monkeypatch):
    state = small_state()
    server, client = make_client(monkeypatch, state)
    first = client.token_manager.get_token()
    client.token_manager.expires_at = 0                       # pretend the 15 minutes are over
    assert client.token_manager.get_token() != first

    state.tokens.clear()                                      # the server forgets the token: 401
    body = client.get("/customers", {"updated_after": "", "page": 1, "page_size": 5})
    server.shutdown()
    assert len(body["data"]) == 5                             # the client got a new token and tried again


def test_incremental_pull_returns_only_newer_records(monkeypatch):
    state = small_state()
    server, client = make_client(monkeypatch, state)
    everything = client.get("/orders", {"updated_after": "", "page": 1, "page_size": 500})
    newest = max(r["updated_at"] for r in everything["data"])
    nothing = client.get("/orders", {"updated_after": newest, "page": 1, "page_size": 500})
    state.simulate(new_orders=5, updated_orders=3, updated_customers=2)
    changed = client.get("/orders", {"updated_after": newest, "page": 1, "page_size": 500})
    server.shutdown()
    assert everything["total"] == 30
    assert nothing["total"] == 0
    assert changed["total"] >= 5


def test_simulate_gives_customers_a_new_city_and_a_new_time():
    state = small_state()
    before = {r["customer_id"]: (r.get("city_name"), r["updated_at"]) for r in state.customers}
    state.simulate(new_orders=1, updated_orders=1, updated_customers=3)
    moved = [r for r in state.customers if before[r["customer_id"]][0] != r.get("city_name")]
    assert len(moved) == 3
    for record in moved:
        assert record["updated_at"] >= before[record["customer_id"]][1]


def test_new_channel_field_does_not_break_the_model():
    old_order = {"order_id": "O1", "customer_id": "C1", "order_date": "2026-12-01", "quantity": 2,
                 "country_code": "IN", "store_id": "S001", "item_id": "I001", "item_price": 5.5,
                 "status": "placed", "updated_at": "2026-12-04T10:00:00"}
    new_order = dict(old_order, channel="web", some_future_field="x")
    assert Order.model_validate(old_order).channel is None
    assert Order.model_validate(new_order).channel == "web"
    with pytest.raises(Exception):
        Order.model_validate(dict(old_order, quantity=-3))

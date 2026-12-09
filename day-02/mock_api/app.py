# The mock API (FastAPI).
# Start it:   python3 mock_api/app.py      (it runs at http://localhost:8000)
# For value access : http://localhost:8000/view/orders
# Endpoints:
#   POST /token            OAuth2 client credentials (the token lives 15 minutes)
#   GET  /orders           ?updated_after=...&page=1&page_size=500
#   GET  /customers        ?updated_after=...&page=1&page_size=500
#   GET  /view/orders      for Chrome: a table of the data, no token needed (?page=1&page_size=50)
#   GET  /view/customers   same for customers
#   POST /admin/simulate   adds new orders and changes some old ones
#   POST /admin/schema_change   some records get extra fields, some get fewer fields
#   POST /admin/add_channel   from now on the orders carry a new field: channel

import html
import os
from urllib.parse import parse_qs

import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from logic import MockState

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))

state = MockState(
    fail_rate=float(os.getenv("FAIL_RATE", "0.1")),     # 0.1 = about 1 request in 10 fails
    client_id=os.getenv("CLIENT_ID", "demo-client"),
    client_secret=os.getenv("CLIENT_SECRET", "demo-secret"),
)
app = FastAPI(title="RetailCo mock API")


def reply(result):
    status, body, headers = result
    return JSONResponse(status_code=status, content=body, headers=headers)


@app.post("/token")
async def token(request: Request):
    # the body is form data: grant_type, client_id, client_secret

    form = parse_qs((await request.body()).decode())
    grant_type = form.get("grant_type", [""])[0]
    client_id = form.get("client_id", [""])[0]
    client_secret = form.get("client_secret", [""])[0]
    return reply(state.issue_token(grant_type, client_id, client_secret))


@app.get("/orders")
def orders(request: Request, updated_after: str = "", page: int = 1, page_size: int = 500):
    return reply(state.get_records("orders", request.headers.get("authorization", ""),
                                   updated_after, page, page_size))


@app.get("/customers")
def customers(request: Request, updated_after: str = "", page: int = 1, page_size: int = 500):
    return reply(state.get_records("customers", request.headers.get("authorization", ""),
                                   updated_after, page, page_size))


def make_table(name, page, page_size):
    # shows the same records the API serves, as a simple HTML table
    records = state.orders if name == "orders" else state.customers
    key = "order_id" if name == "orders" else "customer_id"
    records = sorted(records, key=lambda r: (r["updated_at"], r.get(key, "")))
    page_size = max(1, min(page_size, 500))
    total_pages = max(1, (len(records) + page_size - 1) // page_size)
    page = max(1, min(page, total_pages))
    rows = records[(page - 1) * page_size: page * page_size]

    columns = []
    for row in rows:
        for column in row:
            if column not in columns:
                columns.append(column)

    text = "<html><body style='font-family: sans-serif'>"
    text += "<h3>%s: page %s of %s (%s records in total)</h3>" % (name, page, total_pages, len(records))
    base = "/view/%s?page_size=%s&page=" % (name, page_size)
    if page > 1:
        text += "<a href='%s%s'>Previous</a> " % (base, page - 1)
    if page < total_pages:
        text += "<a href='%s%s'>Next</a>" % (base, page + 1)
    text += "<table border='1' cellpadding='4' style='border-collapse: collapse; margin-top: 8px'><tr>"
    for column in columns:
        text += "<th>%s</th>" % html.escape(column)
    text += "</tr>"
    for row in rows:
        text += "<tr>"
        for column in columns:
            text += "<td>%s</td>" % html.escape(str(row.get(column, "")))
        text += "</tr>"
    text += "</table></body></html>"
    return HTMLResponse(text)


@app.get("/view/orders")
def view_orders(page: int = 1, page_size: int = 50):
    return make_table("orders", page, page_size)


@app.get("/view/customers")
def view_customers(page: int = 1, page_size: int = 50):
    return make_table("customers", page, page_size)


@app.post("/admin/simulate")
def simulate():
    return state.simulate()


@app.post("/admin/schema_change")
def schema_change():
    return state.schema_change()


@app.post("/admin/add_channel")
def add_channel():
    return state.add_channel()


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000)

# The logic of the mock API (no FastAPI in this file).
# app.py only connects these functions to the web addresses.
# Keeping the logic here means the tests can use it without starting a web server.

import random
import time
from collections import deque
from datetime import datetime, timedelta

TOKEN_SECONDS = 15 * 60        # a token lives for 15 minutes
RATE_LIMIT = 60                # requests per minute
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
CITIES = {"IN": ["Mumbai", "Pune", "Delhi", "Chennai"],
          "AE": ["Dubai", "Abu Dhabi", "Sharjah"],
          "SA": ["Riyadh", "Jeddah", "Dammam"]}


def now_text():
    return datetime.now().strftime(TIME_FORMAT)


# ---- Stores and items: the same ones that the file pipeline uses ----
def make_store_list():
    # S001-S050 are the old stores, S051-S100 are the new stores of the store master
    stores = []
    old = [("IN", 20), ("AE", 15), ("SA", 15)]
    new = [("IN", 20), ("AE", 15), ("SA", 15)]
    number = 1
    for group in [old, new]:
        for country, count in group:
            for i in range(count):
                stores.append(("S%03d" % number, country))
                number = number + 1
    return stores


def make_item_list():
    # the same 22 items and the same prices as the file data (same seed, same order)
    random.seed(42)
    catalog = {
        "Grocery": 6, "Beverages": 4, "Electronics": 4, "Home": 4, "Personal Care": 4,
    }
    price_range = {"Grocery": (2, 25), "Beverages": (1, 8), "Electronics": (8, 60),
                   "Home": (5, 40), "Personal Care": (3, 20)}
    items = []
    number = 1
    for category, count in catalog.items():
        low, high = price_range[category]
        for i in range(count):
            items.append(("I%03d" % number, round(random.uniform(low, high), 2)))
            number = number + 1
    return items


class MockState:
    def __init__(self, fail_rate=0.0, client_id="demo-client", client_secret="demo-secret",
                 order_count=10000, customer_count=5000, bad_orders=50, bad_customers=25, seed=2026):
        self.fail_rate = fail_rate
        self.client_id = client_id
        self.client_secret = client_secret
        self.tokens = {}                  # token -> expiry time
        self.request_times = deque()      # times of the last requests (for the rate limit)
        self.channel_on = False           # the mentor switches this on mid-day
        self.random = random.Random(seed)
        self.stores = make_store_list()
        self.items = make_item_list()
        self.orders = []
        self.customers = []
        self.bad_ids = set()              # records that we planted a mistake in
        self.build_customers(customer_count, bad_customers)
        self.build_orders(order_count, bad_orders, customer_count)

    # ------------------------------------------------------------------
    # Fake data
    # ------------------------------------------------------------------
    def random_time(self, days_back):
        seconds = self.random.randint(0, days_back * 24 * 3600)
        return (datetime.now() - timedelta(seconds=seconds)).strftime(TIME_FORMAT)

    def build_customers(self, count, bad_count):
        first = ["Aarav", "Vivaan", "Aditya", "Ishaan", "Riya", "Ananya", "Priya", "Kabir",
                 "Omar", "Fatima", "Yusuf", "Layla", "Khalid", "Noor", "Sara", "Hassan"]
        last = ["Sharma", "Verma", "Patel", "Khan", "Nair", "Singh", "Al Farsi", "Haddad", "Rao", "Gupta"]
        countries = CITIES
        for number in range(1, count + 1):
            name = self.random.choice(first) + " " + self.random.choice(last)
            country = self.random.choice(list(countries))
            signup = datetime.now() - timedelta(days=self.random.randint(30, 900))
            self.customers.append({
                "customer_id": "C%05d" % number,
                "customer_name": name,
                "email": name.lower().replace(" ", ".") + str(number) + "@mail.com",
                "phone": "+" + str(self.random.randint(10, 99)) + "-" + str(self.random.randint(7000000000, 9999999999)),
                "country_code": country,
                "city_name": self.random.choice(countries[country]),
                "signup_date": signup.strftime("%Y-%m-%d"),
                "updated_at": self.random_time(3),
            })
        # plant mistakes
        for record in self.random.sample(self.customers, bad_count):
            self.bad_ids.add(record["customer_id"])
            mistake = self.random.choice(["email", "name", "country", "future_date"])
            if mistake == "email":
                record["email"] = "not-an-email"
            elif mistake == "name":
                del record["customer_name"]
            elif mistake == "country":
                record["country_code"] = "XX"
            else:
                record["signup_date"] = (datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d")

    def build_orders(self, count, bad_count, customer_count):
        for number in range(1, count + 1):
            store_id, country = self.random.choice(self.stores)
            item_id, price = self.random.choice(self.items)
            self.orders.append({
                "order_id": "ORD-API-%06d" % number,
                "customer_id": "C%05d" % self.random.randint(1, customer_count),
                "order_date": (datetime.now() - timedelta(days=self.random.randint(0, 29))).strftime("%Y-%m-%d"),
                "quantity": self.random.randint(1, 10),
                "country_code": country,
                "store_id": store_id,
                "item_id": item_id,
                "item_price": price,
                "status": self.random.choice(["placed", "shipped", "delivered"]),
                "updated_at": self.random_time(3),
            })
        for record in self.random.sample(self.orders, bad_count):
            self.bad_ids.add(record["order_id"])
            mistake = self.random.choice(["customer", "quantity", "date", "country"])
            if mistake == "customer":
                del record["customer_id"]
            elif mistake == "quantity":
                record["quantity"] = -3
            elif mistake == "date":
                record["order_date"] = "2026-13-45"
            else:
                record["country_code"] = "XX"

    # ------------------------------------------------------------------
    # Admin: simulate changes during the day
    # ------------------------------------------------------------------
    def add_channel(self):
        # from now on, new and updated orders carry a new field: channel
        self.channel_on = True
        changed = self.update_orders(50)
        return {"channel_on": True, "orders_updated": changed}

    def schema_change(self):
        # a messy day: some records get EXTRA fields, some records come with FEWER fields
        good_orders = [r for r in self.orders if r["order_id"] not in self.bad_ids]
        picked = self.random.sample(good_orders, 70)
        extra = picked[:40]
        missing_status = picked[40:50]
        for record in extra:
            # two extra columns: the pipeline does not know them (they stay in the raw file only)
            record["discount_percent"] = self.random.choice([0, 5, 10, 15])
            record["coupon_code"] = self.random.choice(["WELCOME10", "FESTIVE15", "SAVE5"])
            record["updated_at"] = now_text()
        for record in missing_status:
            # a required field is gone: Pydantic rejects the record (goes to stg_api_rejects)
            del record["status"]
            record["updated_at"] = now_text()
            self.bad_ids.add(record["order_id"])

        good_customers = [r for r in self.customers if r["customer_id"] not in self.bad_ids]
        missing_optional = self.random.sample(good_customers, 20)
        for record in missing_optional:
            # optional fields are gone: the record still passes, the values are empty (NULL)
            record.pop("phone", None)
            record.pop("city_name", None)
            record["updated_at"] = now_text()
        return {"orders_with_extra_fields": len(extra),
                "orders_missing_status": len(missing_status),
                "customers_missing_phone_and_city": len(missing_optional)}

    def update_orders(self, how_many):
        good = [r for r in self.orders if r["order_id"] not in self.bad_ids]
        changed = 0
        for record in self.random.sample(good, how_many):
            record["status"] = self.random.choice(["placed", "shipped", "delivered"])
            record["quantity"] = self.random.randint(1, 10)
            record["updated_at"] = now_text()
            if self.channel_on:
                record["channel"] = self.random.choice(["web", "app", "store"])
            changed = changed + 1
        return changed

    def simulate(self, new_orders=100, updated_orders=200, updated_customers=50):
        start = len(self.orders) + 1
        for number in range(start, start + new_orders):
            store_id, country = self.random.choice(self.stores)
            item_id, price = self.random.choice(self.items)
            record = {
                "order_id": "ORD-API-%06d" % number,
                "customer_id": "C%05d" % self.random.randint(1, len(self.customers)),
                "order_date": datetime.now().strftime("%Y-%m-%d"),
                "quantity": self.random.randint(1, 10),
                "country_code": country,
                "store_id": store_id,
                "item_id": item_id,
                "item_price": price,
                "status": "placed",
                "updated_at": now_text(),
            }
            if self.channel_on:
                record["channel"] = self.random.choice(["web", "app", "store"])
            self.orders.append(record)
        self.update_orders(updated_orders)
        good = [r for r in self.customers if r["customer_id"] not in self.bad_ids]
        for record in self.random.sample(good, updated_customers):
            # the customer moves to another city of the same country: a new version of the customer
            other_cities = [c for c in CITIES[record["country_code"]] if c != record.get("city_name")]
            record["city_name"] = self.random.choice(other_cities)
            record["updated_at"] = now_text()
        return {"new_orders": new_orders, "updated_orders": updated_orders,
                "updated_customers": updated_customers, "channel_on": self.channel_on}


    # The endpoints. Each one returns (status code, body, headers)

    
    def issue_token(self, grant_type, client_id, client_secret):
        if grant_type != "client_credentials":
            return 400, {"error": "unsupported_grant_type"}, {}
        if client_id != self.client_id or client_secret != self.client_secret:
            return 401, {"error": "invalid_client"}, {}
        token = "token-" + str(self.random.randint(10 ** 9, 10 ** 10))
        self.tokens[token] = time.time() + TOKEN_SECONDS
        return 200, {"access_token": token, "token_type": "Bearer", "expires_in": TOKEN_SECONDS}, {}

    def check_rate_limit(self):
        now = time.time()
        while len(self.request_times) > 0 and now - self.request_times[0] > 60:
            self.request_times.popleft()
        if len(self.request_times) >= RATE_LIMIT:
            wait = int(60 - (now - self.request_times[0])) + 1
            return 429, {"error": "rate limit: 60 requests per minute"}, {"Retry-After": str(wait)}
        self.request_times.append(now)
        return None

    def check_token(self, authorization):
        if not authorization.startswith("Bearer "):
            return 401, {"error": "missing token"}, {}
        token = authorization[len("Bearer "):]
        if token not in self.tokens or self.tokens[token] < time.time():
            return 401, {"error": "invalid or expired token"}, {}
        return None

    def get_records(self, name, authorization, updated_after="", page=1, page_size=500):
        problem = self.check_rate_limit()
        if problem:
            return problem
        problem = self.check_token(authorization)
        if problem:
            return problem
        if self.random.random() < self.fail_rate:
            code = self.random.choice([500, 503])
            return code, {"error": "random server error"}, {}

        records = self.orders if name == "orders" else self.customers
        key = "order_id" if name == "orders" else "customer_id"
        page_size = max(1, min(page_size, 500))
        found = [r for r in records if r["updated_at"] > updated_after]
        found.sort(key=lambda r: (r["updated_at"], r.get(key, "")))
        total_pages = max(1, (len(found) + page_size - 1) // page_size)
        start = (page - 1) * page_size
        return 200, {"data": found[start:start + page_size], "page": page,
                     "total_pages": total_pages, "total": len(found)}, {}

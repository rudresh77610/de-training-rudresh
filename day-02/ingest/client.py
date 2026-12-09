# Calls the API. Two jobs:
#   1. stay under 60 requests per minute (wait between calls)
#   2. retry with exponential backoff on HTTP 429 and 5xx, and give up cleanly after 5 retries

import logging
import time

import requests

log = logging.getLogger("api_ingest")

MAX_RETRIES = 5
MIN_SECONDS_BETWEEN_CALLS = 1.1      # 60 requests per minute = 1 per second, plus a little room


class ApiError(Exception):
    pass


class ApiClient:
    def __init__(self, base_url, token_manager):
        self.base_url = base_url
        self.token_manager = token_manager
        self.last_call = 0
        self.sleep = time.sleep           # waits before a retry (the tests replace this)
        self.rate_sleep = time.sleep      # waits to stay under the rate limit (the tests replace this too)

    def wait_for_rate_limit(self):
        wait = MIN_SECONDS_BETWEEN_CALLS - (time.time() - self.last_call)
        if wait > 0:
            self.rate_sleep(wait)
        self.last_call = time.time()

    def get(self, path, params):
        refreshed_after_401 = False
        retries = 0
        while True:
            self.wait_for_rate_limit()
            headers = {"Authorization": "Bearer " + self.token_manager.get_token()}
            try:
                response = requests.get(self.base_url + path, params=params, headers=headers, timeout=30)
                status = response.status_code
            except requests.exceptions.RequestException as error:
                response = None
                status = "connection error: " + type(error).__name__

            if status == 200:
                return response.json()

            if status == 401 and not refreshed_after_401:
                # the token is not valid (for example it expired): get a new one and try once more
                log.warning("%s returned 401, getting a new token", path)
                self.token_manager.refresh()
                refreshed_after_401 = True
                continue

            # retry on: connection error, 429 (too many requests), and any 5xx
            retryable = (not isinstance(status, int)) or status == 429 or status >= 500
            if not retryable:
                raise ApiError(path + " failed with status " + str(status) + " (not retried)")

            if retries == MAX_RETRIES:
                message = path + " " + str(params) + " failed after " + str(MAX_RETRIES) \
                    + " retries, last status: " + str(status)
                log.error(message)
                raise ApiError(message)

            wait = 2 ** retries                  # 1, 2, 4, 8, 16 seconds
            if response is not None and response.headers.get("Retry-After"):
                wait = max(wait, int(response.headers["Retry-After"]))
            retries = retries + 1
            log.warning("%s got %s. Retry %s of %s in %s seconds", path, status, retries, MAX_RETRIES, wait)
            self.sleep(wait)

# Gets the OAuth2 token (client credentials) and refreshes it before it expires.
# The client ID and secret come from environment variables (the .env file).

import logging
import os
import time

import requests

log = logging.getLogger("api_ingest")


class TokenManager:
    def __init__(self, base_url):
        self.base_url = base_url
        self.client_id = os.getenv("CLIENT_ID", "")
        self.client_secret = os.getenv("CLIENT_SECRET", "")
        self.token = None
        self.expires_at = 0

    def get_token(self):
        # ask for a new token when we have none, or when less than 60 seconds are left
        if self.token is None or time.time() > self.expires_at - 60:
            self.refresh()
        return self.token

    def refresh(self):
        if self.client_id == "" or self.client_secret == "":
            raise Exception("CLIENT_ID or CLIENT_SECRET is missing. Put them in the .env file.")
        response = requests.post(self.base_url + "/token", timeout=30, data={
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
        })
        if response.status_code != 200:
            raise Exception("Could not get a token. Status " + str(response.status_code))
        body = response.json()
        self.token = body["access_token"]
        self.expires_at = time.time() + body["expires_in"]
        log.info("Got a new access token (valid for %s seconds)", body["expires_in"])

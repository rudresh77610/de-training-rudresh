# Pydantic models: the schema of an order and a customer.
# A record that does not fit the model is rejected (it goes to stg_api_rejects).
#
# Schema change: "channel" is optional, so old records (without it) and new records (with it) both pass.
# Any other field that we do not know is ignored here, but it stays in the raw JSON Lines file.
#
# Two small cleaning steps run BEFORE the checks:
#   1. country_code: spaces are removed and the letters made uppercase (" in " becomes "IN"), then it is validated
#   2. optional fields (channel, phone, city_name): empty text "" becomes None (NULL in the database)

import re
from datetime import date, datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict, field_validator

VALID_COUNTRIES = ["IN", "AE", "SA"]


class Order(BaseModel):
    model_config = ConfigDict(extra="ignore")

    order_id: str
    customer_id: str
    order_date: date
    quantity: int
    country_code: str
    store_id: str
    item_id: str
    item_price: float
    status: str
    updated_at: datetime
    channel: Optional[str] = None        # new field, added by the API later

    @field_validator("country_code", mode="before")
    @classmethod
    def clean_country(cls, value):
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("channel", mode="before")
    @classmethod
    def empty_text_to_none(cls, value):
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator("order_id", "customer_id", "store_id", "item_id", "status")
    @classmethod
    def not_empty(cls, value):
        if value.strip() == "":
            raise ValueError("must not be empty")
        return value

    @field_validator("quantity")
    @classmethod
    def quantity_above_zero(cls, value):
        if value <= 0:
            raise ValueError("quantity must be above 0")
        return value

    @field_validator("item_price")
    @classmethod
    def price_not_negative(cls, value):
        if value < 0:
            raise ValueError("item_price must not be negative")
        return value

    @field_validator("country_code")
    @classmethod
    def country_is_valid(cls, value):
        if value not in VALID_COUNTRIES:
            raise ValueError("country_code must be one of " + ", ".join(VALID_COUNTRIES))
        return value


class Customer(BaseModel):
    model_config = ConfigDict(extra="ignore")

    customer_id: str
    customer_name: str
    email: str
    phone: Optional[str] = None
    country_code: str
    city_name: Optional[str] = None
    signup_date: date
    updated_at: datetime

    @field_validator("country_code", mode="before")
    @classmethod
    def clean_country(cls, value):
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("phone", "city_name", mode="before")
    @classmethod
    def empty_text_to_none(cls, value):
        if isinstance(value, str) and value.strip() == "":
            return None
        return value

    @field_validator("customer_id", "customer_name")
    @classmethod
    def not_empty(cls, value):
        if value.strip() == "":
            raise ValueError("must not be empty")
        return value

    @field_validator("email")
    @classmethod
    def email_looks_right(cls, value):
        if re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", value) is None:
            raise ValueError("email is not valid")
        return value

    @field_validator("country_code")
    @classmethod
    def country_is_valid(cls, value):
        if value not in VALID_COUNTRIES:
            raise ValueError("country_code must be one of " + ", ".join(VALID_COUNTRIES))
        return value

    @field_validator("signup_date")
    @classmethod
    def signup_not_in_future(cls, value):
        if value > date.today():
            raise ValueError("signup_date is in the future")
        return value


ORDER_COLUMNS = ["order_id", "customer_id", "order_date", "quantity", "country_code", "store_id",
                 "item_id", "item_price", "status", "updated_at", "channel"]
CUSTOMER_COLUMNS = ["customer_id", "customer_name", "email", "phone", "country_code", "city_name",
                    "signup_date", "updated_at"]

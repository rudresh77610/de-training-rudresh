-- country_ref: the currency and the time zone of each country.
-- order_date in the sales data is the LOCAL date of the store, so the time zone is needed
-- whenever one moment ("now") has to be turned into each country's local date.
CREATE TABLE IF NOT EXISTS country_ref (
    country_code   TEXT PRIMARY KEY,
    currency_code  TEXT NOT NULL,
    timezone       TEXT NOT NULL          -- IANA name, for example Asia/Dubai
);

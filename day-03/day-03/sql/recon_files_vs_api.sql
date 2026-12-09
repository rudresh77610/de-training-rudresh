-- Reconciliation report: source files (Day 1) against the API tables (Day 2), by country and date.
-- The logic is in the view views/vw_reconciliation.sql (read its comment for the status values).
-- PostgreSQL only (retailco_database).
SELECT * FROM vw_reconciliation ORDER BY order_date, country_code;

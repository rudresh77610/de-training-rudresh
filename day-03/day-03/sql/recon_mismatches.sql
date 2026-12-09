-- The mismatches only: every country/date that is not a clean MATCH. PostgreSQL only.
-- status EXPLAINED_BY_REJECTS = the difference is exactly the rows the API pipeline rejected.
-- Any other status needs a look.
SELECT * FROM vw_reconciliation_mismatches ORDER BY status, order_date, country_code;

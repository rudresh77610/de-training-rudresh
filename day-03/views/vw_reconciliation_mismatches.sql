-- vw_reconciliation_mismatches (PostgreSQL only): only the country/date rows that are NOT a clean MATCH.
-- Read the status column: EXPLAINED_BY_REJECTS is a known, accounted difference, the others need a look.
CREATE OR REPLACE VIEW vw_reconciliation_mismatches AS
SELECT *
FROM vw_reconciliation
WHERE status <> 'MATCH';

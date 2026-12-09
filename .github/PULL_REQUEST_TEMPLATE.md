Closes #

## Summary

- 

## Financial & Engineering Invariant Checklist

- [ ] **Zero float drift:** All monetary/rate calculations use integer nanodollars (`BIGINT` / `BigInt`); no `float` money conversion introduced.
- [ ] **Balanced append-only journals:** Every new ledger posting writes `>= 2` positive lines with `SUM(DEBIT) == SUM(CREDIT)` and deterministic sorted lock ordering.
- [ ] **5-assertion reconciliation `CLEAN`:** Verified `POST /v1/reconciliation/run` remains `CLEAN` across usage revenue, Stripe clearing, active holds, and grant backing.
- [ ] **Roadmap tracking:** Updated `docs/ROADMAP.md` checkbox if this PR completes a scheduled roadmap milestone.
- [ ] **CI verified:** `ruff check`, `ruff format --check`, `pytest` (SQLite WAL & PostgreSQL 16), and `apps/console` Next.js production build pass.

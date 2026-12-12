# Contributing to Real-Time Banking Data Platform

1. Fork or branch from `main` using descriptive branch names (`feat/...`, `fix/...`, `docs/...`).
2. Ensure Python code adheres to PEP 8 (`ruff check .` and `ruff format --check .`).
3. Keep all financial amounts in `Decimal` / `NUMERIC(18, 4)` — never use floating-point arithmetic for monetary balances or ledger postings.
4. Maintain synthetic data only — never commit real PII, credentials, `.env`, or large generated datasets.
5. Run unit tests (`pytest -m unit`) and frontend tests (`npm test`) before opening a pull request.

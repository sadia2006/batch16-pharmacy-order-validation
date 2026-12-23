# Batch 16 - Python Task 7

Validates, cleanses, quarantines, transforms, loads, and archives pharmacy order CSV files.

## Setup

1. Create/configure `config/settings.ini` from `config/settings.example.ini`.
2. Install dependencies:

   `python -m pip install -r requirements.txt`

3. Ensure the configured PostgreSQL database and user exist and the user can create/use `stg_clean_pharmacy_orders`.
4. Run:

   `python src/validate_clean_transform.py`

## Project paths

Operational files are resolved from the repository root. Valid incoming CSV files are archived after successful database loading; failed file gates route files to `data/rejected/`. The persistent run log is created once and appended to subsequent runs.

## Git

Create the requested feature branch:

`git switch -c feature/pharmacy-order-validation`

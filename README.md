# Job Search Operations Platform — Code Showcase

A multi-user job search operations platform: it collects job postings from
multiple sources, scores each posting against a user's profile, prepares
tailored application documents, and tracks the pipeline end to end.

Designed and directed by a solutions consultant working through AWM
Consulting. The production codebase is private; this repository carries the
architecture and representative code samples so reviewers can judge the
depth of the work without access to the full system.

## The system at a glance

- Codebase: roughly 127,000 lines of Python across about 365 files,
  application and test suites together.
- Data layer: migrated from SQLite to PostgreSQL with no layer thrown away.
  Every row is owner-stamped, and tenant isolation is enforced in the
  backend on every query, not in the interface.
- Collection engine: in its live proof run, the engine gathered and scored
  228 job postings automatically, with zero manual fetches.
- Document engine: composes cover letters and selects resume variants from
  an evidence catalog under a written composition contract, with character
  budgets and verification steps.
- Built by directing AI coding agents under a formal task, review, and
  acceptance cycle: published task packages, independent review, and
  counted acceptance checks before anything merges.

## Samples in this repository

- `samples/database.py` — the persistence layer: schema management,
  migrations, and the intake backlog that feeds analysis.
- `samples/collection_window.py` — the collection engine's windowing:
  how posting intake is scheduled, bounded, and resumed.
- `samples/tenancy_slice_excerpt.py` — an excerpt of the PostgreSQL
  tenancy slice: owner-scoped reads and writes, fenced work claims with
  leases, and idempotent operations. Internal schema and fixture names
  are neutralized in this excerpt; the logic is unchanged.

## What is not here

Credentials, connection strings, personal data, and the scoring weights
are never published. The full codebase is available to serious reviewers
by private arrangement.


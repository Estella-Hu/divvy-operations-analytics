# Divvy Project Development Guide

## Project structure

- `agent_app/`: Python backend and SQL agent.
- `data/`: Application content and domain prompts.
- `pipelines/divvy/`: Collection, transformation, analysis, and verification.
- `docs/divvy-project.md`: Architecture, findings, and limitations.
- `docs/divvy-local-runbook.md`: Local pipeline instructions.
- `docs/divvy-data-and-services.md`: Data acquisition and service setup.
- `docs/divvy-cloud-runbook.md`: Optional cloud validation.
- `submission_evidence/divvy/`: Curated results and verification evidence.

## Environments and checks

Use mise and uv. The application uses `.venv`; the pipeline uses
`.venv-pipeline`. Run commands from the repository root.

- `mise run test-python`
- `mise run cli-check-content`
- `mise run build-web`
- `mise run dev`

## Data interpretation

- `daily_trips` contains daily historical trip summaries.
- `station_activity` contains station activity by source month.
- Historical trip tables do not provide current bike availability.
- Departure and arrival differences are event counts, not inventory loss.
- Observed zero-bike shares are not time-weighted shortage durations.

## Evidence and credentials

Keep credentials and raw generated artifacts out of Git.
Preserve scaffold attribution.
When changing curated evidence files, update their manifest checksums
and verify the manifest.
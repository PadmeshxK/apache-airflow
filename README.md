# Apache Airflow Markdown Workflows

A local Apache Airflow 3.2.2 project that processes Markdown files in `dags/test_docs/`.

## Workflows

- **`document_report`** counts words and publishes a `document_report_ready` asset event. It runs daily at midnight UTC or on demand.
- **`document_report_summary`** runs on that asset event and logs the document and word totals.
- **`markdown_ingestion`** chunks each file in a mapped task, saves it to PostgreSQL, and logs the ingestion results.

## Run locally

With Docker and Docker Compose 2.24 or later installed, run this from the repository root.

```bash
docker compose up -d
```

Compose sets up the `ingestion_demo` database and the worker's `ingest_db` connection.

1. Open `http://localhost:8081` and sign in with `airflow` / `airflow`.
2. Unpause `document_report` and `document_report_summary`. Trigger `document_report`, then open the automatically started summary run.
3. Unpause and trigger `markdown_ingestion`. Open the `summarize_ingestion` task log to see the results.

Stop the project with `docker compose down`.

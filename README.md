# Apache Airflow Document Report

A local Apache Airflow 3.2.2 project that counts words in Markdown files and automatically starts a summary workflow when the report is ready.

## Workflows

- **`document_report`** reads Markdown files from `dags/test_docs/`, counts their words, and publishes a `document_report_ready` asset event with the totals. It runs daily at midnight UTC and can also be triggered manually.
- **`document_report_summary`** starts when Airflow receives that asset event. It reads the totals from the event and prints them to the task log.

## Run locally

With Docker and Docker Compose installed, run these commands from the repository root.

```bash
mkdir -p logs config plugins
test -f .env || printf 'AIRFLOW_UID=%s\n' "$(id -u)" > .env
docker compose up -d
```

## Try the workflows

1. Open `http://localhost:8081` and sign in with the local demo credentials `airflow` / `airflow`.
2. Unpause both DAGs and trigger `document_report`.
3. Once the report succeeds, open the automatically triggered `document_report_summary` run.
4. Check the `print_summary` task log. The included sample produces **1 document and 5 words**.

To try different inputs, add Markdown files to `dags/test_docs/` and trigger the report again.

## Stop the project

```bash
docker compose down
```
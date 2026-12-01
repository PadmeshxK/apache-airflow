from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task, Asset, get_current_context

DOCS = Path("/opt/airflow/dags/test_docs")
REPORT_READY = Asset("document_report_ready")

@dag(
    dag_id="document_report",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
)
def document_report():
    @task(retries=1, retry_delay=timedelta(seconds=10))
    def discover_documents() -> list[str]:
        filenames = sorted(path.name for path in DOCS.glob("*.md"))
        if not filenames:
            raise FileNotFoundError(f"No Markdown files found in {DOCS}")
        return filenames

    @task(multiple_outputs=False)
    def count_words(filenames: list[str]) -> dict[str, int]:
        counts = {}
        for filename in filenames:
            text = (DOCS / filename).read_text(encoding="utf-8")
            counts[filename] = len(text.split())
        return counts

    @task(outlets=[REPORT_READY])
    def print_report(counts: dict[str, int]) -> None:
        for filename, word_count in counts.items():
            print(f"{filename}: {word_count} words")
        print(f"Total documents: {len(counts)}")
        context = get_current_context()
        context["outlet_events"][REPORT_READY].extra = {
            "total_documents": len(counts),
            "total_words": sum(counts.values()),
        }

    filenames = discover_documents()
    counts = count_words(filenames)
    print_report(counts)


document_report()
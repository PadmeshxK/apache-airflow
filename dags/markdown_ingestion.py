from airflow.sdk import dag, task, Asset, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pathlib import Path

DOCS = Path("/opt/airflow/dags/test_docs")
@dag(
    dag_id="markdown_ingestion",
    schedule=None
)
def markdown_ingestion():
    @task
    def get_markdown_files() -> list[str]:
        filenames = sorted(path.name for path in DOCS.glob("*.md"))
        if not filenames:
            raise FileNotFoundError(f"No Markdown files found in {DOCS}")
        return filenames

    @task
    def process_markdown_file(filename: str) -> dict:
        postgres_hook = PostgresHook(postgres_conn_id="ingest_db", log_sql=False)
      
        text = (DOCS / filename).read_text(encoding="utf-8")
        list_of_lines = [t for t in text.splitlines()]

        while list_of_lines and not list_of_lines[0].strip():
            list_of_lines.pop(0)  

        if not list_of_lines:
            print(f"{filename}: No content found.")
            return {
                "status":"skipped",
                "data": {"filename": filename, "title": None, "chunk_count": 0},
            }

        first_line = list_of_lines[0]
        heading = first_line.lstrip(" ")
        leading_spaces = len(first_line) - len(heading)
        if leading_spaces <= 3 and heading.rstrip().startswith("# "):
            title = heading[2:].strip()
            list_of_lines = list_of_lines[1:]
        else:
            title = filename.rsplit('.', 1)[0]
        chunks = []
        current_chunk = ""
        for line in list_of_lines:
            if line.strip() == '':
                if current_chunk:
                    chunks.append(current_chunk)
                    current_chunk = ""
            else:
                current_chunk += line + "\n"
        if current_chunk:
            chunks.append(current_chunk)

        sql = "INSERT INTO documents (filename, title, chunks) VALUES (%s, %s, %s) ON CONFLICT (filename) DO UPDATE SET title = EXCLUDED.title, chunks = EXCLUDED.chunks;"

        postgres_hook.run(sql, parameters=(filename, title, chunks))
        print(f"{filename}: Title: {title}")
        print(f"{filename}: Number of chunks: {len(chunks)}")

        read_sql = "SELECT filename, title, cardinality(chunks) AS chunk_count FROM documents WHERE filename = %s;"
        saved_filename, saved_title, chunk_count = postgres_hook.get_first(read_sql, parameters=(filename,))

        return {
            "status": "saved",
            "data": {"filename": saved_filename, "title": saved_title, "chunk_count": chunk_count}
        }

    @task
    def summarize_ingestion(results: list[dict]) -> None:
        for result in results:
            status = result["status"]
            data = result["data"]
            filename = data["filename"]
            title = data["title"]
            chunk_count = data["chunk_count"]
            if status == "saved":
                print(f"{filename}: Ingested successfully. Title: {title}, Chunks: {chunk_count}")
            elif status == "skipped":
                print(f"{filename}: Skipped ingestion. No content found.")
            else:
                print(f"{filename}: Unknown status '{status}'.")
                
    filenames = get_markdown_files()
    results = process_markdown_file.expand(filename=filenames)
    summarize_ingestion(results)

markdown_ingestion()

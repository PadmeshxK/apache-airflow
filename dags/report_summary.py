from airflow.sdk import dag, task, Asset, get_current_context

REPORT_READY = Asset("document_report_ready")

@dag(
    dag_id="document_report_summary",
    schedule=[REPORT_READY]
)
def document_report_summary():
    @task
    def print_summary():
        context = get_current_context()
        asset_events = context["triggering_asset_events"]
        print(f"Asset event keys: {asset_events.keys()}")
        report_events = asset_events.get(REPORT_READY, [])

    

        if not report_events:
            print("No triggering report events found.")
            return

        for report_event in report_events:
            data = report_event.extra
            print(f"Documents: {data.get('total_documents', 'unavailable')}")
            print(f"Words: {data.get('total_words', 'unavailable')}")
       



    print_summary()

document_report_summary()
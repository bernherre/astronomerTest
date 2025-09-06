"""
## Example JSON ETL DAG

This DAG loads a JSON file, adds a field, and prints the result.
"""

from airflow.decorators import dag, task
from pendulum import datetime
import json
import os

@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "Astro", "retries": 3},
    tags=["example"],
)
def json():
    @task
    def add_json(path: str, _key: str = "created_at", field: str = None) -> dict:
        with open(path, "r") as f:
            dict_json = json.load(f)
        if field is None:
            field = _key
        value = dict_json.get(_key)
        dict_json[field] = value
        # Push eid and added field to XCom
        eid = dict_json.get("eid", "NO_EID")
        print(f"eid | added_field: {eid}|{field}")
        return dict_json

    @task
    def print_json(data: dict):
        print("Final JSON:", data)

    # Set your JSON file path here (relative to the DAGs folder)


    json_path = os.path.join(os.path.dirname(__file__), "example.json")
    result = add_json(json_path)
    print_json(result)

json()
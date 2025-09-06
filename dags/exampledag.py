"""
## Astronaut ETL example DAG

This DAG queries the list of astronauts currently in space from the
Open Notify API and prints each astronaut's name and flying craft.

There are two tasks, one to get the data from the API and save the results,
and another to print the results. Both tasks are written in Python using
Airflow's TaskFlow API, which allows you to easily turn Python functions into
Airflow tasks, and automatically infer dependencies and pass data.

The second task uses dynamic task mapping to create a copy of the task for
each Astronaut in the list retrieved from the API. This list will change
depending on how many Astronauts are in space, and the DAG will adjust
accordingly each time it runs.

For more explanation and getting started instructions, see our Write your
first DAG tutorial: https://www.astronomer.io/docs/learn/get-started-with-airflow

![Picture of the ISS](https://www.esa.int/var/esa/storage/images/esa_multimedia/images/2010/02/space_station_over_earth/10293696-3-eng-GB/Space_Station_over_Earth_card_full.jpg)
"""

from airflow.sdk.definitions.asset import Asset
from airflow.decorators import dag, task
from pendulum import datetime
import json


# Define the basic parameters of the DAG, like schedule and start_date
@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "Astro", "retries": 3},
    tags=["example"],
)
def example_astronauts( path: str, _key: str = None, field: str = None,**context):

    # Define tasks
    @task(
        # Define a dataset outlet for the task. This can be used to schedule downstream DAGs when this task has run.
        outlets=[Asset("current_astronauts")]
    ) 
    def get_astronauts(path: str, _key: str = None, field: str = None) -> dict:
        try:   
            file= load_json(path)
            event = initial_values( file, None)
            value_to_add = get_additional_value( file, field , _key)
            final_dict = include_additional_value(_key , field,  event, value_to_add) 
            
        except Exception:
                print("Error on initial file")

        if field is None:
                field = _key
        context["ti"].xcom_push(
                key="eid | added_field", value=str(get_eid(path))+"|"+field )
        return final_dict
    @task
    def print_astronaut_craft( ) -> None:
        """
        This task creates a print statement with the name of an
        Astronaut in space and the craft they are flying on from
        the API request results of the previous task, along with a
        greeting which is hard-coded in this example.
        """
        craft = get_eid(path)
        file= load_json(path)
        event = initial_values( file, None)
        name = event['name']
        

        print(f"{name} is currently in space flying on the {craft}!")

def load_json(path: str) -> dict:
    dict_json=json.loads(open(path, 'r').read())
    return dict_json

def initial_values( dict_json:dict, key : str)-> dict:
    if key == None :
        key = "event"        
    return dict_json[key]

    
def get_additional_value(dict_json:dict, field: str, _key: str) -> dict:
    try:
        if field==None: 
            return dict_json[_key]  
        else:         
            additional_value = dict_json[_key]
            return additional_value[field]
    except Exception:
        print(f"Key '{field}' not found in the initial data.")
        return None

def get_eid(dict_json:dict)->str:
    eid_value = dict_json['eid']
    return eid_value

def include_additional_value(_key : str, field : str, initial_data:dict, value) -> dict:
    try:
        if field is None:
            field = _key
        if value is not None:    
            initial_data[field]=value
            return initial_data
        else: 
            initial_data[field]=None
            return initial_data
    except Exception:
        print(f"Key '{field}' not found in the initial data.")
        initial_data[field]=None
        return initial_data
path='C:\\Users\\bernh\\astro\\dags\\example.json'
key=None
_key='created_at'
field=None
    
# Instantiate the DAG
example_astronauts( path, _key, field)

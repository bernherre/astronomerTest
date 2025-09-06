from airflow.decorators import dag, task
from airflow.sdk.definitions.asset import Asset
from pendulum import datetime
import json
import os
import requests
import os 
from dotenv import load_dotenv
import logging

# Define the basic parameters of the DAG, like schedule and start_date
@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "Astro", "retries": 3},
    tags=["example"],
)
def example_json( path: str, _key: str = None, field: str = None,sdfield: str = None ):

    # Define tasks
    @task(
        # Define a dataset outlet for the task. This can be used to schedule downstream DAGs when this task has run.
        outlets=[Asset("current_astronauts")]
    )  # Define that this task updates the `current_astronauts` Dataset
    def add_json(path: str, _key: str = None, field: str = None, sdfield: str= None , **context ) -> dict:
        def load_json(path: str) -> dict:
            dict_json=json.loads(open(path, 'r').read())
            logging.info(dict_json.keys())
            return dict_json

        def initial_values( dict_json:dict, key : str)-> dict:
            if key == None :
                key = "event"        
            return dict_json[key]

            
        def get_additional_value(dict_json:dict, field: str, _key: str, sdfield: str) -> dict:
            try:
                if field==None: 
                    return dict_json.get(_key,None) 
                if sdfield==None:
                    additional_value = dict_json.get(_key,None)
                    return additional_value.get(field,None)
                else:         
                    additional_value = dict_json.get(_key,None)
                    additional_field=additional_value.get(field,None)
                    return additional_field.get(sdfield,None)
            except Exception:
                logging.info(f"Key '{field}' not found in the initial data.")
                return None

        def get_eid(dict_json:dict)->str:
            try:
                eid_value = json.loads(dict_json).get("eid","NOEID")
            except :
                eid_value="NOEID"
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
                logging.info(f"Key '{field}' not found in the initial data.")
                initial_data[field]=None
                return initial_data
        
        try:   
            file= load_json(path)
            event = initial_values( file, None).get("fields", {})
            value_to_add = get_additional_value( file, field , _key, sdfield)
            final_dict = include_additional_value(_key , field,  event, value_to_add) 
            yield final_dict
            logging.info("final result json: "+final_dict)
            with open('output.json', 'w') as f:
                json.dump(final_dict, f)
                f.close()
        except Exception:
                logging.info("Error on initial file")
        try:
            response=amplitude_load(final_dict)
            logging.info(response)
        except Exception as e:
            logging.info(f"Error sending data to Amplitude: {e}")

        if field is None:
                field = _key
        context["ti"].xcom_push(
                key="eid | added_field", value=str(get_eid(path))+"|"+field )
    @task
    def print_json(data: dict):
        logging.info("Final JSON:", data)   
    @task.bash()
    def amplitude_load(json_element: dict):
        load_dotenv()
        url = os.getenv("url")
        logging.info(url)
        api_key=os.getenv("api_key")
        object={"api_key": api_key, "events": [json_element], "option": []}
        logging.info(json_element)
        x=requests.post(url, json = object)
        logging.info(x.text)
        return x    

    this_resutl=add_json(path, _key, field)
    print_json(this_resutl)
    result= amplitude_load(this_resutl)
    
# Instantiate the DAG

path=os.path.join(os.path.dirname(__file__), "example.json")
key=None
_key='global'
field='fields'
sdfield='session_id'

example_json( path, _key, field,sdfield)
 # Call the tasks and pass the result

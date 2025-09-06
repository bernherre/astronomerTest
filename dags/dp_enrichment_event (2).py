from airflow.decorators import dag, task
from pendulum import datetime
import json
import os
from dotenv import load_dotenv
import requests 
from airflow.sdk.definitions.asset import Asset

args = {
#"path":os.path.join(os.path.abspath("."), "example.json"),
"key":None,
"_key":'global',
"field":"fields",
"sdfield":"session_id",
}
# Define the basic parameters of the DAG, like schedule and start_date
@dag(
    dag_id="dp_enrichment_json",
    default_args=args,
    catchup=False,
    # once a day is sufficient, scheduled 5 minutes after bi_google_main_etl
    start_date=datetime(2024, 1, 1),
    schedule= "@daily",
    max_active_runs=1,
    description="DAG that recives a json and takes event part plus another field in another part of file",
    tags=["amplitude", "json", "batch_big_picture"],
)
def json_enr( path: str, _key: str = None, field: str = None, sdfield: str= None ):

    @task
    def add_json(path: str  ) -> list:
        def load_json(path: str) -> list:
            with open(path,'r') as f:
                dict_list = [line.rstrip() for line in f]
            print(len(dict_list))
            return dict_list
     
        try:   
            file = load_json(path)            
        except Exception:
                print("Error on initial file")
        return file

    @task(
        # Define a dataset outlet for the task. This can be used to schedule downstream DAGs when this task has run.
        outlets=[Asset("current_astronauts")]
    )  # Define that this task updates the `current_astronauts` Dataset
    def amplitude_load(json_element, _key: str = None, field: str = None, sdfield: str= None,** context):
        
        def all_jsons( line: str) -> dict:
            l=json.loads(line)
            return l

        def initial_values( dict_json:dict, key : str)-> dict:
            if key == None :
                key = "event"        
            return dict_json[key]

            
        def get_additional_value(field: str, _key: str, sdfield: str, dict_json:dict) -> dict:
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
                print(f"Key '{field}' not found in the initial data.")
                return None

        def get_eid(dict_json:dict)->str:
            eid_value = dict_json.get("eid","NOEID")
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

        try:
            eid = get_eid(file)           
            context["ti"].xcom_push(
                key="eid | added_field", value=str(get_eid(path))+"|"+field )
        except Exception:
            print("Error on initial file")       
        
        file = all_jsons(json_element) 
        event = initial_values( file, None).get("fields",{})
        value_to_add = get_additional_value( file, field , _key,sdfield)
        final_dict = include_additional_value(_key , field,  event, value_to_add) 
        load_dotenv()
        url = os.getenv("url")
        print(url)
        api_key=os.getenv("api_key")
        object={"api_key": api_key, "events": [final_dict], "option": []}
        x=requests.post(url, json = object)
        print(x.text)
        return final_dict   

    @task
    def print_json(data: dict):
      print("Final JSON:", data) 

    final = amplitude_load.partial(_key= _key, field=field, sdfield=sdfield).expand(json_element=add_json(path))
    print(final)
    print_json(final)

    
# Instantiate the DAGq

path=os.path.join(os.path.abspath("."), "example.json")
key=None
_key='global'
field="fields"
sdfield="session_id" 


json_enr(path, _key, field, sdfield)



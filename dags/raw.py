import json
import os
import time
import requests
import os 
from dotenv import load_dotenv
import logging
def example_json( path: str, _key: str = None, field: str = None, sdfield: str= None ):

    def add_json(path: str, _key: str = None, field: str = None, sdfield: str= None  ) -> dict:
        def load_json(path: str) -> dict:
            dict_json=json.loads(open(path, 'r').read())
            print(dict_json.keys())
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
                print(f"Key '{field}' not found in the initial data.")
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
                print(f"Key '{field}' not found in the initial data.")
                initial_data[field]=None
                return initial_data
        
        try:   
            file= load_json(path)
            event = initial_values( file, None).get("fields", {})
            value_to_add = get_additional_value( file, field , _key, sdfield)
            final_dict = include_additional_value(_key , field,  event, value_to_add) 
            print("final result json: "+final_dict)
            with open('output.json', 'w') as f:
                json.dump(final_dict, f)
                f.close()
        except Exception:
                print("Error on initial file")
        try:
            response=amplitude_load(final_dict)
            print(response)
        except Exception as e: 
            print(f"Error sending data to Amplitude: {e}")
            
        if field is None:
                field = _key
        eid = get_eid(file)       
        print(f"eid | added_field: {eid}|{field}")
        return final_dict

    def print_json(data: dict):
        print("Final JSON:", data)       

    def amplitude_load(json_element: dict):
        load_dotenv()
        url = os.getenv("url")
        api_key=os.getenv("api_key")
        object={"api_key": api_key, "events": [json_element], "option": []}
        x=requests.post(url, json = object)
        return x

    this_resutl=add_json(path, _key, field)
    print_json(this_resutl)
    result= amplitude_load(this_resutl)
    print(result.text)

    
# Instantiate the DAG

path=os.path.join(os.path.dirname(__file__), "example.json")
key=None
_key='global'
field="fields"
sdfield="session_id"

time1=time.time()
example_json( path, _key, field, sdfield)
time2=time.time()
print(time2-time1)


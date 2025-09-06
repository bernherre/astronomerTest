import json
import os
import time
from multiprocessing.pool import ThreadPool as Pool
from dotenv import load_dotenv
import requests

def example_json( path: str, _key: str = None, field: str = None, sdfield: str= None ):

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


    def amplitude_load(json_element , _key: str = None, field: str = None, sdfield: str= None):
        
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
            print(f"eid | added_field: {eid}|{field}")   
        except Exception:
            print("Error on initial file")       
        
        file = all_jsons(json_element) 
        event = initial_values( file, None).get("fields", {})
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

    def print_json(data: dict):
      print("Final JSON:", data) 
   
    jsons = add_json(path)
    final = amplitude_load(jsons[1], _key, field, sdfield)
    print(final)
    

    
# Instantiate the DAGq
path=os.path.join(os.path.abspath("."), "example.json")
print(path)
key=None
_key='global'
field="fields"
sdfield="session_id"

time1=time.time()
example_json( path, _key, field, sdfield)
time2=time.time()
print(time2-time1)

import pdb; pdb.set_trace()
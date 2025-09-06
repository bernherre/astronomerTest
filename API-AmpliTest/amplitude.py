import requests
import json
import os 
from dotenv import load_dotenv

load_dotenv()

url = os.getenv("url")
api_key=os.getenv("api_key")

dict_json=json.loads(open("output.json", 'r').read())
object={"api_key": api_key, "events": [dict_json], "option": []}

x=requests.post(url, json = object)
print(x)
import pdb; pdb.set_trace()
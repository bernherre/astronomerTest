from typing import Union

from fastapi import FastAPI
from pydantic import BaseModel
from dataclasses import dataclass

app = FastAPI()

@dataclass
class Item(BaseModel):
    api_key: str
    events: list[dict]
    option: list[dict] 

@app.post("/process_json/")
async def process_json(data: Union[dict, str]) -> dict:
    """
    Process a JSON object or string, adding a field if necessary.
    
    Args:
        data (Union[dict, str]): The JSON data to process.
        
    Returns:
        dict: The processed JSON data with the added field.
    """
    if isinstance(data, str):
        import json
        data = json.loads(data)
    
    # Example processing: add a field 'processed' with value True
    data['processed'] = True
    
    return data
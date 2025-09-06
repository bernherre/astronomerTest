import json

def print_json(): 
        full_element={       
        "id": "7EB088AE-613D-4B3E-A8DB-206B2AC3DC4F",
        "version": 3,
        "ts_ms": 1749459360158
        }
        

        with open('example.json', 'a') as f:
            f.write('\n')
            json.dump(full_element, f)
            f.close()
for i in range(1000):            
    print_json()

import pdb; pdb.set_trace()
"""Show every version of one record the API ever returned:  python trace.py appointments A000123"""
import json
import sys
from pathlib import Path

endpoint, key = sys.argv[1:3]
data = Path(sys.argv[3] if len(sys.argv) > 3 else "data")
last = None
for file in sorted((data / "raw" / endpoint).glob("*/*_200.json")):
    for rec in json.loads(file.read_bytes())["data"]:
        if rec.get("id") == key and rec != last:
            print(f"{file.relative_to(data)}\n  {json.dumps(rec)}")
            last = rec

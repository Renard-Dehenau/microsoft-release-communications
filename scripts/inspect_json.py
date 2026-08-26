import json
from pprint import pprint

for file_name in [
    "m365-response.json",
    "azure-response.json",
]:
    with open(file_name, encoding="utf-8") as f:
        payload = json.load(f)

    record = payload["value"][0]

    print("\n" + "=" * 80)
    print(file_name)
    pprint(record)
import json
import csv
from datetime import datetime

csv_file_path = "data/incoming/sample_data_sensor.csv"
json_file_path = "data/incoming/sensor_data.jsonl"

print("conversion von csv to json...")
current_time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

with open(csv_file_path, mode='r', encoding='utf-8') as f_in, \
     open(json_file_path, mode='w', encoding='utf-8') as f_out:
    
    reader = csv.DictReader(f_in)
    for row in reader:
        payload = {
            "sensor_id": row["sensor_id"],
            "location": row["location"],
            "temperature": float(row["temperature"]),
            "humidity": float(row["humidity"]),
            "air_quality": int(row["air_quality"]),
            "timestamp": current_time_str
        }
        f_out.write(json.dumps(payload) + "\n")

print(f"The File is ready: {json_file_path}")
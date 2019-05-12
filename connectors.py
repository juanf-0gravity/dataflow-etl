# Starting to think about this more systematically
# Maybe I need proper connector classes instead of hardcoding everything

class PostgresConnector:
    def __init__(self, connection_string):
        self.connection_string = connection_string
        
    def execute_query(self, query):
        import psycopg2
        try:
            conn = psycopg2.connect(self.connection_string)
            cursor = conn.cursor()
            cursor.execute(query)
            
            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()
            
            result = []
            for row in rows:
                result.append(dict(zip(columns, row)))
            
            conn.close()
            return result
        except Exception as e:
            print(f"Database error: {e}")
            return []

class JSONWriter:
    def __init__(self, filename):
        self.filename = filename
        
    def write(self, data):
        import json
        with open(self.filename, 'w') as f:
            json.dump(data, f, indent=2, default=str)
        print(f"Wrote {len(data)} records to {self.filename}")

# This is better but still not great
# Need to think about a proper plugin architecture

class CSVWriter:
    """Added CSV support - someone asked for it"""
    def __init__(self, filename):
        self.filename = filename
        
    def write(self, data):
        import csv
        if not data:
            return
            
        with open(self.filename, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
        print(f"Wrote {len(data)} records to {self.filename}")
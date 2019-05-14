#!/usr/bin/env python3
# Quick and dirty MySQL connector
# Boss wants to migrate some MySQL data too

import pymysql

class MySQLConnector:
    def __init__(self, host, user, password, database, port=3306):
        self.host = host
        self.user = user  
        self.password = password
        self.database = database
        self.port = port
        
    def execute_query(self, query):
        try:
            conn = pymysql.connect(
                host=self.host,
                user=self.user,
                password=self.password,
                database=self.database,
                port=self.port
            )
            
            cursor = conn.cursor(pymysql.cursors.DictCursor)
            cursor.execute(query)
            result = cursor.fetchall()
            
            conn.close()
            return list(result)  # Convert tuple to list
            
        except Exception as e:
            print(f"MySQL error: {e}")
            return []

# Quick test
if __name__ == "__main__":
    # Test connection
    mysql = MySQLConnector('localhost', 'root', 'password', 'test')
    result = mysql.execute_query("SHOW TABLES")
    print(f"Found {len(result)} tables")
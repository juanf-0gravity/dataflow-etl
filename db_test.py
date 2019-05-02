import psycopg2

# quick test to see if I can connect to postgres

try:
    conn = psycopg2.connect(
        host="localhost",
        database="test_db", 
        user="postgres",
        password="password"
    )
    print("Connected!")
    cursor = conn.cursor()
    cursor.execute("SELECT version();")
    record = cursor.fetchone()
    print("PostgreSQL version:", record)
    conn.close()
except Exception as e:
    print("Error:", e)
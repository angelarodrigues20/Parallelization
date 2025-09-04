import sqlite3

def setup_database():
    conn = sqlite3.connect('sales_results.db')
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS results (
            worker_id TEXT,
            rows_processed INTEGER,
            total_sales REAL,
            min_price REAL,
            max_price REAL,
            avg_price REAL,
            timestamp TEXT
        )
    ''')
    conn.commit()
    conn.close()

if __name__ == '__main__':
    setup_database()
    print("Database and table 'results' created successfully.")

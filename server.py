import socket
import threading
import pandas as pd
import pickle
import sqlite3
from datetime import datetime

HOST = '127.0.0.1'
PORT = 65432
DATABASE = 'sales_results.db'

db_lock = threading.Lock()

def handle_worker(conn, worker_id, chunk):
    """Handles communication with a single worker node."""
    try:
        
        data_to_send = pickle.dumps(chunk)
        data_size = len(data_to_send)
        conn.sendall(data_size.to_bytes(8, 'big'))

        conn.sendall(data_to_send)

        result_data = b''
        while True:
            packet = conn.recv(4096)
            if not packet:
                break
            result_data += packet
        
        if result_data:
            partial_results = pickle.loads(result_data)
            if partial_results:
                partial_results['timestamp'] = datetime.now().isoformat()
                
                with db_lock:
                    conn_db = sqlite3.connect(DATABASE)
                    c = conn_db.cursor()
                    c.execute("""
                        INSERT INTO results VALUES (?, ?, ?, ?, ?, ?, ?)
                    """, (
                        partial_results['worker_id'],
                        partial_results['rows_processed'],
                        partial_results['total_sales'],
                        partial_results['min_price'],
                        partial_results['max_price'],
                        partial_results['avg_price'],
                        partial_results['timestamp']
                    ))
                    conn_db.commit()
                    conn_db.close()
                print(f"Server: Received and stored results from Worker {partial_results['worker_id']}.")
        
    except Exception as e:
        print(f"Error handling worker {worker_id}: {e}")
    finally:
        conn.close()

def final_aggregation():
    """Queries the database to get final aggregated results."""
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute("""
        SELECT
            SUM(rows_processed) AS total_rows,
            SUM(total_sales) AS total_sales,
            MIN(min_price) AS min_price,
            MAX(max_price) AS max_price,
            AVG(avg_price) AS avg_price
        FROM results
    """)
    final_results = c.fetchone()
    conn.close()
    return final_results

def run_server():
    """Main server logic."""
    print("Loading dataset...")
    
    try:
        df = pd.read_csv('sales_5000000.csv')
    except FileNotFoundError:
        print("Error: 'SampleSalesData.csv' not found. Please download the dataset and place it in the same directory.")
        return
        
    
    df = df.rename(columns={'Total Revenue': 'Total Revenue', 'Unit Price': 'Unit Price'})
    
    num_workers = 2 
    chunk_size = len(df) // num_workers
    chunks = [df[i:i + chunk_size] for i in range(0, len(df), chunk_size)]
    
    
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute("DELETE FROM results")
    conn.commit()
    conn.close()

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.bind((HOST, PORT))
    server_socket.listen(num_workers)
    print(f"Server listening on {HOST}:{PORT}")

    threads = []
    for i in range(num_workers):
        print(f"Waiting for worker {i+1}...")
        conn, addr = server_socket.accept()
        print(f"Connected by {addr} (Worker {i+1})")
        
        worker_id = f"worker-{i+1}"
        chunk = chunks[i]
        
        thread = threading.Thread(target=handle_worker, args=(conn, worker_id, chunk))
        threads.append(thread)
        thread.start()

    
    for thread in threads:
        thread.join()

    print("\nAll workers have finished. Aggregating final results...")
    
    
    final_results = final_aggregation()
    if final_results:
        total_rows, total_sales, min_price, max_price, avg_price = final_results
        print("\n--- Final Aggregated Statistics ---")
        print(f"Total Rows Processed: {int(total_rows)}")
        print(f"Total Sales Amount (Total Revenue): ${total_sales:,.2f}")
        print(f"Overall Minimum Unit Price: ${min_price:.2f}")
        print(f"Overall Maximum Unit Price: ${max_price:.2f}")
        print(f"Overall Average Unit Price: ${avg_price:.2f}")
    else:
        print("No results found in the database for aggregation.")
    
    server_socket.close()

if __name__ == '__main__':
    run_server()

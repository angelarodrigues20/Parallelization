import socket
import pandas as pd
import pickle

HOST = '127.0.0.1'
PORT = 65432

def worker_node(worker_id):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.connect((HOST, PORT))
        print(f"Worker {worker_id} connected to server.")

        data_size_bytes = s.recv(8)
        data_size = int.from_bytes(data_size_bytes, 'big')

        data = b''
        while len(data) < data_size:
            packet = s.recv(4096)
            if not packet:
                break
            data += packet

        if not data:
            print(f"Worker {worker_id}: No data received.")
            return

        df_chunk = pickle.loads(data)

        if not df_chunk.empty:
            partial_results = {
                'worker_id': worker_id,
                'rows_processed': len(df_chunk),
                'total_sales': df_chunk['Total Revenue'].sum(),
                'min_price': df_chunk['Unit Price'].min(),
                'max_price': df_chunk['Unit Price'].max(),
                'avg_price': df_chunk['Unit Price'].mean()
            }
            print(f"Worker {worker_id}: Processed {partial_results['rows_processed']} rows.")
            
            s.sendall(pickle.dumps(partial_results))
        else:
            print(f"Worker {worker_id}: Received empty data chunk.")
            s.sendall(pickle.dumps(None))

if __name__ == '__main__':
    import sys
    worker_id = sys.argv[1] if len(sys.argv) > 1 else 'worker-1'
    worker_node(worker_id)

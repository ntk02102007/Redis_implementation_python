import socket
import threading


def handle_client(connection, address):
    print(f"Connected to {address}")
    user_data = dict()
    try:
        while True:
            data = connection.recv(1024).decode()
            if not data:
                break
            parts = data.split('\r\n')
            command = parts[2].upper()
            if command == 'PING':
                connection.sendall(b"+PONG\r\n")
            elif command == 'ECHO':
                message = parts[4]
                connection.sendall(f"${len(message)}\r\n{message}\r\n".encode())
            elif command == 'SET':
                key = parts[4]
                value = parts[6]
                user_data[key] = value
                connection.sendall(b'+OK\r\n')
            elif command == 'GET':
                key = parts[4]
                value = user_data[key]
                if value:
                    connection.sendall(f"${len(value)}\r\n{value}\r\n".encode())
                else:
                    connection.sendall(f"$-1\r\n".encode())
    finally:
        connection.close()
        print(f"Disconnected from {address}")


def main():
    print("Server starting...")

    server_socket = socket.create_server(("localhost", 6379))

    while True:
        connection, address = server_socket.accept()  # accept MANY clients
        thread = threading.Thread(
            target=handle_client,
            args=(connection, address),
            daemon=True
        )
        thread.start()


if __name__ == "__main__":
    main()
import socket
import threading
import time


class Stream:
    def __init__(self):
        self.entries = []  # list of (id, [(field, value), ...])


def get_value_type(value):
    if isinstance(value, Stream):
        return 'stream'
    elif isinstance(value, str):
        return 'string'
    elif isinstance(value, list):
        return 'list'
    elif isinstance(value, set):
        return 'set'
    elif isinstance(value, dict):
        return 'hash'
    elif isinstance(value, tuple):
        return 'zset'
    else:
        return 'string'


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
                expiry = None
                if len(parts) > 8:
                    option = parts[8].upper()
                    if option == 'EX':
                        expiry = time.time() + int(parts[10])
                    elif option == 'PX':
                        expiry = time.time() + int(parts[10]) / 1000
                user_data[key] = (value, expiry)
                connection.sendall(b'+OK\r\n')
            elif command == 'GET':
                key = parts[4]
                if key not in user_data:
                    connection.sendall(b"$-1\r\n")
                else:
                    value, expiry = user_data[key]
                    if expiry is not None and time.time() > expiry:
                        del user_data[key]
                        connection.sendall(b"$-1\r\n")
                    else:
                        connection.sendall(f"${len(value)}\r\n{value}\r\n".encode())
            elif command == 'TYPE':
                key = parts[4]
                if key not in user_data:
                    connection.sendall(b"+none\r\n")
                else:
                    value, expiry = user_data[key]
                    if expiry is not None and time.time() > expiry:
                        del user_data[key]
                        connection.sendall(b"+none\r\n")
                    else:
                        value_type = get_value_type(value)
                        connection.sendall(f"+{value_type}\r\n".encode())
            elif command == 'XADD':
                key = parts[4]
                entry_id = parts[6]
                field_values = []
                i = 8
                while i < len(parts) and parts[i]:
                    if i + 2 < len(parts):
                        field_values.append((parts[i], parts[i + 2]))
                    i += 4
                if key not in user_data or not isinstance(user_data[key][0], Stream):
                    stream = Stream()
                    user_data[key] = (stream, None)
                else:
                    stream = user_data[key][0]
                stream.entries.append((entry_id, field_values))
                connection.sendall(f"${len(entry_id)}\r\n{entry_id}\r\n".encode())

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
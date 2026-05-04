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


def handle_ping(connection, parts, user_data):
    connection.sendall(b"+PONG\r\n")


def handle_echo(connection, parts, user_data):
    message = parts[4]
    connection.sendall(f"${len(message)}\r\n{message}\r\n".encode())


def handle_set(connection, parts, user_data):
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


def handle_get(connection, parts, user_data):
    key = parts[4]
    if key not in user_data:
        connection.sendall(b"$-1\r\n")
        return
    value, expiry = user_data[key]
    if not isinstance(value, str):
        connection.sendall(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
        return
    if expiry is not None and time.time() > expiry:
        del user_data[key]
        connection.sendall(b"$-1\r\n")
    else:
        connection.sendall(f"${len(value)}\r\n{value}\r\n".encode())


def handle_type(connection, parts, user_data):
    key = parts[4]
    if key not in user_data:
        connection.sendall(b"+none\r\n")
        return
    value, expiry = user_data[key]
    if expiry is not None and time.time() > expiry:
        del user_data[key]
        connection.sendall(b"+none\r\n")
    else:
        connection.sendall(f"+{get_value_type(value)}\r\n".encode())


def handle_xadd(connection, parts, user_data):
    key = parts[4]
    entry_id = parts[6]

    if key in user_data and not isinstance(user_data[key][0], Stream):
        return

    field_values = []
    i = 8
    while i < len(parts) and parts[i]:
        if i + 2 < len(parts):
            field_values.append((parts[i], parts[i + 2]))
        i += 4

    ms_str, seq_str = entry_id.split('-')

    if key in user_data and user_data[key][0].entries:
        last_id = user_data[key][0].entries[-1][0]
        last_ms, last_seq = int(last_id.split('-')[0]), int(last_id.split('-')[1])
    else:
        last_ms, last_seq = 0, 0
    timestamp = time.time()

    if ms_str == '*':
        if timestamp < last_ms:
            connection.sendall(b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n")
            return
        elif timestamp == last_ms:
            seq = last_seq + 1
        else:
            seq = 0
        entry_id = f"{timestamp}-{seq}"
    elif seq_str == '*':
        ms = int(ms_str)
        if ms < last_ms:
            connection.sendall(b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n")
            return
        elif ms == last_ms:
            seq = last_seq + 1
        else:
            seq = 1 if ms == 0 else 0
        entry_id = f"{ms}-{seq}"
    else:
        seq = int(seq_str)
        if ms < last_ms or (ms == last_ms and seq <= last_seq):
            if ms == 0 and seq == 0:
                connection.sendall(b"-ERR The ID specified in XADD must be greater than 0-0\r\n")
            else:
                connection.sendall(b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n")
            return

    if key not in user_data:
        user_data[key] = (Stream(), None)

    user_data[key][0].entries.append((entry_id, field_values))
    connection.sendall(f"${len(entry_id)}\r\n{entry_id}\r\n".encode())


COMMAND_HANDLERS = {
    'PING': handle_ping,
    'ECHO': handle_echo,
    'SET': handle_set,
    'GET': handle_get,
    'TYPE': handle_type,
    'XADD': handle_xadd,
}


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
            handler = COMMAND_HANDLERS.get(command)
            if handler:
                handler(connection, parts, user_data)
    finally:
        connection.close()
        print(f"Disconnected from {address}")


def main():
    print("Server starting...")
    server_socket = socket.create_server(("localhost", 6379))
    while True:
        connection, address = server_socket.accept()
        thread = threading.Thread(
            target=handle_client,
            args=(connection, address),
            daemon=True
        )
        thread.start()


if __name__ == "__main__":
    main()

import socket
import threading
import time
import sys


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


def handle_ping(connection, parts, db, server):
    connection.sendall(b"+PONG\r\n")


def handle_echo(connection, parts, db, server):
    message = parts[4]
    connection.sendall(f"${len(message)}\r\n{message}\r\n".encode())


def handle_set(connection, parts, db, server):
    key = parts[4]
    value = parts[6]
    expiry = None
    if len(parts) > 8:
        option = parts[8].upper()
        if option == 'EX':
            expiry = time.time() + int(parts[10])
        elif option == 'PX':
            expiry = time.time() + int(parts[10]) / 1000
    db[key] = (value, expiry)
    connection.sendall(b'+OK\r\n')


def handle_get(connection, parts, db, server):
    key = parts[4]
    if key not in db:
        connection.sendall(b"$-1\r\n")
        return
    value, expiry = db[key]
    if not isinstance(value, str):
        connection.sendall(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
        return
    if expiry is not None and time.time() > expiry:
        del db[key]
        connection.sendall(b"$-1\r\n")
    else:
        connection.sendall(f"${len(value)}\r\n{value}\r\n".encode())


def handle_type(connection, parts, db, server):
    key = parts[4]
    if key not in db:
        connection.sendall(b"+none\r\n")
        return
    value, expiry = db[key]
    if expiry is not None and time.time() > expiry:
        del db[key]
        connection.sendall(b"+none\r\n")
    else:
        connection.sendall(f"+{get_value_type(value)}\r\n".encode())


def handle_xadd(connection, parts, db, server):
    key = parts[4]
    entry_id = parts[6]

    if key in db and not isinstance(db[key][0], Stream):
        connection.sendall(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
        return

    field_values = []
    i = 8
    while i < len(parts) and parts[i]:
        if i + 2 < len(parts):
            field_values.append((parts[i], parts[i + 2]))
        i += 4

    if key in db and db[key][0].entries:
        last_id = db[key][0].entries[-1][0]
        last_ms, last_seq = int(last_id.split('-')[0]), int(last_id.split('-')[1])
    else:
        last_ms, last_seq = 0, 0

    if entry_id == '*':
        ms_str, seq_str = '*', '*'
    else:
        ms_str, seq_str = entry_id.split('-')

    if ms_str == '*':
        ms = int(time.time() * 1000)
        seq = last_seq + 1 if ms == last_ms else 0
        entry_id = f"{ms}-{seq}"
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
        ms = int(ms_str)
        seq = int(seq_str)
        if ms < last_ms or (ms == last_ms and seq <= last_seq):
            if ms == 0 and seq == 0:
                connection.sendall(b"-ERR The ID specified in XADD must be greater than 0-0\r\n")
            else:
                connection.sendall(b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n")
            return

    if key not in db:
        db[key] = (Stream(), None)

    db[key][0].entries.append((entry_id, field_values))
    connection.sendall(f"${len(entry_id)}\r\n{entry_id}\r\n".encode())


def parse_stream_id(id_str, is_end=False):
    if id_str == '-':
        return (0, 0)
    if id_str == '+':
        return (float('inf'), float('inf'))
    if '-' in id_str:
        ms, seq = id_str.split('-')
        return (int(ms), int(seq))
    return (int(id_str), float('inf') if is_end else 0)


def handle_xrange(connection, parts, db, server):
    key = parts[4]
    start = parts[6]
    end = parts[8]

    if key not in db:
        connection.sendall(b"*0\r\n")
        return

    stream = db[key][0]
    start_tuple = parse_stream_id(start)
    end_tuple = parse_stream_id(end, is_end=True)

    matching = [
        (eid, fv) for eid, fv in stream.entries
        if start_tuple <= (int(eid.split('-')[0]), int(eid.split('-')[1])) <= end_tuple
    ]

    response = f"*{len(matching)}\r\n"
    for entry_id, field_values in matching:
        response += f"*2\r\n${len(entry_id)}\r\n{entry_id}\r\n"
        response += f"*{len(field_values) * 2}\r\n"
        for field, value in field_values:
            response += f"${len(field)}\r\n{field}\r\n${len(value)}\r\n{value}\r\n"

    connection.sendall(response.encode())


def handle_xread_streams(connection, parts, db, server):
    num_args = int(parts[0][1:])
    num_streams = (num_args - 2) // 2

    keys = [parts[6 + i * 2] for i in range(num_streams)]
    start_ids = [parts[6 + num_streams * 2 + i * 2] for i in range(num_streams)]

    results = []
    for key, start_id in zip(keys, start_ids):
        if key not in db:
            continue
        stream = db[key][0]
        start_tuple = parse_stream_id(start_id)
        matching = [
            (eid, fv) for eid, fv in stream.entries
            if (int(eid.split('-')[0]), int(eid.split('-')[1])) > start_tuple
        ]
        if matching:
            results.append((key, matching))

    if not results:
        connection.sendall(b"*-1\r\n")
        return

    response = f"*{len(results)}\r\n"
    for key, matching in results:
        response += f"*2\r\n${len(key)}\r\n{key}\r\n"
        response += f"*{len(matching)}\r\n"
        for entry_id, field_values in matching:
            response += f"*2\r\n${len(entry_id)}\r\n{entry_id}\r\n"
            response += f"*{len(field_values) * 2}\r\n"
            for field, value in field_values:
                response += f"${len(field)}\r\n{field}\r\n${len(value)}\r\n{value}\r\n"

    connection.sendall(response.encode())


def handle_xread_block(connection, parts, db, server):
    timeout_ms = int(parts[6])
    num_args = int(parts[0][1:])
    num_streams = (num_args - 4) // 2

    keys = [parts[10 + i * 2] for i in range(num_streams)]
    start_ids = [parts[10 + num_streams * 2 + i * 2] for i in range(num_streams)]

    deadline = time.time() + timeout_ms / 1000 if timeout_ms > 0 else None

    resolved_start_ids = []
    for key, start_id in zip(keys, start_ids):
        if start_id == '$':
            if key in db and db[key][0].entries:
                resolved_start_ids.append(db[key][0].entries[-1][0])
            else:
                resolved_start_ids.append('0-0')
        else:
            resolved_start_ids.append(start_id)
    start_ids = resolved_start_ids

    while True:
        results = []
        for key, start_id in zip(keys, start_ids):
            if key not in db:
                continue
            stream = db[key][0]
            start_tuple = parse_stream_id(start_id)
            matching = [
                (eid, fv) for eid, fv in stream.entries
                if (int(eid.split('-')[0]), int(eid.split('-')[1])) > start_tuple
            ]
            if matching:
                results.append((key, matching))

        if results:
            response = f"*{len(results)}\r\n"
            for key, matching in results:
                response += f"*2\r\n${len(key)}\r\n{key}\r\n"
                response += f"*{len(matching)}\r\n"
                for entry_id, field_values in matching:
                    response += f"*2\r\n${len(entry_id)}\r\n{entry_id}\r\n"
                    response += f"*{len(field_values) * 2}\r\n"
                    for field, value in field_values:
                        response += f"${len(field)}\r\n{field}\r\n${len(value)}\r\n{value}\r\n"
            connection.sendall(response.encode())
            return

        if deadline is not None and time.time() >= deadline:
            connection.sendall(b"*-1\r\n")
            return

        time.sleep(0.05)


def handle_xread(connection, parts, db, server):
    operation = parts[4].upper()
    if operation == 'STREAMS':
        handle_xread_streams(connection, parts, db, server)
    elif operation == 'BLOCK':
        handle_xread_block(connection, parts, db, server)


def handle_incr(connection, parts, db, server):
    key = parts[4]
    if key not in db:
        db[key] = ('1', None)
        connection.sendall(b':1\r\n')
        return
    value, expiry = db[key]
    if expiry is not None and time.time() > expiry:
        del db[key]
        db[key] = ('1', None)
        connection.sendall(b':1\r\n')
        return
    try:
        new_value = int(value) + 1
    except ValueError:
        connection.sendall(b"-ERR value is not an integer or out of range\r\n")
        return
    db[key] = (str(new_value), expiry)
    connection.sendall(f':{new_value}\r\n'.encode())


def handle_info(connection, parts, db, server):
    info = server['info']
    body = (
        f"role:{info['role']}\r\n"
        f"master_replid:{info['master_replid']}\r\n"
        f"master_repl_offset:{info['master_repl_offset']}\r\n"
    )
    connection.sendall(f"${len(body)}\r\n{body}\r\n".encode())


def handle_replconf(connection, parts, db, server):
    connection.sendall(b'+OK\r\n')


EMPTY_RDB = bytes.fromhex(
    '524544495330303131fa0972656469732d76657205372e322e30'
    'fa0a72656469732d62697473c040fa056374696d65c26d08bc65'
    'fa08757365642d6d656dc2b0c41000fa08616f662d62617365c0'
    '00fff06e3bfec0ff5aa2'
)


def handle_psync(connection, parts, db, server):
    replid = server['info']['master_replid']
    connection.sendall(f"+FULLRESYNC {replid} 0\r\n".encode())
    connection.sendall(f"${len(EMPTY_RDB)}\r\n".encode() + EMPTY_RDB)
    server['replicas'].append(connection)


COMMAND_HANDLERS = {
    'PING': handle_ping,
    'ECHO': handle_echo,
    'SET': handle_set,
    'GET': handle_get,
    'TYPE': handle_type,
    'XADD': handle_xadd,
    'XRANGE': handle_xrange,
    'XREAD': handle_xread,
    'INCR': handle_incr,
    'INFO': handle_info,
    'REPLCONF': handle_replconf,
    'PSYNC': handle_psync,
}


WRITE_COMMANDS = {'SET', 'INCR', 'XADD'}


def notify_watchers(key, server):
    for state in server['watchers'].get(key, []):
        state['dirty'] = True


def clear_watches(conn_state, server):
    for key in conn_state['watched_keys']:
        watchers = server['watchers'].get(key, [])
        if conn_state in watchers:
            watchers.remove(conn_state)
    conn_state['watched_keys'] = set()
    conn_state['dirty'] = False


def on_multi(connection, conn_state):
    if conn_state['in_transaction']:
        connection.sendall(b"-ERR MULTI calls can not be nested\r\n")
    else:
        conn_state['in_transaction'] = True
        connection.sendall(b'+OK\r\n')


def on_unwatch(connection, conn_state, server):
    clear_watches(conn_state, server)
    connection.sendall(b'+OK\r\n')


def on_watch(connection, parts, conn_state, server):
    if conn_state['in_transaction']:
        connection.sendall(b"-ERR WATCH inside MULTI is not allowed\r\n")
    else:
        num_keys = int(parts[0][1:]) - 1
        keys = [parts[4 + i * 2] for i in range(num_keys)]
        for key in keys:
            conn_state['watched_keys'].add(key)
            server['watchers'].setdefault(key, []).append(conn_state)
        connection.sendall(b'+OK\r\n')


def on_exec(connection, conn_state, db, server):
    if not conn_state['in_transaction']:
        connection.sendall(b"-ERR EXEC without MULTI\r\n")
        return
    if conn_state['dirty']:
        connection.sendall(b"*-1\r\n")
    else:
        connection.sendall(f'*{len(conn_state["queue"])}\r\n'.encode())
        for q_parts in conn_state['queue']:
            q_command = q_parts[2].upper()
            q_handler = COMMAND_HANDLERS.get(q_command)
            if q_handler:
                q_handler(connection, q_parts, db, server)
            if q_command in WRITE_COMMANDS:
                notify_watchers(q_parts[4], server)
    conn_state['in_transaction'] = False
    conn_state['queue'] = []
    clear_watches(conn_state, server)


def on_discard(connection, conn_state, server):
    if not conn_state['in_transaction']:
        connection.sendall(b"-ERR DISCARD without MULTI\r\n")
    else:
        conn_state['in_transaction'] = False
        conn_state['queue'] = []
        connection.sendall(b'+OK\r\n')
        clear_watches(conn_state, server)


def handle_client(connection, address, db, server):
    print(f"Connected to {address}")
    conn_state = {'in_transaction': False, 'queue': [], 'watched_keys': set(), 'dirty': False}
    try:
        while True:
            raw_data = connection.recv(1024)
            data = raw_data.decode()
            if not data:
                break
            parts = data.split('\r\n')
            command = parts[2].upper()

            if command == 'MULTI':
                on_multi(connection, conn_state)
            elif command == 'UNWATCH':
                on_unwatch(connection, conn_state, server)
            elif command == 'WATCH':
                on_watch(connection, parts, conn_state, server)
            elif command == 'EXEC':
                on_exec(connection, conn_state, db, server)
            elif command == 'DISCARD':
                on_discard(connection, conn_state, server)
            elif conn_state['in_transaction']:
                conn_state['queue'].append(parts)
                connection.sendall(b'+QUEUED\r\n')
            else:
                handler = COMMAND_HANDLERS.get(command)
                if handler:
                    handler(connection, parts, db, server)
                if command in WRITE_COMMANDS:
                    for replica in server['replicas']:
                        try:
                            replica.sendall(raw_data)
                        except:
                            server['replicas'].remove(replica)
                    notify_watchers(parts[4], server)
    finally:
        connection.close()
        print(f"Disconnected from {address}")


def main():
    port = 6379
    args = sys.argv[1:]
    role = "master"
    leader_host = None
    leader_port = -1
    master_replid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
    master_repl_offset = 0
    if '--port' in args:
        port = int(args[args.index('--port') + 1])
    if '--replicaof' in args:
        idx = args.index('--replicaof')
        role = "slave"
        replicaof_parts = args[idx + 1].split(' ')
        leader_host = replicaof_parts[0]
        leader_port = int(replicaof_parts[1])
    print("Server starting...")
    server_socket = socket.create_server(("localhost", port))
    db = {}
    server = {
        'watchers': {},
        'replicas': [],
        'info': {
            'role': role,
            'leader_host': leader_host,
            'leader_port': leader_port,
            'master_replid': master_replid,
            'master_repl_offset': master_repl_offset,
        },
    }
    if leader_port != -1:
        replica_socket = socket.create_connection((leader_host, leader_port))
        replica_socket.sendall(b"*1\r\n$4\r\nPING\r\n")
        replica_socket.recv(1024)
        port_str = str(port)
        replica_socket.sendall(f"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${len(port_str)}\r\n{port_str}\r\n".encode())
        replica_socket.recv(1024)
        replica_socket.sendall(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n")
        replica_socket.recv(1024)
        replica_socket.sendall(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
        replica_socket.recv(1024)
        server['info']['replica_socket'] = replica_socket
    while True:
        connection, address = server_socket.accept()
        thread = threading.Thread(
            target=handle_client,
            args=(connection, address, db, server),
            daemon=True
        )
        thread.start()


if __name__ == "__main__":
    main()

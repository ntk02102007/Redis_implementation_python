import socket
import threading


def handle_client(connection):
    try:
        while True:
            data = connection.recv(1024)
            if not data:
                break
            connection.sendall(b"+PONG\r\n")
    finally:
        connection.close()


def main():
    print("Server starting...")

    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)

    while True:
        connection, address = server_socket.accept()  # accept MANY clients
        thread = threading.Thread(
            target=handle_client,
            args=(connection),
            daemon=True
        )
        thread.start()


if __name__ == "__main__":
    main()
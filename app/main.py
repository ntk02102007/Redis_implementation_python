import socket
import threading


def handle_client(connection, address):
    print(f"Connected to {address}")
    try:
        while True:
            data = connection.recv(1024)
            if not data:
                break
            connection.sendall(b"+PONG\r\n")
    finally:
        connection.close()
        print(f"Disconnected from {address}")


def main():
    print("Server starting...")

    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)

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

import socket
import subprocess
import sys

# Create a local socket server.
server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.bind(("127.0.0.1", 0))
server.listen(1)

host, port = server.getsockname()

# Launch a separate Python process that connects to the socket.
worker_code = """
import socket
import sys

client = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
client.sendall(b"DataPulse worker connected!")
client.close()
"""

try:
    process = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # Receive the message from the child process.
    connection, address = server.accept()

    with connection:
        message = connection.recv(1024)

    stdout, stderr = process.communicate(timeout=10)

    print("Worker return code:", process.returncode)
    print("Socket message:", message.decode())
    print("Worker stdout:", stdout)
    print("Worker stderr:", stderr)

finally:
    # Close the socket server.
    server.close()

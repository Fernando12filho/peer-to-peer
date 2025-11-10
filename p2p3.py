import socket
import threading
import os, sys, time


class Node:
    def __init__(self, host, port, shared_dir):
        self.host = host
        self.port = port  # used as node_id
        self.server_socket = None
        self.shared_dir = shared_dir

        # The access to these shared data structures must be protected with a lock in multithreading
        # self.peers = []  # List of connected peers (peer_id=node_id)
        # the keys of self.request_sockets are the list of connected peers
        self.response_sockets = {} # {peer_id: response_socket}
        self.request_sockets = {}  # {peer_id: request_socket}

        self.evExit = threading.Event()
        self.lock = threading.Lock()

    # Function to start the server to listen for incoming connections
    def start_server(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, True)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(5)
        print(f"Node listening on {self.host}:{self.port}")

        while not self.evExit.is_set():
            try:
                response_socket, addr = self.server_socket.accept()
                with self.lock:
                  self.response_sockets[addr[1]] = response_socket
                print(f"Connection established with peer {addr[1]}")
                response_handler = threading.Thread(
                    target=self.handle_peer, args=(response_socket,)
                )
                response_handler.start()
            except TimeoutError as e:
                continue
            except OSError as e:
                if self.evExit.is_set():
                    print("Server socket closed, exiting server...")
                else:
                    print(f"Unexpected OSError: {e}")
                    raise e

        print("Server thread exiting.")
        if self.server_socket:
            self.server_socket.close()  # Ensure the server socket is closed

    # Function to handle requests from connected peers
    def handle_peer(self, response_socket):
        peer_id = None
        for pid, sock in self.response_sockets.items():
            if sock == response_socket:
                peer_id = pid
                break

        while not self.evExit.is_set():
            msg = response_socket.recv(1024)
            if not msg:
                print(f'Peer {peer_id} closed connection.')
                break
            print(f"Received message from {peer_id}: {msg}")
            cmds = msg.decode().strip().split()

            # Handle SRCH filename
            if (len(cmds) == 0) or (not cmds[0]):
                print('Empty message.')
            elif (cmds[0] == 'SRCH') and cmds[1]:
                filename = cmds[1]
                file_path = os.path.join(self.shared_dir, filename)
                if os.path.exists(file_path):
                    hint = f'150 {filename} found.'
                else:
                    hint = f'450 {filename} not found.'
                print(f"Response to peer {peer_id}: {hint}")
                response_socket.sendall(hint.encode())

    # Function to find active peers
    def scan_peers(self, peer_port):
        scan_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        scan_socket.settimeout(1) # avoid long waits
        print(f'Scanning peer {peer_port}...')
        try:
            scan_socket.connect((self.host, peer_port))
            print(f'Peer {peer_port} is active.')
            scan_socket.close()
            return (peer_port, True)
        except (socket.timeout, socket.error):
            print(f'Peer {peer_port} is inactive.')
            return (peer_port, False) 

    # Function to run the console for interaction
    def console(self):
        while True:
            commands = input(">:").strip().split()

            # === Task 1: describe the usage of each command ===
            if (not commands) or (commands[0] == "help") or (commands[0] == "?"):
                print("\nhelp / ?: Show usage of all commands.")
                print("scan: Discover active peers. For demonstration, limit the peer_id range from 5000 to 5009.")
                print("lp: List connected peers.")
                print("connect <peer_id>: Connect to a peer.")
                print("disconnect <peer_id>: Disconnect from a peer.")
                print("sf <filename>: Search for a file on all connected peers.")
                print("request <filename> <peer_id>: Request a file from a peer.")
                print("quit: Quit the program.\n")
            
            # === Task 2: discover active peers and list connected peers ===
            elif commands[0] == "scan": # discover active peers
                print("Discover active peers:")
                for port in range(5000, 5010):
                    if port != self.port:  # Don't scan self
                        self.scan_peers(port)
            elif commands[0] == "lp":  # list peers
                print('List connected peers:')
                with self.lock:
                    if not self.request_sockets:
                        print(f'Node {self.port} has no connected peers.')
                    else:
                        print(f'Node {self.port} has connected peers: ', end='')
                        for p in self.request_sockets:
                            print(f'{p} ', end='')
                        print()

            # === handle peer connection and disconnection ===
            elif commands[0] == "connect":  # connect peer_id
                if len(commands) != 2:
                    print("Usage: connect <peer_id>")
                    continue
                peer_id = int(commands[1])
                print(f'Connect to peer {peer_id}:')
                hint = ''
                with self.lock:
                    if peer_id in self.request_sockets:
                        hint = f'Peer {peer_id} is already connected.'
                    else:
                        request_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                        try:
                            request_socket.connect((self.host, peer_id))
                            self.request_sockets[peer_id] = request_socket
                            hint = f'Peer {peer_id} connected.'
                        except socket.error as e:
                            hint = f'Peer {peer_id} is inactive.'
                print(hint)
            elif commands[0] == "disconnect":  # disconnect peer_id
                if len(commands) != 2:
                    print("Usage: disconnect <peer_id>")
                    continue
                peer_id = int(commands[1])
                print(f'Disconnect from peer {peer_id}:')
                hint = ''
                with self.lock:
                    if peer_id not in self.request_sockets:
                        hint = f'Peer {peer_id} is NOT connected.'
                    else:
                        self.request_sockets[peer_id].close()
                        hint = f'Peer {peer_id} disconnected.'
                        self.request_sockets.pop(peer_id)
                print(hint)

            # === Task 3: search for files on all connected peers ===
            elif commands[0] == "sf":  # search for files
                if len(commands) != 2:
                    print("Usage: sf <filename>")
                    continue
                filename = commands[1]
                print(f"Search for {filename} on all connected peers:")
                msg = f'SRCH {filename}'
                lostconnections = []
                for pid, psock in self.request_sockets.items():
                    psock.sendall(msg.encode())

                    # Receive response
                    data = psock.recv(1024)
                    if not data:
                        print(f'Peer {pid} disconnected.')
                        lostconnections.append(pid)
                        continue
                    response = data.decode().strip()
                    print(f"{response[4:-1]} on {pid}")
                
                # remove peers disconnected
                with self.lock:
                    for p in lostconnections:
                        self.request_sockets.pop(p)

            elif commands[0] == "request":
                if len(commands) != 3:
                    print("Usage: request <filename> <peer_id>")
                    continue
                print(f"Request file {commands[1]} from peer {commands[2]}.")
            elif commands[0] == "quit":
                self.evExit.set()  # Signal the server to stop
                break
            else:
                print("Unknown command.")

        # After the loop, close the server socket explicitly
        try:
            if self.server_socket:
                self.server_socket.close()  # Close the server socket to interrupt accept()
                time.sleep(0.1)
        except Exception as e:
            print(f"Error closing server socket: {e}")

        # Close all response and request sockets
        for svk, svv in self.response_sockets.items():
            svv.close()
        for sck, scv in self.request_sockets.items():
            scv.close()

        print("All sockets closed. Exiting program.")


# Main execution
if __name__ == "__main__":
    host = "127.0.0.1"  # We use the loopback address for testing
    port = int(input("Enter your port (e.g., 5000, 5001, etc.): "))

    shared_dir = f"./sf{port}"  # Directory containing shared files
    os.makedirs(shared_dir, exist_ok=True)

    peer = Node(host, port, shared_dir)

    # Start the server in a separate thread
    server_thread = threading.Thread(target=peer.start_server, daemon=True)
    server_thread.start()

    # Start the request interaction
    peer.console()

    # Wait for the server thread to finish
    server_thread.join(0.1)
    sys.exit(0)
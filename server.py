# server.py
import socket
import threading
import json
import time
import random
import heapq

HOST = "127.0.0.1"
PORT = 5000

# Priority queue for actions: (timestamp, seq, action_dict)
action_queue = []
queue_lock = threading.Lock()
seq_counter = 0

clients = []
clients_lock = threading.Lock()

# Simulated network latency (seconds)
MIN_LATENCY = 0.05
MAX_LATENCY = 0.20


def send_with_latency(sock, message_dict):
    """Send JSON message with artificial latency."""
    try:
        time.sleep(random.uniform(MIN_LATENCY, MAX_LATENCY))
        data = (json.dumps(message_dict) + "\n").encode("utf-8")
        sock.sendall(data)
    except OSError:
        # Client disconnected
        pass


def broadcast(message_dict):
    """Broadcast a message to all connected clients."""
    with clients_lock:
        for c in clients:
            send_with_latency(c, message_dict)


def handle_client(conn, addr):
    global seq_counter
    print(f"[SERVER] Client connected from {addr}")
    with clients_lock:
        clients.append(conn)

    buffer = ""
    try:
        while True:
            data = conn.recv(1024)
            if not data:
                break
            buffer += data.decode("utf-8")

            # Messages are delimited by newline
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                if not line.strip():
                    continue
                msg = json.loads(line)

                msg_type = msg.get("type")

                if msg_type == "time_request":
                    # Cristian's algorithm time server
                    server_time = time.time()
                    response = {
                        "type": "time_response",
                        "server_time": server_time
                    }
                    send_with_latency(conn, response)

                elif msg_type == "action":
                    # Enqueue action based on timestamp
                    with queue_lock:
                        seq_counter += 1
                        heapq.heappush(
                            action_queue,
                            (msg["timestamp"], seq_counter, msg)
                        )

                else:
                    print(f"[SERVER] Unknown message type: {msg_type}")

    except ConnectionResetError:
        pass
    finally:
        print(f"[SERVER] Client {addr} disconnected")
        with clients_lock:
            if conn in clients:
                clients.remove(conn)
        conn.close()


def action_dispatcher():
    """
    Continuously dispatch actions in timestamp order.
    This is where "fairness" is enforced: actions are ordered
    by synchronized client timestamps, not arrival time.
    """
    while True:
        time.sleep(0.01)  # Small sleep to avoid busy loop
        with queue_lock:
            if not action_queue:
                continue
            timestamp, seq, msg = heapq.heappop(action_queue)

        # Broadcast ordered action to all clients
        broadcast_msg = {
            "type": "action_broadcast",
            "player_id": msg["player_id"],
            "action": msg["action"],
            "timestamp": timestamp
        }

        print(f"[SERVER] Broadcasting ordered action: {broadcast_msg}")
        broadcast(broadcast_msg)


def main():
    print(f"[SERVER] Starting on {HOST}:{PORT}")
    dispatcher_thread = threading.Thread(target=action_dispatcher, daemon=True)
    dispatcher_thread.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, PORT))
        s.listen()
        print("[SERVER] Waiting for clients...")

        while True:
            conn, addr = s.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            t.start()


if __name__ == "__main__":
    main()

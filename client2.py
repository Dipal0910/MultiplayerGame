# client2.py
import socket
import threading
import json
import time
import random

HOST = "127.0.0.1"
PORT = 5000

PLAYER_ID = 2  # Player 2


# Local logical clock with drift
class DriftClock:
    def __init__(self):
        # Start close to actual time
        self.local_time = time.time()
        # Drift factor: +/- up to ~0.5% speed difference
        self.drift_rate = 1.0 + random.uniform(-0.005, 0.005)
        self.lock = threading.Lock()
        self.running = True

    def start(self):
        t = threading.Thread(target=self._run, daemon=True)
        t.start()

    def _run(self):
        last = time.time()
        while self.running:
            now = time.time()
            dt = now - last
            last = now
            with self.lock:
                self.local_time += dt * self.drift_rate
            time.sleep(0.01)

    def get_time(self):
        with self.lock:
            return self.local_time

    def set_time(self, new_time):
        with self.lock:
            self.local_time = new_time


def cristian_sync(sock, clock):
    """
    Periodically ask server for time (Cristian's algorithm, simplified).
    """
    SYNC_INTERVAL = 5.0  # seconds
    while True:
        time.sleep(SYNC_INTERVAL)
        try:
            req = {"type": "time_request"}
            sock.sendall((json.dumps(req) + "\n").encode("utf-8"))
        except OSError:
            break


def receiver(sock, clock):
    """
    Receive time sync responses and action broadcasts from server.
    """
    buffer = ""
    while True:
        try:
            data = sock.recv(1024)
            if not data:
                print(f"[CLIENT {PLAYER_ID}] Disconnected from server.")
                break
            buffer += data.decode("utf-8")

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                if not line.strip():
                    continue
                msg = json.loads(line)

                msg_type = msg.get("type")
                if msg_type == "time_response":
                    server_time = msg["server_time"]
                    # Simplified Cristian: set local logical clock to server time
                    clock.set_time(server_time)
                    print(f"[CLIENT {PLAYER_ID}] Clock synchronized to {server_time:.3f}")

                elif msg_type == "action_broadcast":
                    ts = msg["timestamp"]
                    pid = msg["player_id"]
                    action = msg["action"]
                    print(f"[CLIENT {PLAYER_ID}] {ts:.3f} | Player {pid} -> {action}")

                else:
                    print(f"[CLIENT {PLAYER_ID}] Unknown message: {msg}")

        except ConnectionResetError:
            print(f"[CLIENT {PLAYER_ID}] Connection reset by server.")
            break


def main():
    clock = DriftClock()
    clock.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.connect((HOST, PORT))
        print(f"[CLIENT {PLAYER_ID}] Connected to server.")

        # Start threads
        recv_thread = threading.Thread(target=receiver, args=(sock, clock), daemon=True)
        recv_thread.start()

        sync_thread = threading.Thread(target=cristian_sync, args=(sock, clock), daemon=True)
        sync_thread.start()

        # Main loop: read actions from user
        try:
            while True:
                action = input(f"[CLIENT {PLAYER_ID}] Enter action (move/shoot/pickup/quit): ").strip()
                if not action:
                    continue
                if action.lower() == "quit":
                    print(f"[CLIENT {PLAYER_ID}] Quitting...")
                    break

                ts = clock.get_time()
                msg = {
                    "type": "action",
                    "player_id": PLAYER_ID,
                    "action": action,
                    "timestamp": ts
                }

                # Optional client-side artificial latency
                time.sleep(random.uniform(0.0, 0.1))

                sock.sendall((json.dumps(msg) + "\n").encode("utf-8"))
        except (EOFError, KeyboardInterrupt):
            pass

    clock.running = False
    print(f"[CLIENT {PLAYER_ID}] Closed.")


if __name__ == "__main__":
    main()

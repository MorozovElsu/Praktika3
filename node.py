"""Сетевой узел: TCP-сообщения и UDP-объявления в локальной сети."""
import json
import logging
import queue
import select
import socket
import struct
import threading
import time
import uuid
from datetime import datetime

PROTOCOL = "practice3.chat.v1"
LIMIT = 16_384


def encode(data):
    return json.dumps(data, ensure_ascii=False).encode("utf-8")


def read_exact(sock, size, deadline):
    data = bytearray()
    while len(data) < size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Истекло время приёма")
        sock.settimeout(remaining)
        part = sock.recv(size - len(data))
        if not part:
            raise ConnectionError("Неполный пакет")
        data.extend(part)
    return bytes(data)


def identity(packet):
    if not isinstance(packet, dict) or packet.get("protocol") != PROTOCOL:
        raise ValueError("Неизвестный формат")
    ident = str(uuid.UUID(packet["id"]))
    name = packet["name"]
    if not isinstance(name, str) or not name.strip() or len(name) > 48:
        raise ValueError("Некорректное имя")
    return ident, name


class Node:
    def __init__(self, cfg):
        self.events = queue.Queue()
        self.outbox = queue.Queue(64)
        self.stop = threading.Event()
        self.id = str(uuid.uuid4())
        self.peers = {}
        self.lock = threading.Lock()
        self.threads = []
        self.sockets = []
        try:
            self.tcp = self.make_socket(socket.SOCK_STREAM)
            self.tcp.bind((cfg.get("address", "0.0.0.0"), cfg.get("port", 0)))
            self.tcp.listen(16)
            self.port = self.tcp.getsockname()[1]
            self.name = cfg.get("name") or f"{socket.gethostname()}-{self.port}"
            self.base = dict(protocol=PROTOCOL, id=self.id, name=self.name)
            identity(self.base)
            self.channel = cfg.get("discovery_port", 42830)
            if type(self.channel) is not int or not 1 <= self.channel <= 65535:
                raise ValueError("Некорректный UDP-порт")
            self.broadcast = cfg.get("broadcast", "255.255.255.255")
            socket.inet_pton(socket.AF_INET, self.broadcast)
            self.udp = self.make_socket(socket.SOCK_DGRAM)
            self.udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.udp.bind(("", self.channel))
            self.beacon = self.make_socket(socket.SOCK_DGRAM)
            self.beacon.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            self.beacon.bind((self.tcp.getsockname()[0], 0))
            self.local_ports = []
            self.local = None
            if self.tcp.getsockname()[0] in ("0.0.0.0", "127.0.0.1"):
                self.local_ports = [1024 + (self.channel - 1024 + i) % 64512
                                    for i in range(1, 9)]
                local = self.make_socket(socket.SOCK_DGRAM)
                for port in self.local_ports:
                    try:
                        local.bind(("127.0.0.1", port))
                    except OSError:
                        continue
                    self.local = local
                    break
        except Exception:
            self.close()
            raise

    def make_socket(self, kind):
        sock = socket.socket(socket.AF_INET, kind)
        self.sockets.append(sock)
        sock.settimeout(0.35)
        return sock

    def start(self):
        for task in (self.announce, self.discover, self.receive, self.send_loop):
            t = threading.Thread(target=task, name=task.__name__)
            t.start()
            self.threads.append(t)

    def announce(self):
        packet = encode(dict(self.base, port=self.port, channel=self.channel))
        while not self.stop.is_set():
            try:
                self.beacon.sendto(packet, (self.broadcast, self.channel))
            except OSError as exc:
                if not self.stop.is_set():
                    logging.warning("UDP-объявление: %s", exc)
            if self.local is not None:
                try:
                    for port in self.local_ports:
                        self.beacon.sendto(packet, ("127.0.0.1", port))
                except OSError as exc:
                    if not self.stop.is_set():
                        logging.warning("Локальное объявление: %s", exc)
            now = time.monotonic()
            with self.lock:
                self.peers = {k:v for k,v in self.peers.items() if now-v[3] < 7}
            self.stop.wait(2)

    def discover(self):
        while not self.stop.is_set():
            try:
                listeners = [self.udp] if self.local is None else [self.udp, self.local]
                ready, _, _ = select.select(listeners, [], [], 0.35)
                if not ready:
                    continue
                packet, addr = ready[0].recvfrom(1024)
                info = json.loads(packet)
                who, name = identity(info)
                if info.get("channel") != self.channel:
                    continue
                port = info["port"]
                if who == self.id or type(port) is not int or not 1 <= port <= 65535:
                    continue
                with self.lock:
                    self.peers[who] = (name, addr[0], port, time.monotonic())
            except TimeoutError:
                continue
            except ConnectionResetError as exc:
                # Windows can report ICMP port-unreachable for an unused UDP port.
                if getattr(exc, "winerror", None) != 10054 and not self.stop.is_set():
                    logging.warning("UDP: %s", exc)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                if not self.stop.is_set():
                    logging.warning("UDP-приём: %s", exc)

    def snapshot(self):
        with self.lock:
            return {k:v[:3] for k,v in self.peers.items()}

    def receive(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.tcp.accept()
            except TimeoutError:
                continue
            except OSError as exc:
                if not self.stop.is_set():
                    logging.error("TCP accept: %s", exc)
                continue
            with conn:
                try:
                    deadline = time.monotonic()+2
                    size, = struct.unpack("!I", read_exact(conn, 4, deadline))
                    if not 0 < size <= LIMIT:
                        raise ValueError("Недопустимый размер пакета")
                    packet = json.loads(read_exact(conn, size, deadline))
                    _, name = identity(packet)
                    body = packet["text"]
                    if not isinstance(body, str) or not body.strip() or len(body)>2000:
                        raise ValueError("Недопустимый текст")
                    self.record(name+" → мне", body)
                    conn.sendall(b"OK")
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    logging.warning("TCP-приём: %s", exc)

    def record(self, direction, body):
        stamp = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
        self.events.put(f"[{stamp}] {direction}: {body}")

    def send(self, who, body):
        if not body.strip() or len(body)>2000:
            raise ValueError("Введите от 1 до 2000 символов")
        peer = self.snapshot().get(who)
        if not peer:
            raise ValueError("Выберите доступного собеседника")
        self.outbox.put_nowait((peer, body))

    def send_loop(self):
        while not self.stop.is_set():
            try:
                (name, host, port), body = self.outbox.get(timeout=0.25)
            except queue.Empty:
                continue
            try:
                payload = encode(dict(self.base, text=body))
                with socket.create_connection((host, port), timeout=2) as conn:
                    conn.sendall(struct.pack("!I", len(payload))+payload)
                    if read_exact(conn, 2, time.monotonic()+2) != b"OK":
                        raise ValueError("Нет подтверждения")
                self.record("Я → "+name, body)
            except (OSError, ValueError) as exc:
                logging.warning("Отправка %s: %s", name, exc)
                self.record("Система", "Доставка не подтверждена: "+name)

    def close(self):
        self.stop.set()
        for sock in self.sockets:
            sock.close()
        for t in self.threads:
            t.join()

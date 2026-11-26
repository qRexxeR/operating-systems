"""Network side of the local P2P messenger."""

from dataclasses import dataclass
from datetime import datetime
import json
import logging
import queue
import socket
import struct
import threading
import time
import uuid


PROTOCOL = "practice3-p2p/1"
DISCOVERY_INTERVAL = 2.0
PEER_TTL = 7.0
POLL_TIMEOUT = 0.25
TCP_TIMEOUT = 1.5
ACKNOWLEDGEMENT = b"\x06"
FRAME_HEADER = struct.Struct("!I")
MAX_FRAME = 16_384
MAX_MESSAGE = 1000
MAX_NAME = 24


@dataclass(frozen=True)
class Peer:
    node_id: str
    name: str
    host: str
    port: int
    last_seen: float


@dataclass(frozen=True)
class Message:
    sender: str
    text: str
    sent_at: datetime


def primary_ipv4():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            probe.connect(("255.255.255.255", 9))
            return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"


def local_ipv4_addresses():
    try:
        return socket.gethostbyname_ex(socket.gethostname())[2]
    except OSError:
        return []


def json_bytes(payload):
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def receive_exact(connection, size, deadline):
    data = bytearray()
    while len(data) < size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Истекло время ожидания TCP-данных")
        connection.settimeout(remaining)
        chunk = connection.recv(size - len(data))
        if not chunk:
            raise ConnectionError("TCP-соединение прервалось при чтении")
        data.extend(chunk)
    return bytes(data)


def valid_name(name):
    return (
        isinstance(name, str)
        and 1 <= len(name) <= MAX_NAME
        and name == name.strip()
        and all(character.isprintable() for character in name)
    )


class PeerNode:
    def __init__(self, name, host, tcp_port, discovery_port, logger: logging.Logger):
        self.name = name
        self.node_id = uuid.uuid4().hex
        self.address = primary_ipv4() if host == "auto" else host
        self.discovery_port = discovery_port
        self.logger = logger
        self.events = queue.Queue()
        self.outbox = queue.Queue(maxsize=32)
        self.stop = threading.Event()
        self.peers = {}
        self.peers_lock = threading.Lock()
        self.use_lan = host == "auto" or not host.startswith("127.")
        self.use_loopback = host == "auto" or host.startswith("127.")
        self.beacons = []

        if host == "auto":
            routes = [("127.0.0.1", "127.255.255.255")]
            if not self.address.startswith("127."):
                routes.insert(0, ("", "255.255.255.255"))
            for interface in dict.fromkeys(local_ipv4_addresses()):
                if interface != self.address and not interface.startswith("127."):
                    routes.append((interface, "255.255.255.255"))
        else:
            routes = [(host, "255.255.255.255" if self.use_lan else "127.255.255.255")]

        sockets = []
        try:
            self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sockets.append(self.listener)
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            else:
                self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            bind_host = "" if host == "auto" else host
            self.listener.bind((bind_host, tcp_port))
            self.port = self.listener.getsockname()[1]
            self.listener.listen()
            self.listener.settimeout(POLL_TIMEOUT)

            self.discovery = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sockets.append(self.discovery)
            self.discovery.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.discovery.bind(("", discovery_port))
            self.discovery.settimeout(POLL_TIMEOUT)

            for interface, destination in routes:
                beacon = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                sockets.append(beacon)
                try:
                    beacon.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                    beacon.settimeout(POLL_TIMEOUT)
                    if interface:
                        beacon.bind((interface, 0))
                except OSError:
                    if host != "auto":
                        raise
                    self.logger.exception("Невозможно использовать интерфейс %s для поиска", interface)
                    beacon.close()
                    continue
                self.beacons.append((beacon, destination))
        except OSError:
            for opened_socket in sockets:
                opened_socket.close()
            raise

        self.workers = [
            threading.Thread(target=operation, name=thread_name)
            for operation, thread_name in (
                (self.discover, "UDP discovery"),
                (self.receive, "TCP listener"),
                (self.deliver, "TCP sender"),
            )
        ]
        for worker in self.workers:
            worker.start()

    def peer_list(self):
        with self.peers_lock:
            return sorted(self.peers.values(), key=lambda peer: (peer.name.casefold(), peer.port))

    def send(self, peer, text):
        message = Message(self.name, text, datetime.now().astimezone().replace(microsecond=0))
        self.outbox.put_nowait((peer, message))

    def discover(self):
        packet = json_bytes({
            "protocol": PROTOCOL, "id": self.node_id, "name": self.name, "port": self.port,
        })
        next_beacon = 0.0
        try:
            while not self.stop.is_set():
                now = time.monotonic()
                if now >= next_beacon:
                    for beacon, destination in self.beacons:
                        try:
                            beacon.sendto(packet, (destination, self.discovery_port))
                        except OSError:
                            self.logger.exception("Не удалось отправить объявление на %s", destination)
                    next_beacon = now + DISCOVERY_INTERVAL

                try:
                    data, source = self.discovery.recvfrom(1024)
                    self.record_peer(data, source[0])
                except socket.timeout:
                    pass
                except OSError:
                    self.logger.exception("Ошибка приёма объявления UDP")
                    self.stop.wait(POLL_TIMEOUT)

                cutoff = time.monotonic() - PEER_TTL
                with self.peers_lock:
                    for node_id, peer in list(self.peers.items()):
                        if peer.last_seen < cutoff:
                            del self.peers[node_id]
        finally:
            self.discovery.close()
            for beacon, _ in self.beacons:
                beacon.close()

    def record_peer(self, data, source):
        try:
            packet = json.loads(data.decode("utf-8"))
            if not isinstance(packet, dict) or packet.get("protocol") != PROTOCOL:
                return
            node_id = packet["id"]
            name = packet["name"]
            port = packet["port"]
            if not isinstance(node_id, str) or uuid.UUID(hex=node_id).hex != node_id:
                raise ValueError("Неверный идентификатор узла")
            if not valid_name(name) or type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("Неверное имя или порт узла")
        except (KeyError, UnicodeError, ValueError, RecursionError):
            return

        if node_id == self.node_id:
            return
        from_loopback = source.startswith("127.")
        if (from_loopback and not self.use_loopback) or (not from_loopback and not self.use_lan):
            return
        now = time.monotonic()
        with self.peers_lock:
            known = self.peers.get(node_id)
            if known is not None and known.host != source and now - known.last_seen < PEER_TTL:
                prefer_lan = known.host.startswith("127.") and not from_loopback
                if source != self.address and not prefer_lan:
                    return
            self.peers[node_id] = Peer(node_id, name, source, port, now)

    def receive(self):
        try:
            while not self.stop.is_set():
                try:
                    connection, source = self.listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    self.logger.exception("Ошибка приёма TCP-соединения")
                    self.stop.wait(POLL_TIMEOUT)
                    continue

                try:
                    with connection:
                        message = self.read_message(connection)
                        self.events.put(("incoming", message))
                        connection.settimeout(TCP_TIMEOUT)
                        connection.sendall(ACKNOWLEDGEMENT)
                except (OSError, KeyError, UnicodeError, ValueError, RecursionError):
                    self.logger.exception("Ошибка приёма сообщения от %s:%s", *source)
        finally:
            self.listener.close()

    def read_message(self, connection):
        deadline = time.monotonic() + TCP_TIMEOUT
        raw_size = receive_exact(connection, FRAME_HEADER.size, deadline)
        size, = FRAME_HEADER.unpack(raw_size)
        if not 1 <= size <= MAX_FRAME:
            raise ValueError("Недопустимый размер TCP-сообщения")
        data = receive_exact(connection, size, deadline)
        packet = json.loads(data.decode("utf-8"))
        if not isinstance(packet, dict) or packet.get("protocol") != PROTOCOL:
            raise ValueError("Неверный протокол TCP-сообщения")
        sender, text, timestamp = packet["name"], packet["text"], packet["sent_at"]
        if not valid_name(sender):
            raise ValueError("Недопустимое имя отправителя")
        if not isinstance(text, str) or not 1 <= len(text) <= MAX_MESSAGE or not text.isprintable():
            raise ValueError("Недопустимый текст сообщения")
        if not isinstance(timestamp, str):
            raise ValueError("Неверная отметка времени")
        sent_at = datetime.fromisoformat(timestamp)
        if sent_at.utcoffset() is None or sent_at.microsecond:
            raise ValueError("Требуется время с часовым поясом и точностью до секунды")
        return Message(sender, text, sent_at)

    def deliver(self):
        while not self.stop.is_set():
            try:
                peer, message = self.outbox.get(timeout=POLL_TIMEOUT)
            except queue.Empty:
                continue
            if self.stop.is_set():
                break
            try:
                self.transmit(peer, message)
                self.events.put(("outgoing", (peer, message)))
            except OSError:
                self.logger.exception("Ошибка отправки сообщения узлу %s:%s", peer.host, peer.port)
                self.events.put(("error", (peer, message)))

    def transmit(self, peer, message):
        body = json_bytes({
            "protocol": PROTOCOL,
            "name": message.sender,
            "text": message.text,
            "sent_at": message.sent_at.isoformat(timespec="seconds"),
        })
        with socket.create_connection((peer.host, peer.port), timeout=TCP_TIMEOUT) as connection:
            connection.sendall(FRAME_HEADER.pack(len(body)) + body)
            confirmation = connection.recv(1)
            if confirmation != ACKNOWLEDGEMENT:
                raise ConnectionError("Узел не подтвердил приём сообщения")

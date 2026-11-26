"""Desktop interface and configuration for the local P2P messenger."""

import argparse
import ipaddress
import json
import logging
import os
from pathlib import Path
import queue
import socket
import tkinter as tk
from tkinter import messagebox, ttk

from peer_node import MAX_MESSAGE, MAX_NAME, PeerNode, valid_name


DEFAULTS = {"host": "auto", "tcp_port": 0, "discovery_port": 45837}


def read_config(path):
    if path is None:
        default_path = Path("p2p-config.json")
        if not default_path.exists():
            return DEFAULTS.copy()
        path = default_path
    with path.open(encoding="utf-8-sig") as settings_file:
        settings = json.load(settings_file)
    if not isinstance(settings, dict):
        raise ValueError("В файле настроек ожидается объект JSON")
    if settings.keys() - DEFAULTS.keys() - {"name"}:
        raise ValueError("Допустимые настройки: name, host, tcp_port, discovery_port")
    config = {**DEFAULTS, **settings}
    if config["host"] != "auto":
        host = config["host"]
        if not isinstance(host, str):
            raise ValueError("Укажите локальный IPv4-адрес или auto")
        address = ipaddress.IPv4Address(host)
        if address.is_unspecified or address.is_multicast or host == "255.255.255.255":
            raise ValueError("Укажите локальный IPv4-адрес или auto")
    for key, minimum in (("tcp_port", 0), ("discovery_port", 1)):
        if type(config[key]) is not int or not minimum <= config[key] <= 65535:
            raise ValueError(f"Значение {key} должно быть целым числом от {minimum} до 65535")
    return config


def setup_logger(log_dir):
    if log_dir is None:
        state_home = os.environ.get("LOCALAPPDATA") or os.environ.get("XDG_STATE_HOME")
        base = Path(state_home) if state_home else Path.home() / ".local" / "state"
        log_dir = base / "p2p-messenger" / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"messenger-{os.getpid()}.log"
    logger = logging.getLogger("p2p-messenger")
    logger.setLevel(logging.ERROR)
    handler = logging.FileHandler(log_file, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(threadName)s] %(message)s"))
    logger.addHandler(handler)
    return logger, log_file


class ChatWindow:
    def __init__(self, root, node):
        self.root = root
        self.node = node
        self.peers = []
        self.closing = False
        self.root.title(f"P2P Мессенджер — {node.name}")
        self.root.geometry("625x440")
        self.root.minsize(540, 365)
        self.root.configure(background="#f3f5f8")
        self.root.protocol("WM_DELETE_WINDOW", self.close)

        style = ttk.Style(root)
        style.theme_use("clam")
        style.configure("TFrame", background="#f3f5f8")
        style.configure("TLabel", background="#f3f5f8", foreground="#172637", font=("Segoe UI", 10))
        style.configure("Title.TLabel", font=("Segoe UI", 16, "bold"))
        style.configure("Heading.TLabel", font=("Segoe UI", 10, "bold"))
        style.configure("Muted.TLabel", foreground="#4f6378")
        style.configure("Send.TButton", padding=(12, 6), font=("Segoe UI", 10, "bold"))
        style.configure("TEntry", padding=(7, 6))

        content = ttk.Frame(root, padding=(15, 12, 15, 10))
        content.pack(fill="both", expand=True)
        content.columnconfigure(1, weight=1)
        content.rowconfigure(3, weight=1)
        ttk.Label(content, text=node.name, style="Title.TLabel").grid(row=0, column=0, columnspan=2, sticky="w")
        ttk.Label(
            content, text=f"Узел {node.address}:{node.port}", style="Muted.TLabel",
        ).grid(row=1, column=0, columnspan=2, sticky="w", pady=(0, 10))
        ttk.Label(content, text="Участники", style="Heading.TLabel").grid(row=2, column=0, sticky="w", pady=(0, 4))
        ttk.Label(content, text="Сообщения", style="Heading.TLabel").grid(row=2, column=1, sticky="w", pady=(0, 4))

        peer_panel = ttk.Frame(content)
        peer_panel.grid(row=3, column=0, sticky="nsew", padx=(0, 12))
        self.peer_list = tk.Listbox(
            peer_panel, width=18, font=("Segoe UI", 10), relief="solid", borderwidth=1,
            highlightthickness=0, background="#ffffff", foreground="#172637",
            selectbackground="#d6e7fb", selectforeground="#172637", exportselection=False,
        )
        peer_scroll = ttk.Scrollbar(peer_panel, command=self.peer_list.yview)
        self.peer_list.configure(yscrollcommand=peer_scroll.set)
        peer_scroll.pack(side="right", fill="y")
        self.peer_list.pack(side="left", fill="both", expand=True)
        self.peer_list.bind("<<ListboxSelect>>", self.select_peer)

        history_panel = ttk.Frame(content)
        history_panel.grid(row=3, column=1, sticky="nsew")
        self.history = tk.Text(
            history_panel, width=1, height=1, font=("Segoe UI", 10), wrap="word",
            relief="solid", borderwidth=1, highlightthickness=0, padx=10, pady=8,
            background="#ffffff", foreground="#172637", state="disabled",
        )
        history_scroll = ttk.Scrollbar(history_panel, command=self.history.yview)
        self.history.configure(yscrollcommand=history_scroll.set)
        history_scroll.pack(side="right", fill="y")
        self.history.pack(side="left", fill="both", expand=True)
        self.history.tag_configure("incoming", foreground="#234369", font=("Segoe UI", 10, "bold"))
        self.history.tag_configure("outgoing", foreground="#2a604a", font=("Segoe UI", 10, "bold"))
        self.history.tag_configure("error", foreground="#9b2929", font=("Segoe UI", 10, "bold"))

        compose = ttk.Frame(content)
        compose.grid(row=4, column=1, sticky="ew", pady=(9, 0))
        self.entry = ttk.Entry(compose, font=("Segoe UI", 10))
        self.entry.pack(side="left", fill="x", expand=True, padx=(0, 7))
        self.entry.bind("<Return>", self.send)
        self.send_button = ttk.Button(compose, text="Отправить", command=self.send, style="Send.TButton")
        self.send_button.pack(side="right")
        self.send_button.state(["disabled"])
        self.status = tk.StringVar(value="Поиск участников…")
        ttk.Label(content, textvariable=self.status, style="Muted.TLabel").grid(
            row=5, column=0, columnspan=2, sticky="w", pady=(6, 0),
        )
        self.root.after(80, self.refresh)

    def refresh(self):
        if self.closing:
            return
        current = self.node.peer_list()
        signature = lambda peers: [(peer.node_id, peer.name, peer.host, peer.port) for peer in peers]
        if signature(self.peers) != signature(current):
            selection = self.peer_list.curselection()
            selected_id = self.peers[selection[0]].node_id if selection else None
            self.peer_list.delete(0, "end")
            for index, peer in enumerate(current):
                self.peer_list.insert("end", peer.name)
                if peer.node_id == selected_id:
                    self.peer_list.selection_set(index)
            self.peers = current
            if len(current) == 1 and not self.peer_list.curselection():
                self.peer_list.selection_set(0)
            self.select_peer()

        for _ in range(60):
            try:
                event, value = self.node.events.get_nowait()
            except queue.Empty:
                break
            if event == "incoming":
                stamp = value.sent_at.astimezone().strftime("%d.%m.%Y %H:%M:%S")
                self.add_history(f"{stamp}   {value.sender} → вы", value.text, event)
            else:
                peer, message = value
                stamp = message.sent_at.astimezone().strftime("%d.%m.%Y %H:%M:%S")
                if event == "outgoing":
                    self.add_history(f"{stamp}   Вы → {peer.name}", message.text, event)
                else:
                    self.add_history(f"{stamp}   Ошибка доставки → {peer.name}", message.text, event)
        self.root.after(100, self.refresh)

    def select_peer(self, *_):
        selection = self.peer_list.curselection()
        if selection:
            peer = self.peers[selection[0]]
            self.status.set(f"Получатель: {peer.name} · {peer.host}:{peer.port}")
            self.send_button.state(["!disabled"])
        else:
            self.status.set("Выберите получателя" if self.peers else "Поиск участников…")
            self.send_button.state(["disabled"])

    def send(self, *_):
        if self.closing:
            return
        selected = self.peer_list.curselection()
        text = self.entry.get().strip()
        if not selected or not text:
            return
        if len(text) > MAX_MESSAGE or not text.isprintable():
            self.status.set(f"Введите одну строку до {MAX_MESSAGE} символов")
            return
        peer = self.peers[selected[0]]
        try:
            self.node.send(peer, text)
        except queue.Full:
            self.status.set("Очередь отправки заполнена. Повторите попытку.")
            return
        self.status.set(f"Получатель: {peer.name} · {peer.host}:{peer.port}")
        self.entry.delete(0, "end")

    def add_history(self, heading, body, tag):
        self.history.configure(state="normal")
        self.history.insert("end", heading + "\n", tag)
        self.history.insert("end", body + "\n\n")
        self.history.configure(state="disabled")
        self.history.see("end")

    def close(self):
        if self.closing:
            return
        self.closing = True
        self.node.stop.set()
        self.send_button.state(["disabled"])
        self.entry.state(["disabled"])
        self.status.set("Завершение работы…")
        self.wait_for_workers()

    def wait_for_workers(self):
        if any(worker.is_alive() for worker in self.node.workers):
            self.root.after(50, self.wait_for_workers)
        else:
            for worker in self.node.workers:
                worker.join()
            self.root.destroy()


def main():
    parser = argparse.ArgumentParser(description="Децентрализованный мессенджер для локальной сети")
    parser.add_argument("--name", help="имя участника в чате")
    parser.add_argument("--config", type=Path, help="путь к файлу конфигурации JSON")
    parser.add_argument("--log-dir", type=Path, help="каталог для журнала ошибок")
    args = parser.parse_args()

    root = tk.Tk()
    root.withdraw()
    logger = None
    log_file = None
    node = None
    try:
        logger, log_file = setup_logger(args.log_dir)

        def log_callback_error(exception_type, error, traceback):
            logger.error("Ошибка интерфейса", exc_info=(exception_type, error, traceback))

        root.report_callback_exception = log_callback_error
        config = read_config(args.config)
        name = args.name if args.name is not None else config.get("name", socket.gethostname()[:MAX_NAME])
        if not valid_name(name):
            raise ValueError(f"Имя должно содержать от 1 до {MAX_NAME} печатных символов")
        node = PeerNode(name, config["host"], config["tcp_port"], config["discovery_port"], logger)
        ChatWindow(root, node)
        root.deiconify()
        root.mainloop()
    except (OSError, ValueError, tk.TclError) as error:
        if logger is not None:
            logger.exception("Ошибка запуска или работы приложения")
        details = f"\n\nЖурнал: {log_file}" if log_file is not None else ""
        messagebox.showerror("Ошибка P2P Мессенджера", f"{error}{details}", parent=root)
        return 1
    finally:
        if node is not None:
            node.stop.set()
            for worker in node.workers:
                worker.join()
        try:
            root.destroy()
        except tk.TclError:
            pass
        logging.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

import argparse
import json
import logging
import os
import queue
import tkinter as tk
from logging.handlers import RotatingFileHandler
from pathlib import Path
from tkinter import messagebox, ttk

from node import Node


class Chat:
    def __init__(self, root, node):
        self.root, self.node = root, node
        self.ids = []
        root.title("P2P · "+node.name)
        root.geometry("710x390")
        frame = ttk.Frame(root, padding=16)
        frame.pack(fill="both", expand=True)
        ttk.Label(frame, text=node.name, font=("Segoe UI", 19, "bold")).pack(anchor="w")
        ttk.Label(frame, text=f"TCP {node.port}   ·   Обнаружение UDP {node.channel}").pack(anchor="w")
        ttk.Label(frame, text="Собеседник").pack(anchor="w", pady=(10,0))
        self.peer = ttk.Combobox(frame, state="readonly")
        self.peer.pack(fill="x")
        self.history = tk.Text(frame, state="disabled", wrap="word", height=7, font=("Segoe UI", 11))
        self.history.pack(fill="both",expand=True,pady=8)
        row = ttk.Frame(frame)
        row.pack(fill="x")
        self.entry = ttk.Entry(row)
        self.entry.pack(side="left", fill="x", expand=True)
        ttk.Button(row, text="Отправить", command=self.submit).pack(side="right", padx=(7,0))
        self.entry.bind("<Return>",lambda _:self.submit())
        root.protocol("WM_DELETE_WINDOW", self.close)
        self.refresh()

    def submit(self):
        try:
            idx = self.peer.current()
            self.node.send(self.ids[idx] if idx >= 0 else None, self.entry.get())
            self.entry.delete(0, "end")
        except (ValueError, queue.Full) as exc:
            messagebox.showwarning("Отправка",str(exc) or "Очередь сообщений заполнена",parent=self.root)

    def refresh(self):
        peers = self.node.snapshot()
        idx = self.peer.current()
        old_id = self.ids[idx] if 0 <= idx < len(self.ids) else None
        self.ids = sorted(peers,key=lambda k:(peers[k][0],k))
        self.peer["values"] = [f"{peers[k][0]}   ·   {peers[k][1]}:{peers[k][2]}" for k in self.ids]
        if self.ids:
            self.peer.current(self.ids.index(old_id) if old_id in self.ids else 0)
        else:
            self.peer.set("")
        self.history.configure(state="normal")
        for _ in range(100):
            try:
                self.history.insert("end",self.node.events.get_nowait()+"\n")
            except queue.Empty:
                break
        self.history.configure(state="disabled")
        self.history.see("end")
        self.timer=self.root.after(150,self.refresh)

    def close(self):
        self.root.after_cancel(self.timer)
        self.root.withdraw()
        self.node.close()
        self.root.destroy()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("config.json"))
    args=parser.parse_args()
    folder=Path(os.getenv("LOCALAPPDATA",Path.home()))/"Practice3Chat"/"logs"
    folder.mkdir(parents=True,exist_ok=True)
    logging.basicConfig(level=logging.WARNING,format="%(asctime)s %(threadName)s %(levelname)s %(message)s",
        handlers=[RotatingFileHandler(folder/f"chat-{os.getpid()}.log",maxBytes=512000,backupCount=2,encoding="utf-8")])
    root=tk.Tk()
    root.withdraw()
    try:
        cfg=json.loads(args.config.read_text(encoding="utf-8-sig")) if args.config.exists() else {}
        if not isinstance(cfg,dict):
            raise ValueError("В конфигурации ожидается объект JSON")
        node=Node(cfg)
    except (OSError,ValueError,TypeError,OverflowError) as exc:
        logging.exception("Ошибка запуска")
        messagebox.showerror("Ошибка запуска",str(exc),parent=root)
        root.destroy()
        return
    node.start()
    Chat(root,node)
    root.deiconify()
    root.mainloop()


if __name__=="__main__":
    main()

# -*- coding: utf-8 -*-
"""
chat_app.py —— 基于 TCP 流式套接字的两人点对点聊天程序（图形界面）
====================================================================

运行：  python chat_app.py

一个窗口，两种模式，勾选即可切换：
  · 监听模式：填写“端口 + 昵称” → 点【开始监听】→ 等待对方连入
  · 连接模式：填写“对方 IP + 端口 + 昵称” → 点【连接】→ 连上后互发消息

------------------------------------------------------------------------
设计要点（对应实验报告里的“关键技术”）
------------------------------------------------------------------------
1. 传输层：socket(AF_INET, SOCK_STREAM) 即 TCP 流式套接字，可靠、有序，
   但它是“字节流”，没有消息边界。两次 send 的数据可能被一次 recv 读到
   （粘包），一条消息也可能分几次 recv 才收全（半包）。

2. 应用层协议（解决粘包/半包）：
       每条消息 = 一行 JSON 文本 + 换行符 '\n'
   发送：json.dumps(dict) + '\n' → encode('utf-8') → sendall()
   接收：把收到的字节先攒进缓冲区，按 '\n' 切出一整行，再 json.loads()。
   这样 TCP 怎么切分字节都不影响“一条消息”的还原。

   消息类型：
       {"type": "hello", "nick": "小明"}              # 连接建立后互报昵称
       {"type": "chat",  "nick": "小明", "text": "你好"}  # 聊天正文

3. 并发：Tkinter 的事件循环（mainloop）必须一直转，界面才不会假死；
   而 accept()、recv()、connect() 都是阻塞调用。因此把它们放进后台线程，
   后台线程收到数据后不直接刷控件，而是把回调放进 queue.Queue；
   主线程用 after(30, ...) 定时清空队列，真正在界面线程里执行刷新。
   这样既不会假死，也符合“Tk 控件只能在主线程操作”的规则。

4. 状态机：idle（空闲）→ listening（监听中）/ connecting（连接中）
   → connected（已连接）→ 断开后回到 idle。按钮、输入框的可用状态都由
   当前状态决定，避免“没连上也允许发消息”之类的错乱。
"""

import json
import queue
import socket
import threading
import time
import traceback
import tkinter as tk
from tkinter import messagebox, ttk

# ----------------------------- 常量 -----------------------------
ANY_HOST = "0.0.0.0"        # 监听时绑定所有网卡，局域网内其他机器才能连进来
MAX_MSG_LEN = 1000          # 单条聊天消息的最大字符数
MAX_NICK_LEN = 20           # 昵称最大长度，防止对方发来超长昵称刷屏
ENCODING = "utf-8"
RECV_BUFFER = 4096
POLL_TIMEOUT = 0.5          # 套接字超时：让接收线程能周期性检查“是否该退出”
CONNECT_TIMEOUT = 5.0       # 连接超时（秒）

COLOR_ME = "#1a5fb4"        # 我方消息：蓝
COLOR_PEER = "#1f7a1f"      # 对方消息：绿
COLOR_SYS = "#b45309"       # 系统提示：橙
COLOR_HINT = "#6b7280"      # 次要文字：灰
COLOR_ERROR = "#b91c1c"     # 错误状态：红


# =====================================================================
#  一、连接封装：负责“一条 TCP 连接”上的分帧收发
# =====================================================================
class ChatLink:
    """把一条已建立的 TCP 连接包装成“可以收发 dict 的消息通道”。

    只做三件事：
      send(dict)   —— 加换行、转 JSON、加锁后 sendall
      recv()       —— 从缓冲区按 '\\n' 切出一条完整消息并还原成 dict
      close()      —— 关掉底层套接字
    """

    def __init__(self, sock, peer):
        self.sock = sock
        self.peer = peer                    # (ip, port)，只用于界面显示
        self.sock.settimeout(POLL_TIMEOUT)  # 不设永久阻塞，便于线程退出
        self._buf = b""                     # 接收缓冲区：存放还没凑成整行的字节
        self._send_lock = threading.Lock()  # 防止两个线程同时 sendall 把帧写花
        self.closed = threading.Event()

    # ---------- 发送 ----------
    def send(self, message):
        if self.closed.is_set():
            raise OSError("连接已关闭")
        data = (json.dumps(message, ensure_ascii=False) + "\n").encode(ENCODING)
        with self._send_lock:
            self.sock.sendall(data)        # sendall 保证数据全部交给内核

    # ---------- 接收 ----------
    def recv(self):
        """返回一条消息 dict；对方正常关闭返回 None；超时抛 socket.timeout。"""
        while True:
            # 1) 缓冲区里已经有完整的一行？有就直接切出来
            newline = self._buf.find(b"\n")
            if newline != -1:
                raw, self._buf = self._buf[:newline], self._buf[newline + 1:]
                raw = raw.strip()
                if not raw:                 # 空行直接忽略
                    continue
                try:
                    message = json.loads(raw.decode(ENCODING))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue                # 非法数据：丢弃这一行，不影响后续消息
                if isinstance(message, dict):
                    return message
                continue

            # 2) 不够一行，继续从套接字读
            chunk = self.sock.recv(RECV_BUFFER)
            if not chunk:                   # b"" 表示对方调用了 close()
                return None
            self._buf += chunk

    # ---------- 关闭 ----------
    def close(self):
        if self.closed.is_set():
            return
        self.closed.set()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)   # 通知对方“我不发了/不收了”
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


# =====================================================================
#  二、图形界面 + 业务逻辑
# =====================================================================
class ChatApp:
    def __init__(self, root):
        self.root = root
        self.state = "idle"          # idle / listening / connecting / connected
        self.listener = None         # 监听套接字（仅监听模式使用）
        self.link = None             # 当前聊天连接（ChatLink）
        self.my_nick = ""            # 自己开始监听/连接时填的昵称
        self.peer_nick = ""          # 对方通过 hello 报过来的昵称
        self.alive = True            # 窗口是否还活着（后台线程靠它判断要不要继续）
        self._last_ip = "127.0.0.1"  # 切到监听模式时暂存 IP，切回来再还原
        self._events = queue.Queue() # 后台线程 → 主线程 的事件队列

        self.mode_var = tk.StringVar(value="listen")
        self.port_var = tk.StringVar(value="8080")
        self.ip_var = tk.StringVar(value="127.0.0.1")
        self.nick_var = tk.StringVar()
        self.input_var = tk.StringVar()
        self.counter_var = tk.StringVar(value=f"0/{MAX_MSG_LEN}")
        self.status_var = tk.StringVar()

        self._build_ui()
        self._apply_mode_widgets()
        self._status("两人聊天需两个窗口：一个监听、一个连接；连上后在底部输入消息，按回车发送。")

        self.input_var.trace_add("write", self._on_input_changed)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self._drain_job = self.root.after(30, self._drain_events)  # 主线程定时处理后台事件

    # -----------------------------------------------------------------
    #  界面搭建
    # -----------------------------------------------------------------
    def _build_ui(self):
        root = self.root
        root.title("TCP 点对点聊天 · 监听 / 连接")
        root.geometry("760x620")
        root.minsize(640, 520)

        style = ttk.Style()
        try:
            style.theme_use("vista")     # Windows 下更接近系统原生外观
        except tk.TclError:
            pass
        style.configure("TLabel", font=("Microsoft YaHei UI", 10))
        style.configure("TButton", font=("Microsoft YaHei UI", 10))
        style.configure("TRadiobutton", font=("Microsoft YaHei UI", 10))
        style.configure("TLabelframe.Label", font=("Microsoft YaHei UI", 10, "bold"))

        pad = {"padx": 10, "pady": 6}

        # ---------- ① 模式选择 ----------
        mode_box = ttk.LabelFrame(root, text="① 选择模式")
        mode_box.pack(fill="x", padx=10, pady=(10, 4))
        self.rb_listen = ttk.Radiobutton(
            mode_box, text="监听模式（我是服务器，等待别人连我）",
            value="listen", variable=self.mode_var, command=self._on_mode_changed)
        self.rb_connect = ttk.Radiobutton(
            mode_box, text="连接模式（我是客户端，主动连对方）",
            value="connect", variable=self.mode_var, command=self._on_mode_changed)
        self.rb_listen.grid(row=0, column=0, sticky="w", **pad)
        self.rb_connect.grid(row=0, column=1, sticky="w", **pad)
        ttk.Label(mode_box,
                  text="提示：两人聊天需要运行本程序两次（两个窗口），一个选监听、一个选连接。",
                  foreground=COLOR_HINT).grid(row=1, column=0, columnspan=2,
                                              sticky="w", padx=10, pady=(0, 6))

        # ---------- ② 网络设置 ----------
        net_box = ttk.LabelFrame(root, text="② 网络设置")
        net_box.pack(fill="x", padx=10, pady=4)

        ttk.Label(net_box, text="端口：").grid(row=0, column=0, sticky="e", padx=(10, 2), pady=8)
        self.port_entry = ttk.Entry(net_box, textvariable=self.port_var, width=8)
        self.port_entry.grid(row=0, column=1, sticky="w", padx=(0, 16), pady=8)

        ttk.Label(net_box, text="对方 IP：").grid(row=0, column=2, sticky="e", padx=(0, 2), pady=8)
        self.ip_entry = ttk.Entry(net_box, textvariable=self.ip_var, width=16)
        self.ip_entry.grid(row=0, column=3, sticky="w", padx=(0, 16), pady=8)

        ttk.Label(net_box, text="我的昵称：").grid(row=0, column=4, sticky="e", padx=(0, 2), pady=8)
        self.nick_entry = ttk.Entry(net_box, textvariable=self.nick_var, width=14)
        self.nick_entry.grid(row=0, column=5, sticky="w", padx=(0, 10), pady=8)

        btn_box = ttk.Frame(net_box)
        btn_box.grid(row=1, column=0, columnspan=6, sticky="w", padx=10, pady=(0, 8))
        self.btn_main = ttk.Button(btn_box, text="开始监听", width=14, command=self._on_main_button)
        self.btn_main.pack(side="left")
        self.btn_hangup = ttk.Button(btn_box, text="断开", width=10,
                                     command=self._hangup, state="disabled")
        self.btn_hangup.pack(side="left", padx=(8, 0))
        ttk.Label(btn_box, text="（监听/连接后按钮会锁定，点“断开”可结束会话）",
                  foreground=COLOR_HINT).pack(side="left", padx=(12, 0))

        # ---------- ③ 消息显示区 ----------
        chat_box = ttk.LabelFrame(root, text="③ 聊天记录")
        self.chat_text = tk.Text(chat_box, height=10, wrap="word", state="disabled",
                                 font=("Microsoft YaHei UI", 10), bg="#fbfbfb",
                                 relief="flat", padx=8, pady=6)
        scroll = ttk.Scrollbar(chat_box, orient="vertical", command=self.chat_text.yview)
        self.chat_text.configure(yscrollcommand=scroll.set)
        scroll.pack(side="right", fill="y")
        self.chat_text.pack(side="left", fill="both", expand=True)
        self.chat_text.tag_configure("me", foreground=COLOR_ME)
        self.chat_text.tag_configure("peer", foreground=COLOR_PEER)
        self.chat_text.tag_configure("sys", foreground=COLOR_SYS)

        # ---------- ④ 输入区 ----------
        input_box = ttk.Frame(root)
        ttk.Label(input_box, text="消息：").pack(side="left")
        self.msg_entry = ttk.Entry(input_box, textvariable=self.input_var,
                                   font=("Microsoft YaHei UI", 10))
        self.msg_entry.pack(side="left", fill="x", expand=True, padx=(0, 6))
        self.msg_entry.bind("<Return>", self._on_enter)
        self.counter_label = ttk.Label(input_box, textvariable=self.counter_var,
                                       foreground=COLOR_HINT, width=10, anchor="e")
        self.counter_label.pack(side="left", padx=(0, 6))
        self.btn_send = ttk.Button(input_box, text="发送", width=8, command=self._send)
        self.btn_send.pack(side="left")

        hint = ttk.Label(root, text="回车也可以发送；空消息和超过 1000 字的消息不会发出。",
                         foreground=COLOR_HINT)

        # ---------- ⑤ 状态栏 ----------
        self.status_label = tk.Label(root, textvariable=self.status_var, anchor="w",
                                     relief="sunken", bg="#f0f0f0", fg="#1f2937",
                                     padx=8, pady=4, font=("Microsoft YaHei UI", 9))

        # 打包顺序很关键：先把底部“固定高度”的控件从下往上占好位置，
        # 最后让聊天区 expand 吃掉剩余空间；否则聊天区按 Text 默认高度把
        # 输入框和状态栏挤出窗口。
        self.status_label.pack(side="bottom", fill="x")
        input_box.pack(side="bottom", fill="x", padx=10, pady=(4, 2))
        hint.pack(side="bottom", anchor="w", padx=14, pady=(0, 4))
        chat_box.pack(fill="both", expand=True, padx=10, pady=4)

    # -----------------------------------------------------------------
    #  小工具：状态栏、聊天区、输入校验
    # -----------------------------------------------------------------
    def _status(self, text, error=False):
        self.status_var.set(text)
        self.status_label.configure(fg=COLOR_ERROR if error else "#1f2937")

    def _append(self, nick, text, tag):
        """向聊天区追加一行：[时间] 昵称：内容"""
        stamp = time.strftime("%H:%M:%S")
        self.chat_text.configure(state="normal")
        self.chat_text.insert("end", f"[{stamp}] {nick}：{text}\n", tag)
        self.chat_text.see("end")
        self.chat_text.configure(state="disabled")

    def _sys(self, text):
        """系统提示行，和聊天内容区分颜色。"""
        stamp = time.strftime("%H:%M:%S")
        self.chat_text.configure(state="normal")
        self.chat_text.insert("end", f"[{stamp}] 系统：{text}\n", "sys")
        self.chat_text.see("end")
        self.chat_text.configure(state="disabled")

    def _on_input_changed(self, *_args):
        length = len(self.input_var.get())
        self.counter_var.set(f"{length}/{MAX_MSG_LEN}")
        self.counter_label.configure(foreground=COLOR_ERROR if length > MAX_MSG_LEN else COLOR_HINT)

    def _read_nick(self):
        nick = self.nick_var.get().replace("\r", " ").replace("\n", " ").strip()
        if not nick:
            self._status("请先填写昵称，再开始监听或连接。", error=True)
            messagebox.showwarning("缺少昵称", "请先填写“我的昵称”。")
            return None
        if len(nick) > MAX_NICK_LEN:
            nick = nick[:MAX_NICK_LEN]
            self.nick_var.set(nick)
        return nick

    def _read_port(self):
        raw = self.port_var.get().strip()
        try:
            port = int(raw)
        except ValueError:
            self._status("端口必须是 1~65535 的整数。", error=True)
            messagebox.showerror("端口错误", "端口必须是 1~65535 之间的整数。")
            return None
        if not 1 <= port <= 65535:
            self._status("端口必须是 1~65535 的整数。", error=True)
            messagebox.showerror("端口错误", "端口必须是 1~65535 之间的整数。")
            return None
        return port

    @staticmethod
    def _format_addr(addr):
        return f"{addr[0]}:{addr[1]}"

    # -----------------------------------------------------------------
    #  模式切换（只改控件外观，不动网络状态）
    # -----------------------------------------------------------------
    def _on_mode_changed(self):
        if self.state != "idle":
            # 会话进行中不允许换模式：单选按钮此时本来就是 disabled 的，这里再兜底
            self._apply_mode_widgets()
            return
        self._apply_mode_widgets()
        if self.mode_var.get() == "listen":
            self._status("监听模式：填写端口和昵称，点“开始监听”等待对方连入。")
        else:
            self._status("连接模式：填写对方 IP、端口和昵称，点“连接”。")

    def _apply_mode_widgets(self):
        listen = self.mode_var.get() == "listen"
        if self.state == "idle":
            self.btn_main.configure(text="开始监听" if listen else "连接", state="normal")
            if listen:
                # 监听不需要填对方 IP，把值暂存起来并置灰
                self._last_ip = self.ip_var.get().strip() or self._last_ip
                self.ip_var.set("")
                self.ip_entry.configure(state="disabled")
            else:
                if not self.ip_var.get().strip():
                    self.ip_var.set(self._last_ip)
                self.ip_entry.configure(state="normal")

    # -----------------------------------------------------------------
    #  主按钮：开始监听 / 停止监听 / 连接
    # -----------------------------------------------------------------
    def _on_main_button(self):
        if self.state == "listening":
            self._stop_listening()
        elif self.state == "idle":
            if self.mode_var.get() == "listen":
                self._start_listening()
            else:
                self._start_connecting()
        # connected / connecting 时该按钮是 disabled，不会进到这里

    # ------------------------- 监听模式 -------------------------
    def _start_listening(self):
        nick = self._read_nick()
        if nick is None:
            return
        port = self._read_port()
        if port is None:
            return

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind((ANY_HOST, port))
            listener.listen(1)               # 只等一个聊天对象
            listener.settimeout(POLL_TIMEOUT)
        except OSError as exc:
            listener.close()
            self._status(f"监听失败：端口 {port} 无法使用（{exc}）。", error=True)
            messagebox.showerror(
                "监听失败",
                f"无法在端口 {port} 上监听：\n{exc}\n\n"
                "常见原因：该端口已被其他程序占用，或端口小于 1024 需要更高权限。\n"
                "换一个端口（例如 8081）再试。")
            return

        self.listener = listener
        self.my_nick = nick
        self.state = "listening"
        self._set_editable(False)
        self.btn_main.configure(text="停止监听", state="normal")
        self.btn_hangup.configure(state="normal")
        self._status(f"正在监听端口 {port}，等待对方连接……（本机 IP 可用 ipconfig 查看）")
        self._sys(f"开始监听 0.0.0.0:{port}，等待对方连入")

        threading.Thread(target=self._accept_loop, args=(listener,), daemon=True).start()

    def _accept_loop(self, listener):
        """后台线程：阻塞等待对方连入。"""
        while self.alive and self.listener is listener:
            try:
                client_sock, addr = listener.accept()
            except socket.timeout:
                continue                     # 每 0.5 秒醒一次，检查是否要退出
            except OSError:
                return                       # 监听套接字被关闭（停止监听/关窗口）
            link = ChatLink(client_sock, addr)
            self._ui(self._on_connected, link)
            return

    def _stop_listening(self):
        self._close_listener()
        self._sys("已停止监听")
        self._back_to_idle("已停止监听，可以重新开始。")

    # ------------------------- 连接模式 -------------------------
    def _start_connecting(self):
        nick = self._read_nick()
        if nick is None:
            return
        port = self._read_port()
        if port is None:
            return
        ip = self.ip_var.get().strip()
        if not ip:
            self._status("请输入对方的 IP 地址（同一台电脑测试可填 127.0.0.1）。", error=True)
            messagebox.showwarning("缺少 IP", "请输入对方的 IP 地址。")
            return

        self.my_nick = nick
        self.state = "connecting"
        self._set_editable(False)
        self.btn_main.configure(state="disabled")
        self.btn_hangup.configure(state="normal")
        self._status(f"正在连接 {ip}:{port} ……")
        self._sys(f"正在连接 {ip}:{port}")

        threading.Thread(target=self._connect_worker, args=(ip, port), daemon=True).start()

    def _connect_worker(self, ip, port):
        """后台线程：connect 可能阻塞几秒，不能放在界面线程里做。"""
        try:
            sock = socket.create_connection((ip, port), timeout=CONNECT_TIMEOUT)
        except OSError as exc:
            self._ui(self._connect_failed, exc)
            return
        if not self.alive:
            sock.close()
            return
        self._ui(self._on_connected, ChatLink(sock, (ip, port)))

    def _connect_failed(self, exc):
        if self.state != "connecting":
            return
        self._sys(f"连接失败：{exc}")
        self._back_to_idle(f"连接 {self.ip_var.get().strip()}:{self.port_var.get().strip()} 失败。",
                           error=True)
        messagebox.showerror(
            "连接失败",
            f"无法连接到对方：\n{exc}\n\n"
            "请检查：\n"
            "  1. 对方是否已经点“开始监听”；\n"
            "  2. IP 和端口是否填对；\n"
            "  3. 两台电脑是否在同一网络，且防火墙放行了该端口。")

    # -----------------------------------------------------------------
    #  连接建立之后
    # -----------------------------------------------------------------
    def _on_connected(self, link):
        """（主线程）TCP 连接建立成功后的统一处理。"""
        if not self.alive or self.state not in ("listening", "connecting"):
            link.close()                     # 用户已经取消/窗口已关，丢弃这条连接
            return

        self._close_listener()               # 监听成功接到一个人后就不再监听
        self.link = link
        self.state = "connected"
        self.btn_main.configure(state="disabled")
        self.btn_hangup.configure(state="normal")
        self._set_editable(False)

        addr = self._format_addr(link.peer)
        self._sys(f"已与 {addr} 建立 TCP 连接")
        self._status(f"已连接 {addr}，正在交换昵称……")

        # 双方都主动发 hello，互相知道昵称（TCP 是全双工，同时发不会冲突）
        try:
            link.send({"type": "hello", "nick": self.my_nick})
        except OSError as exc:
            self._sys(f"昵称发送失败：{exc}")
            self._peer_lost(link, "连接刚建立就中断了。", error=True)
            return

        self.msg_entry.focus_set()
        threading.Thread(target=self._recv_loop, args=(link,), daemon=True).start()

    def _recv_loop(self, link):
        """后台线程：不停收消息，收到一条就交给主线程显示。"""
        reason = "对方已断开连接"
        while self.alive and link is self.link:
            try:
                message = link.recv()
            except socket.timeout:
                continue                     # 暂时没数据，继续等
            except OSError as exc:
                reason = f"连接中断（{exc}）"
                break
            if message is None:              # 对方 close 了
                break
            self._ui(self._handle_message, link, message)
        self._ui(self._peer_lost, link, reason)

    def _handle_message(self, link, message):
        """（主线程）处理对方发来的一条消息。"""
        if link is not self.link:
            return
        kind = message.get("type")

        if kind == "hello":
            nick = str(message.get("nick") or "对方").strip() or "对方"
            self.peer_nick = nick[:MAX_NICK_LEN]
            self._sys(f"对方昵称：{self.peer_nick}")
            addr = self._format_addr(link.peer)
            self._status(f"已连接 | 我方：{self.my_nick} | 对方：{self.peer_nick}（{addr}）")

        elif kind == "chat":
            nick = str(message.get("nick") or self.peer_nick or "对方")[:MAX_NICK_LEN]
            text = str(message.get("text") or "")
            if len(text) > MAX_MSG_LEN:       # 防御：对方程序可能不守规矩
                text = text[:MAX_MSG_LEN] + "…"
            self._append(nick, text, "peer")

    # -----------------------------------------------------------------
    #  发送
    # -----------------------------------------------------------------
    def _send(self):
        link = self.link
        if self.state != "connected" or link is None:
            self._status("还没有建立连接，无法发送消息。", error=True)
            return

        text = self.input_var.get().strip()
        if not text:
            self._status("空消息不能发送，请输入内容。", error=True)
            self.msg_entry.focus_set()
            return
        if len(text) > MAX_MSG_LEN:
            self._status(
                f"消息太长（{len(text)} 字），最多 {MAX_MSG_LEN} 字，未发送。", error=True)
            return

        try:
            link.send({"type": "chat", "nick": self.my_nick, "text": text})
        except OSError as exc:
            self._sys(f"发送失败：{exc}")
            self._peer_lost(link, "发送失败：连接可能已断开。", error=True)
            return

        self._append(self.my_nick, text, "me")
        self.input_var.set("")
        self.msg_entry.focus_set()

    def _on_enter(self, _event):
        self._send()
        return "break"                       # 阻止回车在输入框里插入换行

    # -----------------------------------------------------------------
    #  断开 / 回到空闲
    # -----------------------------------------------------------------
    def _hangup(self):
        if self.state == "listening":
            self._stop_listening()
        elif self.state == "connecting":
            self.state = "idle"              # 后台 connect 成功后会被 _on_connected 拒绝
            self._back_to_idle("已取消连接。")
        elif self.state == "connected":
            link, self.link = self.link, None
            if link is not None:
                link.close()
            self._sys("你主动断开了连接")
            self._back_to_idle("已断开连接，可以重新监听或连接。")

    def _peer_lost(self, link, reason, error=True):
        """对方断开 / 连接异常时，把界面恢复成空闲状态。"""
        if link is not self.link:
            return
        self.link = None
        link.close()
        self._sys(reason)
        self._back_to_idle(reason, error=error)

    def _back_to_idle(self, status_text, error=False):
        self.state = "idle"
        self.peer_nick = ""
        self._close_listener()
        self._set_editable(True)
        self._apply_mode_widgets()
        self.btn_hangup.configure(state="disabled")
        self._status(status_text, error=error)

    def _set_editable(self, editable):
        """会话进行中锁住所有设置，避免边聊边改端口/昵称导致状态错乱。"""
        state = "normal" if editable else "disabled"
        self.port_entry.configure(state=state)
        self.nick_entry.configure(state=state)
        self.rb_listen.configure(state=state)
        self.rb_connect.configure(state=state)
        if editable:
            self._apply_mode_widgets()
        else:
            self.ip_entry.configure(state="disabled")

    def _close_listener(self):
        listener, self.listener = self.listener, None
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass

    # -----------------------------------------------------------------
    #  线程 → 主线程 的桥
    # -----------------------------------------------------------------
    def _ui(self, func, *args):
        """后台线程只把“要做什么”放进队列，绝不直接碰 Tk 控件。"""
        if self.alive:
            self._events.put((func, args))

    def _drain_events(self):
        """主线程定时清空事件队列：所有界面刷新都在这里执行。"""
        if not self.alive:
            return
        while True:
            try:
                func, args = self._events.get_nowait()
            except queue.Empty:
                break
            try:
                func(*args)
            except tk.TclError:
                return
            except Exception:                # 单个回调出错不应让整个界面停止刷新
                traceback.print_exc()
        self._drain_job = self.root.after(30, self._drain_events)

    # -----------------------------------------------------------------
    #  关闭窗口
    # -----------------------------------------------------------------
    def _on_close(self):
        self.alive = False
        self.state = "closed"
        if self._drain_job is not None:
            try:
                self.root.after_cancel(self._drain_job)
            except tk.TclError:
                pass
            self._drain_job = None
        self._close_listener()
        if self.link is not None:
            self.link.close()
            self.link = None
        self.root.destroy()


def main():
    root = tk.Tk()
    ChatApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()

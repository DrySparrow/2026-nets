# ui.py
import random
import time
import tkinter as tk
from tkinter import messagebox, ttk
from typing import Dict, Optional

from engine import SnakeNode
from models import GameConfig
from protocol import (
    CREATE_DIALOG_GEOMETRY,
    CREATE_DIALOG_MINSIZE,
    DOWN,
    LEFT,
    MAIN_WINDOW_GEOMETRY,
    MAX_PLAYERS,
    MAX_SNAKE_LEN,
    MAX_SNAKES,
    RIGHT,
    UI_REFRESH_INTERVAL_MS,
    UP,
)

SNAKE_PALETTE = [
    ("#FF6B6B", "#FF9E9E"),
    ("#2EC4B6", "#80ED99"),
    ("#FFB703", "#FFE169"),
    ("#A8DADC", "#E0FBFC"),
]

EAT_WAVE_STEP_MS = 50.0


def _lighten_hex(hex_color: str, factor: float = 0.35) -> str:
    hex_color = hex_color.lstrip("#")
    r = int(hex_color[0:2], 16)
    g = int(hex_color[2:4], 16)
    b = int(hex_color[4:6], 16)
    r = min(255, int(r + (255 - r) * factor))
    g = min(255, int(g + (255 - g) * factor))
    b = min(255, int(b + (255 - b) * factor))
    return f"#{r:02X}{g:02X}{b:02X}"


class SnakeApp:
    """Графический интерфейс сетевой «Змейки»."""

    def __init__(self, root: tk.Tk):
        self.root = root
        self.root.title("Змейка по сети")
        self.root.geometry(MAIN_WINDOW_GEOMETRY)
        self.root.configure(bg="#F6F5F2")

        self.player_name_var = tk.StringVar(value="хачапури")
        self._last_catalog_sig = None
        self._last_board_sig = None
        self._last_roster_sig = None
        self._last_meta_sig = None
        self._last_ping_sig = None
        self._grid_sig = None

        self._prev_state_order: int = -1
        self._prev_scores: Dict[int, int] = {}
        self._prev_snake_lens: Dict[int, int] = {}
        self._eat_anims: Dict[int, float] = {}

        self.node = SnakeNode(self._on_node_event)
        self._build_ui()
        self._bind_controls()
        self._schedule_refresh()

    def _on_node_event(self, _event: str):
        pass

    def _build_ui(self):
        top = tk.Frame(self.root, bg="#FFFFFF", height=48, highlightthickness=1, highlightbackground="#E2E0DA")
        top.pack(fill=tk.X, side=tk.TOP)
        tk.Label(top, text="Змейка по сети", bg="#FFFFFF", fg="#18181B", font=("Segoe UI", 14, "bold")).pack(
            side=tk.LEFT, padx=(16, 12), pady=10
        )
        self.ping_lbl = tk.Label(
            top,
            text="Пинг: —",
            bg="#EFF6FF",
            fg="#1D4ED8",
            font=("Segoe UI", 10, "bold"),
            padx=10,
            pady=3,
        )
        self.ping_lbl.pack(side=tk.LEFT, pady=10)

        self.name_entry = tk.Entry(top, textvariable=self.player_name_var, width=18, font=("Segoe UI", 10))
        self.name_entry.pack(side=tk.RIGHT, padx=(4, 16), pady=10)
        tk.Label(top, text="Ваше имя:", bg="#FFFFFF", fg="#3F3F46", font=("Segoe UI", 10)).pack(
            side=tk.RIGHT, pady=10
        )

        main = tk.Frame(self.root, bg="#F6F5F2")
        main.pack(fill=tk.BOTH, expand=True, padx=12, pady=12)

        left = tk.Frame(main, bg="#FFFFFF", width=290, highlightthickness=1, highlightbackground="#E2E0DA")
        left.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 10))
        left.pack_propagate(False)

        tk.Label(left, text="Доступные игры", bg="#FFFFFF", fg="#18181B", font=("Segoe UI", 12, "bold")).pack(
            anchor="w", padx=14, pady=(12, 4)
        )
        src_row = tk.Frame(left, bg="#FFFFFF")
        src_row.pack(fill=tk.X, padx=14, pady=(0, 8))
        self.mcast_dot = tk.Label(src_row, text="● Локальная сеть", bg="#FFFFFF", fg="#16A34A", font=("Segoe UI", 9))
        self.mcast_dot.pack(side=tk.LEFT)
        self.srv_dot = tk.Label(src_row, text="● Сервер курса", bg="#FFFFFF", fg="#16A34A", font=("Segoe UI", 9))
        self.srv_dot.pack(side=tk.RIGHT)

        self.games_container = tk.Frame(left, bg="#FFFFFF")
        self.games_container.pack(fill=tk.BOTH, expand=True, padx=10)

        bottom_left = tk.Frame(left, bg="#FFFFFF")
        bottom_left.pack(fill=tk.X, side=tk.BOTTOM, padx=12, pady=12)
        tk.Button(
            bottom_left,
            text="+ Создать игру",
            bg="#2563EB",
            fg="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief=tk.FLAT,
            pady=8,
            command=self._open_create_dialog,
        ).pack(fill=tk.X)
        tk.Label(
            bottom_left,
            text="Обновляется автоматически",
            bg="#FFFFFF",
            fg="#71717A",
            font=("Segoe UI", 8),
        ).pack(pady=(6, 0))

        center = tk.Frame(main, bg="#F6F5F2")
        center.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=(0, 10))

        hdr = tk.Frame(center, bg="#F6F5F2")
        hdr.pack(fill=tk.X, pady=(0, 6))
        self.game_title_lbl = tk.Label(
            hdr, text="Выберите или создайте игру", bg="#F6F5F2", fg="#18181B", font=("Segoe UI", 13, "bold")
        )
        self.game_title_lbl.pack(anchor="w")
        self.game_sub_lbl = tk.Label(
            hdr, text="Локальная сеть + сервер курса", bg="#F6F5F2", fg="#52525B", font=("Segoe UI", 9)
        )
        self.game_sub_lbl.pack(anchor="w")

        self.canvas = tk.Canvas(center, bg="#0F172A", highlightthickness=1, highlightbackground="#CBD5E1")
        self.canvas.pack(fill=tk.BOTH, expand=True)

        strip = tk.Frame(center, bg="#FFFFFF", highlightthickness=1, highlightbackground="#E2E0DA")
        strip.pack(fill=tk.X, pady=(8, 0))
        self.status_lbl = tk.Label(
            strip, text="Готов к работе", bg="#FFFFFF", fg="#18181B", font=("Segoe UI", 10, "bold")
        )
        self.status_lbl.pack(anchor="w", padx=12, pady=(6, 2))
        self.helper_lbl = tk.Label(
            strip,
            text="Управление: WASD или стрелки. Наблюдатели могут вернуться при наличии места.",
            bg="#FFFFFF",
            fg="#52525B",
            font=("Segoe UI", 9),
        )
        self.helper_lbl.pack(anchor="w", padx=12, pady=(0, 6))

        right = tk.Frame(main, bg="#FFFFFF", width=350, highlightthickness=1, highlightbackground="#E2E0DA")
        right.pack(side=tk.RIGHT, fill=tk.Y)
        right.pack_propagate(False)

        self.roster_hdr = tk.Label(
            right, text="Участники · 0/6", bg="#FFFFFF", fg="#18181B", font=("Segoe UI", 12, "bold")
        )
        self.roster_hdr.pack(anchor="w", padx=14, pady=(12, 6))

        cols = ("name", "score", "role", "status")
        self.tree = ttk.Treeview(right, columns=cols, show="headings", height=7)
        self.tree.heading("name", text="Имя")
        self.tree.heading("score", text="Очки")
        self.tree.heading("role", text="Роль")
        self.tree.heading("status", text="Статус")
        self.tree.column("name", width=110, anchor="w")
        self.tree.column("score", width=55, anchor="e")
        self.tree.column("role", width=85, anchor="center")
        self.tree.column("status", width=80, anchor="center")
        self.tree.pack(fill=tk.X, padx=10)

        params_box = tk.LabelFrame(
            right, text="Параметры игры", bg="#FFFFFF", fg="#18181B", font=("Segoe UI", 10, "bold"), padx=12, pady=8
        )
        params_box.pack(fill=tk.X, padx=12, pady=12)
        self.p_snakes = tk.Label(params_box, text="Змейки: 0/4", bg="#FFFFFF", fg="#27272A", font=("Segoe UI", 9))
        self.p_snakes.pack(anchor="w")
        self.p_max_len = tk.Label(params_box, text="Макс. длина: 32", bg="#FFFFFF", fg="#27272A", font=("Segoe UI", 9))
        self.p_max_len.pack(anchor="w")
        self.p_food_static = tk.Label(params_box, text="Запас еды: 0", bg="#FFFFFF", fg="#27272A", font=("Segoe UI", 9))
        self.p_food_static.pack(anchor="w")
        self.p_food_target = tk.Label(params_box, text="Цель еды: 0 + 0 = 0", bg="#FFFFFF", fg="#27272A", font=("Segoe UI", 9))
        self.p_food_target.pack(anchor="w")
        self.p_food_actual = tk.Label(params_box, text="Еды на поле: 0", bg="#FFFFFF", fg="#27272A", font=("Segoe UI", 9))
        self.p_food_actual.pack(anchor="w")

        actions = tk.Frame(right, bg="#FFFFFF")
        actions.pack(fill=tk.X, side=tk.BOTTOM, padx=12, pady=12)

        self.btn_toggle_mode = tk.Button(
            actions,
            text="Смотреть / прекратить играть",
            bg="#2563EB",
            fg="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief=tk.FLAT,
            pady=8,
            state=tk.DISABLED,
            command=self.node.toggle_watch_or_play,
        )
        self.btn_toggle_mode.pack(fill=tk.X, pady=(0, 6))

        self.btn_invite_robot = tk.Button(
            actions,
            text="Пригласить робота (сервер курса)",
            bg="#F4F4F5",
            fg="#18181B",
            font=("Segoe UI", 9),
            relief=tk.FLAT,
            pady=6,
            state=tk.DISABLED,
            command=self.node.invite_robot_from_server,
        )
        self.btn_invite_robot.pack(fill=tk.X, pady=(0, 8))

        self.btn_leave = tk.Button(
            actions,
            text="Выйти из игры",
            bg="#FFFFFF",
            fg="#DC2626",
            font=("Segoe UI", 10, "bold"),
            highlightbackground="#FCA5A5",
            highlightthickness=1,
            relief=tk.FLAT,
            pady=7,
            state=tk.DISABLED,
            command=self.node.leave_game,
        )
        self.btn_leave.pack(fill=tk.X)

    def _bind_controls(self):
        self.root.bind("<KeyPress>", self._on_key)

    def _on_key(self, event: tk.Event):
        if isinstance(event.widget, tk.Entry):
            if event.keysym == "Escape":
                self.root.focus_set()
            return

        k = event.keysym.lower()
        if k in ("w", "up"):
            self.node.steer(UP)
        elif k in ("s", "down"):
            self.node.steer(DOWN)
        elif k in ("a", "left"):
            self.node.steer(LEFT)
        elif k in ("d", "right"):
            self.node.steer(RIGHT)

    def _open_create_dialog(self):
        dlg = tk.Toplevel(self.root)
        dlg.title("Создать игру")
        dlg.geometry(CREATE_DIALOG_GEOMETRY)
        dlg.minsize(*CREATE_DIALOG_MINSIZE)
        dlg.transient(self.root)
        dlg.grab_set()
        dlg.focus_force()

        footer = tk.Frame(dlg, pady=12, padx=16, bg="#FFFFFF")
        footer.pack(side=tk.BOTTOM, fill=tk.X)
        body = tk.Frame(dlg, padx=16, pady=10, bg="#FFFFFF")
        body.pack(side=tk.TOP, fill=tk.BOTH, expand=True)

        def add_field(label_text: str, default_val: str) -> tk.Entry:
            tk.Label(body, text=label_text, font=("Segoe UI", 9), bg="#FFFFFF", fg="#18181B", anchor="w").pack(
                fill=tk.X, pady=(6, 2)
            )
            ent = tk.Entry(body, font=("Segoe UI", 10))
            ent.insert(0, default_val)
            ent.pack(fill=tk.X)
            return ent

        e_game = add_field("Имя игры (до 32 байт UTF-8):", f"Игра-{random.randint(100, 999)}")
        e_w = add_field("Ширина поля (10..100):", "20")
        e_h = add_field("Высота поля (10..100):", "15")
        e_f = add_field("Запас еды (0..10):", "2")
        e_d = add_field("Интервал между ходами, мс (100..3000):", "300")
        e_max_len = add_field("Макс. длина змейки (2..32):", "32")

        on_srv_var = tk.BooleanVar(value=False)

        def toggle_server_fields():
            st = tk.DISABLED if on_srv_var.get() else tk.NORMAL
            for ent in (e_w, e_h, e_f, e_d, e_max_len):
                ent.config(state=st)

        tk.Checkbutton(
            body,
            text="Создать на сервере курса",
            variable=on_srv_var,
            font=("Segoe UI", 9),
            bg="#FFFFFF",
            fg="#18181B",
            anchor="w",
            command=toggle_server_fields,
        ).pack(fill=tk.X, pady=(10, 0))

        def submit():
            try:
                cfg = GameConfig(
                    width=int(e_w.get().strip()),
                    height=int(e_h.get().strip()),
                    food_static=int(e_f.get().strip()),
                    state_delay_ms=int(e_d.get().strip()),
                    max_snake_len=int(e_max_len.get().strip()),
                )
            except ValueError:
                messagebox.showwarning("Ошибка ввода", "Введите целые числа для параметров.", parent=dlg)
                return
            gname = e_game.get().strip()
            pname = self.player_name_var.get().strip()
            dlg.destroy()
            self.node.create_game(gname, pname, cfg, on_course_server=on_srv_var.get())

        tk.Button(
            footer,
            text="Создать",
            bg="#2563EB",
            fg="#FFFFFF",
            activebackground="#1D4ED8",
            activeforeground="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief=tk.FLAT,
            pady=9,
            command=submit,
        ).pack(fill=tk.X)

        dlg.bind("<Return>", lambda _e: submit())
        dlg.bind("<Escape>", lambda _e: dlg.destroy())
        e_game.focus_set()

    def _schedule_refresh(self):
        self._refresh_ui()
        self.root.after(UI_REFRESH_INTERVAL_MS if not self._eat_anims else 25, self._schedule_refresh)

    def _update_eat_animations(self, snap: dict, now: float):
        if not snap["in_session"]:
            self._prev_state_order = -1
            self._prev_scores.clear()
            self._prev_snake_lens.clear()
            self._eat_anims.clear()
            return

        scores = {p.player_id: p.score for p in snap["players"]}
        lens = {pid: len(cells) for pid, (cells, _hdir) in snap["snakes"].items()}
        state_order = snap["state_order"]

        if state_order != self._prev_state_order and self._prev_state_order != -1:
            for pid, (cells, _hdir) in snap["snakes"].items():
                if not cells:
                    continue
                prev_score = self._prev_scores.get(pid)
                prev_len = self._prev_snake_lens.get(pid)
                ate_by_score = prev_score is not None and scores.get(pid, prev_score) > prev_score
                ate_by_len = prev_len is not None and len(cells) > prev_len
                if ate_by_score or ate_by_len:
                    self._eat_anims[pid] = now

        self._prev_state_order = state_order
        self._prev_scores = scores
        self._prev_snake_lens = lens

    def _active_wave_index(self, pid: int, cells_len: int, now: float) -> Optional[int]:
        start = self._eat_anims.get(pid)
        if start is None or cells_len <= 0:
            return None
        elapsed_ms = (now - start) * 1000.0
        idx = int(elapsed_ms // EAT_WAVE_STEP_MS)
        if idx >= cells_len:
            del self._eat_anims[pid]
            return None
        return idx

    def _format_top_left_ping(self, snap: dict) -> str:
        if not snap["in_session"]:
            return "Пинг: —"
        if snap["my_role"] == "MASTER":
            return "Пинг: — (MASTER)"

        ping_map = snap.get("player_ping_ms", {})
        master_ids = [p.player_id for p in snap["players"] if p.role == "MASTER" and p.player_id != snap["my_id"]]
        for mid in master_ids:
            if mid in ping_map:
                return f"Пинг: {round(ping_map[mid])} мс"

        other_pings = [round(v) for pid, v in ping_map.items() if pid != snap["my_id"]]
        if other_pings:
            return f"Пинг: {other_pings[0]} мс"
        return "Пинг: …"

    def _refresh_ui(self):
        now = time.monotonic()
        snap = self.node.snapshot_for_ui()
        self._update_eat_animations(snap, now)

        self.mcast_dot.config(fg="#16A34A" if snap["mcast_ok"] else "#A1A1AA")
        self.srv_dot.config(fg="#16A34A" if snap["server_ok"] else "#A1A1AA")

        ping_text = self._format_top_left_ping(snap)
        ping_sig = (ping_text, snap["my_role"] == "MASTER" or not snap["in_session"])
        if ping_sig != self._last_ping_sig:
            self._last_ping_sig = ping_sig
            self.ping_lbl.config(
                text=ping_text,
                bg="#F4F4F5" if (not snap["in_session"] or snap["my_role"] == "MASTER") else "#EFF6FF",
                fg="#52525B" if (not snap["in_session"] or snap["my_role"] == "MASTER") else "#1D4ED8",
            )

        kills_map = snap.get("player_kills", {})
        players = snap["players"]
        roster_sig = tuple(
            (
                p.player_id,
                p.name,
                p.score,
                kills_map.get(p.player_id, getattr(p, "kills", 0)),
                p.role,
                p.status,
                p.player_id == snap["my_id"],
            )
            for p in players
        )
        if roster_sig != self._last_roster_sig:
            self._last_roster_sig = roster_sig
            self.roster_hdr.config(text=f"Участники · {len(players)}/{MAX_PLAYERS}")
            existing = list(self.tree.get_children())
            for i, p in enumerate(players):
                kills = kills_map.get(p.player_id, getattr(p, "kills", 0))
                label_name = f"{p.name} (вы)" if p.player_id == snap["my_id"] else p.name
                st_text = "Играет" if p.status == "PLAYING" else "Смотрит"
                score_with_kills = f"{p.score} (⚔ {kills})"
                vals = (label_name, score_with_kills, p.role, st_text)
                if i < len(existing):
                    self.tree.item(existing[i], values=vals)
                else:
                    self.tree.insert("", tk.END, values=vals)
            for item in existing[len(players):]:
                self.tree.delete(item)

        pname = self.player_name_var.get().strip() or "Игрок"
        catalog_sig = tuple(
            (
                e.game_name,
                e.master_endpoint,
                e.source,
                e.players_count,
                e.snakes_count,
                e.can_join,
                snap["in_session"] and snap["game_name"] == e.game_name,
                pname,
            )
            for e in snap["catalog"]
        )
        if catalog_sig != self._last_catalog_sig:
            self._last_catalog_sig = catalog_sig
            for w in self.games_container.winfo_children():
                w.destroy()

            for entry in snap["catalog"]:
                is_current = snap["in_session"] and snap["game_name"] == entry.game_name
                card = tk.Frame(
                    self.games_container,
                    bg="#EFF6FF" if is_current else "#FAFAFA",
                    highlightthickness=1,
                    highlightbackground="#2563EB" if is_current else "#E4E4E7",
                    padx=8,
                    pady=6,
                )
                card.pack(fill=tk.X, pady=4)
                tk.Label(
                    card,
                    text=f"{entry.game_name} · {entry.source}",
                    bg=card["bg"],
                    fg="#18181B",
                    font=("Segoe UI", 9, "bold"),
                ).pack(anchor="w")
                tk.Label(
                    card,
                    text=f"{entry.players_count}/{MAX_PLAYERS} участников · {entry.snakes_count}/{MAX_SNAKES} змейки",
                    bg=card["bg"],
                    fg="#52525B",
                    font=("Segoe UI", 8),
                ).pack(anchor="w")

                if is_current:
                    tk.Label(card, text="Текущая игра", bg="#2563EB", fg="#FFFFFF", font=("Segoe UI", 8, "bold")).pack(
                        anchor="w", pady=(3, 0)
                    )
                else:
                    btn_row = tk.Frame(card, bg=card["bg"])
                    btn_row.pack(fill=tk.X, pady=(4, 0))
                    can_play = entry.can_join and (entry.players_count < MAX_PLAYERS) and (
                                entry.snakes_count < MAX_SNAKES)
                    can_view = entry.players_count < MAX_PLAYERS
                    tk.Button(
                        btn_row,
                        text="Играть",
                        font=("Segoe UI", 8),
                        state=tk.NORMAL if can_play else tk.DISABLED,
                        command=lambda e=entry: self.node.join_game(e, pname, "PLAYING"),
                    ).pack(side=tk.LEFT, padx=(0, 4))
                    tk.Button(
                        btn_row,
                        text="Смотреть",
                        font=("Segoe UI", 8),
                        state=tk.NORMAL if can_view else tk.DISABLED,
                        command=lambda e=entry: self.node.join_game(e, pname, "VIEWING"),
                    ).pack(side=tk.LEFT)

        cfg = snap["config"]
        kills_sig = tuple(sorted(kills_map.items()))
        meta_sig = (
            snap["in_session"],
            kills_sig,
            snap["game_name"],
            snap["my_role"],
            snap["my_status"],
            snap["status_banner"],
            len(snap["snakes"]),
            len(snap["food"]),
            tuple(sorted(cfg.items())) if cfg else None,
        )
        if meta_sig != self._last_meta_sig:
            self._last_meta_sig = meta_sig
            if snap["in_session"] and cfg:
                self.game_title_lbl.config(text=snap["game_name"])
                self.game_sub_lbl.config(text=f"Поле {cfg['width']}×{cfg['height']} · Ход {cfg['state_delay_ms']} мс")
                snakes_cnt = len(snap["snakes"])
                f_static = cfg["food_static"]
                f_target = f_static + snakes_cnt
                f_actual = len(snap["food"])
                self.p_snakes.config(text=f"Змейки: {snakes_cnt}/{MAX_SNAKES}")
                self.p_max_len.config(text=f"Макс. длина: {cfg.get('max_snake_len', MAX_SNAKE_LEN)}")
                self.p_food_static.config(text=f"Запас еды: {f_static}")
                self.p_food_target.config(text=f"Цель еды: {f_static} + {snakes_cnt} = {f_target}")
                self.p_food_actual.config(text=f"Еды на поле: {f_actual}")
            else:
                self.game_title_lbl.config(text="Выберите или создайте игру")
                self.game_sub_lbl.config(text="Локальная сеть + сервер курса")

            self.status_lbl.config(text=snap["status_banner"])
            in_sess = snap["in_session"]
            self.btn_leave.config(state=tk.NORMAL if in_sess else tk.DISABLED)
            self.btn_invite_robot.config(state=tk.NORMAL if (in_sess and snap["my_role"] == "MASTER") else tk.DISABLED)
            if in_sess:
                self.btn_toggle_mode.config(
                    state=tk.NORMAL,
                    text="Смотреть / прекратить играть" if snap["my_status"] == "PLAYING" else "Вернуться в игру",
                )
            else:
                self.btn_toggle_mode.config(state=tk.DISABLED, text="Смотреть / прекратить играть")

        self._draw_board(snap, now)

    def _draw_board(self, snap: dict, now: float):
        cfg = snap["config"]
        cw = max(1, self.canvas.winfo_width())
        ch = max(1, self.canvas.winfo_height())

        active_waves: Dict[int, Optional[int]] = {}
        if cfg:
            for pid, (cells, _hdir) in snap["snakes"].items():
                active_waves[pid] = self._active_wave_index(pid, len(cells), now)

        board_sig = (
            snap["in_session"],
            tuple(sorted(cfg.items())) if cfg else None,
            snap["state_order"],
            tuple(sorted((pid, tuple(cells), hdir) for pid, (cells, hdir) in snap["snakes"].items())),
            tuple(sorted(snap["food"])),
            tuple(sorted(active_waves.items())),
            cw,
            ch,
        )
        if board_sig == self._last_board_sig:
            return
        self._last_board_sig = board_sig

        if not cfg:
            self.canvas.delete("all")
            self._grid_sig = None
            return

        w_cells, h_cells = cfg["width"], cfg["height"]
        cell = max(4, min(cw // w_cells, ch // h_cells))
        ox = (cw - cell * w_cells) // 2
        oy = (ch - cell * h_cells) // 2
        grid_sig = (w_cells, h_cells, cell, ox, oy)

        if grid_sig != self._grid_sig:
            self._grid_sig = grid_sig
            self.canvas.delete("grid")
            for x in range(w_cells + 1):
                px = ox + x * cell
                self.canvas.create_line(px, oy, px, oy + h_cells * cell, fill="#1E293B", tags="grid")
            for y in range(h_cells + 1):
                py = oy + y * cell
                self.canvas.create_line(ox, py, ox + w_cells * cell, py, fill="#1E293B", tags="grid")

        self.canvas.delete("entity")
        for fx, fy in snap["food"]:
            self.canvas.create_oval(
                ox + fx * cell + cell * 0.25,
                oy + fy * cell + cell * 0.25,
                ox + (fx + 1) * cell - cell * 0.25,
                oy + (fy + 1) * cell - cell * 0.25,
                fill="#F43F5E",
                outline="",
                tags="entity",
            )

        for idx, (pid, (cells, _hdir)) in enumerate(snap["snakes"].items()):
            body_col, head_col = SNAKE_PALETTE[idx % len(SNAKE_PALETTE)]
            wave_idx = active_waves.get(pid)
            for c_idx, (sx, sy) in enumerate(cells):
                base_col = head_col if c_idx == 0 else body_col
                fill_col = _lighten_hex(base_col, 0.35) if wave_idx == c_idx else base_col
                self.canvas.create_rectangle(
                    ox + sx * cell + 1,
                    oy + sy * cell + 1,
                    ox + (sx + 1) * cell - 1,
                    oy + (sy + 1) * cell - 1,
                    fill=fill_col,
                    outline="",
                    tags="entity",
                )

    def on_close(self):
        if getattr(self, "_refresh_after_id", None) is not None:
            try:
                self.root.after_cancel(self._refresh_after_id)
            except tk.TclError:
                pass
            self._refresh_after_id = None
        self.node.leave_game()
        self.node.close()
        self.root.destroy()


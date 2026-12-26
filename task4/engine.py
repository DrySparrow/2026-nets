import random
import socket
import struct
import threading
import time
from tkinter import messagebox
from typing import Dict, List, Optional, Set, Tuple

from models import (
    GameCatalogEntry,
    GameConfig,
    PeerDedupState,
    PendingRequest,
    PlayerInfo,
    SnakeInfo,
)
from protocol import (
    ANNOUNCE_INTERVAL_S,
    BROADCAST_IP,
    COURSE_SERVER_HOST,
    COURSE_SERVER_PORT,
    DEAD_PEER_TIMEOUT_S,
    DEDUP_WINDOW_SIZE,
    DIR_DELTA,
    DISCOVER_CATALOG_S,
    DISCOVER_CONFIG_S,
    DOWN,
    FAILOVER_JOIN_S,
    GAME_EXPIRE_S,
    INT32_MAX,
    JOIN_TIMEOUT_S,
    LEFT,
    MAX_ERROR_MSG_BYTES,
    MAX_GAME_NAME_BYTES,
    MAX_PENDING_PER_PEER,
    MAX_PLAYER_NAME_BYTES,
    MAX_PLAYERS,
    MAX_SNAKES,
    MULTICAST_GROUP,
    MULTICAST_PORT,
    OPPOSITE_DIR,
    PING_INTERVAL_S,
    RETRY_INTERVAL_S,
    RIGHT,
    STATE_PUBLISH_INTERVAL_S,
    UP,
    ProtocolCodec,
)


class SnakeNode:
    """Сетевой и игровой узел: клиент, MASTER и DEPUTY."""

    def __init__(self, ui_callback):
        self.ui_callback = ui_callback
        self.lock = threading.RLock()
        self.running = True
        self.player_kills: Dict[int, int] = {}

        self.game_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.game_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            self.game_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            self.game_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        except OSError:
            pass
        self.game_sock.bind(("0.0.0.0", 0))
        for opt, size in ((socket.SO_RCVBUF, 1048576), (socket.SO_SNDBUF, 1048576)):
            try:
                self.game_sock.setsockopt(socket.SOL_SOCKET, opt, size)
            except OSError:
                pass
        self.game_sock.settimeout(0.02)

        self.mcast_sock = self._create_multicast_socket()

        self.catalog: Dict[Tuple[str, str, int], GameCatalogEntry] = {}
        self.server_ip: Optional[str] = None
        self._dns_in_flight = False
        self._last_dns_try = 0.0
        self.last_mcast_rx: float = 0.0
        self.last_server_rx: float = 0.0
        self.last_catalog_discover: float = 0.0

        self.in_session = False
        self.game_name: str = ""
        self.my_name: str = ""
        self.my_id: Optional[int] = None
        self.my_role: str = "NORMAL"
        self.my_status: str = "VIEWING"
        self.config: Optional[GameConfig] = None

        self.state_order: int = 0
        self.next_player_id: int = 1
        self.players: Dict[int, PlayerInfo] = {}
        self.snakes: Dict[int, SnakeInfo] = {}
        self.food: Set[Tuple[int, int]] = set()

        self.desired_dir: Optional[int] = None
        self.turn_steer_locked: bool = False
        self.last_steer_seq_applied: Dict[int, int] = {}
        self.last_status_seq_applied: Dict[int, int] = {}
        self.last_turn_time: float = time.monotonic()
        self.last_state_publish_time: float = 0.0
        self._state_dirty: bool = False

        self.next_msg_seq: int = 0
        self.pending_out: Dict[Tuple[str, int, int], PendingRequest] = {}
        self.dedup_by_peer: Dict[Tuple[str, int], PeerDedupState] = {}
        self.last_tx_to_peer: Dict[Tuple[str, int], float] = {}
        self.last_ping_tx_to_peer: Dict[Tuple[str, int], float] = {}
        self.last_rx_from_peer: Dict[Tuple[str, int], float] = {}
        self.ping_sent_at: Dict[Tuple[str, int, int], Tuple[float, Optional[int]]] = {}
        self.ping_consecutive_timeouts: Dict[Tuple[str, int], int] = {}
        self.ping_unsupported_peers: Set[Tuple[str, int]] = set()
        self.player_ping_ms: Dict[int, float] = {}

        self.awaiting_config_since: Optional[float] = None
        self.last_config_discover: float = 0.0
        self.buffered_states: Dict[int, dict] = {}
        self.failover_search_since: Optional[float] = None

        self.status_banner: str = "Готов к работе"
        self.last_error: str = ""

        self._trigger_dns_async()

        self.rx_thread = threading.Thread(target=self._rx_loop, daemon=True)
        self.net_thread = threading.Thread(target=self._net_loop, daemon=True)
        self.game_thread = threading.Thread(target=self._game_loop, daemon=True)
        self.rx_thread.start()
        self.net_thread.start()
        self.game_thread.start()

    def _trigger_dns_async(self):
        now = time.monotonic()
        with self.lock:
            if self._dns_in_flight or (now - self._last_dns_try) < 10.0:
                return
            self._dns_in_flight = True
            self._last_dns_try = now

        def _worker():
            ip = ProtocolCodec.resolve_ipv4(COURSE_SERVER_HOST)
            with self.lock:
                if ip:
                    self.server_ip = ip
                self._dns_in_flight = False

        threading.Thread(target=_worker, daemon=True).start()

    def _create_multicast_socket(self) -> socket.socket:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        for level, opt, val in (
            (socket.SOL_SOCKET, socket.SO_REUSEADDR, 1),
            (socket.SOL_SOCKET, socket.SO_BROADCAST, 1),
        ):
            try:
                s.setsockopt(level, opt, val)
            except OSError:
                pass
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        try:
            s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        except OSError:
            pass
        try:
            s.bind(("", MULTICAST_PORT))
        except OSError:
            s.bind(("0.0.0.0", MULTICAST_PORT))
        s.settimeout(0.02)

        for iface_ip in self._get_ipv4_interfaces():
            try:
                mreq = struct.pack("4s4s", socket.inet_aton(MULTICAST_GROUP), socket.inet_aton(iface_ip))
                s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
            except OSError:
                pass
        return s

    @staticmethod
    def _get_ipv4_interfaces() -> List[str]:
        ips = ["0.0.0.0", "127.0.0.1"]
        try:
            for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
                ip = info[4][0]
                if ProtocolCodec.is_valid_ipv4(ip) and ip not in ips:
                    ips.append(ip)
        except OSError:
            pass
        return ips

    def _alloc_seq(self) -> Optional[int]:
        if self.next_msg_seq >= INT32_MAX:
            return None
        seq = self.next_msg_seq
        self.next_msg_seq += 1
        return seq

    def _report_error(self, text: str):
        encoded = text.encode("utf-8")[:MAX_ERROR_MSG_BYTES].decode("utf-8", errors="ignore")
        self.last_error = encoded
        self.status_banner = f"Ошибка: {encoded}"

    def _reset_session_locked(self, reason: str = ""):
        self.in_session = False
        self.game_name = ""
        self.my_id = None
        self.my_role = "NORMAL"
        self.my_status = "VIEWING"
        self.config = None
        self.state_order = 0
        self.next_player_id = 1
        self.players.clear()
        self.snakes.clear()
        self.food.clear()
        self.desired_dir = None
        self.turn_steer_locked = False
        self.last_steer_seq_applied.clear()
        self.last_status_seq_applied.clear()
        self.pending_out.clear()
        self.dedup_by_peer.clear()
        self.last_tx_to_peer.clear()
        self.last_ping_tx_to_peer.clear()
        self.last_rx_from_peer.clear()
        self.ping_sent_at.clear()
        self.ping_consecutive_timeouts.clear()
        self.ping_unsupported_peers.clear()
        self.player_ping_ms.clear()
        self.player_kills.clear()
        self.awaiting_config_since = None
        self.buffered_states.clear()
        self.failover_search_since = None
        self._state_dirty = False
        if reason:
            self.status_banner = reason

    def create_game(self, game_name: str, player_name: str, cfg: GameConfig, on_course_server: bool = False):
        if ProtocolCodec.utf8_len(game_name) == 0 or ProtocolCodec.utf8_len(game_name) > MAX_GAME_NAME_BYTES:
            messagebox.showwarning("Проверка параметров", "Имя игры должно быть от 1 до 32 байт UTF-8.")
            return
        if ProtocolCodec.utf8_len(player_name) == 0 or ProtocolCodec.utf8_len(player_name) > MAX_PLAYER_NAME_BYTES:
            messagebox.showwarning("Проверка параметров", "Имя игрока должно быть от 1 до 24 байт UTF-8.")
            return

        now = time.monotonic()
        with self.lock:
            self._reset_session_locked()
            self.in_session = True
            self.game_name = game_name
            self.my_name = player_name

            if on_course_server:
                self._trigger_dns_async()
                srv_ip = self.server_ip
                if not srv_ip:
                    self._reset_session_locked()
                    self._report_error("DNS сервера курса ещё не разрешён, попробуйте ещё раз")
                    return

                self.config = None
                self.my_role = "NORMAL"
                self.my_status = "PLAYING"
                self.awaiting_config_since = now
                self.last_config_discover = now

                seq = self._alloc_seq()
                if seq is None:
                    self._reset_session_locked()
                    self._report_error("Исчерпан счётчик сообщений")
                    return

                msg = {
                    "type": "join",
                    "msg_seq": seq,
                    "game_name": game_name,
                    "player_name": player_name,
                    "requested_status": "PLAYING",
                }
                self._queue_unicast_locked((srv_ip, COURSE_SERVER_PORT), msg, "join", now)
                self._send_unicast_now_locked((srv_ip, COURSE_SERVER_PORT), {"type": "discover"})
                self.status_banner = f"Создание игры «{game_name}» на сервере курса..."
                return

            if not cfg.is_valid():
                self._reset_session_locked()
                messagebox.showwarning("Проверка параметров", "Недопустимые параметры игры.")
                return

            self.config = cfg
            self.my_id = 1
            self.next_player_id = 2
            self.my_role = "MASTER"
            self.my_status = "PLAYING"
            self.state_order = 0
            _, local_port = self.game_sock.getsockname()
            self.players[1] = PlayerInfo(
                player_id=1,
                name=player_name,
                ip="127.0.0.1",
                port=local_port,
                role="MASTER",
                status="PLAYING",
                score=0,
                last_seen=now,
            )
            self._spawn_snake_locked(1)
            self._replenish_food_locked()
            self.last_turn_time = now
            self.status_banner = f"Игра «{game_name}» создана (MASTER)"
            self._mark_state_dirty_locked(increment_order=True)

    def join_game(self, entry: GameCatalogEntry, player_name: str, requested_status: str):
        if ProtocolCodec.utf8_len(player_name) == 0 or ProtocolCodec.utf8_len(player_name) > MAX_PLAYER_NAME_BYTES:
            messagebox.showwarning("Проверка параметров", "Имя игрока должно быть от 1 до 24 байт UTF-8.")
            return
        now = time.monotonic()
        with self.lock:
            self._reset_session_locked()
            self.in_session = True
            self.game_name = entry.game_name
            self.my_name = player_name
            self.my_role = "NORMAL"
            self.my_status = requested_status
            if entry.config and entry.config.is_valid():
                self.config = GameConfig(
                    entry.config.width,
                    entry.config.height,
                    entry.config.food_static,
                    entry.config.state_delay_ms,
                    entry.config.max_snake_len,
                )
            else:
                self.awaiting_config_since = now
                self.last_config_discover = now
                self._send_unicast_now_locked(entry.master_endpoint, {"type": "discover"})

            seq = self._alloc_seq()
            if seq is None:
                self._reset_session_locked()
                self._report_error("Исчерпан счётчик сообщений")
                return
            msg = {
                "type": "join",
                "msg_seq": seq,
                "game_name": entry.game_name,
                "player_name": player_name,
                "requested_status": requested_status,
            }
            self._queue_unicast_locked(entry.master_endpoint, msg, "join", now)
            self.status_banner = f"Подключение к «{entry.game_name}» как {requested_status}..."

    def toggle_watch_or_play(self):
        now = time.monotonic()
        with self.lock:
            if not self.in_session or self.my_id is None:
                return
            player = self.players.get(self.my_id)
            current_status = player.status if player else self.my_status
            target_status = "VIEWING" if current_status == "PLAYING" else "PLAYING"

            if self.my_role == "MASTER":
                ok, err = self._apply_status_change_locked(self.my_id, target_status, now)
                if ok:
                    self.my_status = target_status
                    self.desired_dir = None
                    self.turn_steer_locked = False
                    self.status_banner = "Вы вернулись в игру" if target_status == "PLAYING" else "Режим наблюдателя"
                elif err:
                    self._report_error(err)
                return

            master_ep = self._find_master_endpoint_locked()
            if not master_ep:
                return
            seq = self._alloc_seq()
            if seq is None:
                self._report_error("Исчерпан счётчик сообщений")
                return

            for k in [k for k, v in self.pending_out.items() if v.kind == "status" and v.endpoint == master_ep]:
                del self.pending_out[k]

            msg = {
                "type": "status_change",
                "msg_seq": seq,
                "game_name": self.game_name,
                "sender_id": self.my_id,
                "receiver_id": self._master_id_locked(),
                "status": target_status,
            }
            self._queue_unicast_locked(master_ep, msg, "status", now)
            self.status_banner = f"Запрос смены статуса на {target_status}..."

    def steer(self, direction: int):
        now = time.monotonic()
        with self.lock:
            if not self.in_session or self.my_status != "PLAYING" or self.my_id is None:
                return
            snake = self.snakes.get(self.my_id)
            if not snake or not snake.cells or not self.config:
                return

            if len(snake.cells) >= 2:
                hx, hy = snake.cells[0]
                nx, ny = snake.cells[1]
                dx, dy = DIR_DELTA[direction]
                tx, ty = ProtocolCodec.norm_coord(hx + dx, hy + dy, self.config.width, self.config.height)
                if (tx, ty) == (nx, ny):
                    return

            if self.turn_steer_locked and self.desired_dir == direction:
                return

            self.desired_dir = direction
            self.turn_steer_locked = True

            if self.my_role == "MASTER":
                snake.head_direction = direction
                return

            master_ep = self._find_master_endpoint_locked()
            if not master_ep:
                return
            seq = self._alloc_seq()
            if seq is None:
                return

            for k in [k for k, v in self.pending_out.items() if v.kind == "steer" and v.endpoint == master_ep]:
                del self.pending_out[k]

            msg = {
                "type": "steer",
                "msg_seq": seq,
                "game_name": self.game_name,
                "sender_id": self.my_id,
                "receiver_id": self._master_id_locked(),
                "direction": direction,
            }
            self._queue_unicast_locked(master_ep, msg, "steer", now)

    def leave_game(self):
        now = time.monotonic()
        with self.lock:
            if not self.in_session:
                return
            if self.my_role == "MASTER":
                deputy = self._find_deputy_locked()
                if deputy:
                    next_order = self.state_order + 1
                    st_msg = self._build_state_msg_locked(next_order, receiver_id=gdeputy.player_id)
                    st_seq = self._alloc_seq()
                    if st_seq is not None:
                        st_msg["msg_seq"] = st_seq
                        self._send_unicast_now_locked(deputy.endpoint(), st_msg)

                    rc_seq = self._alloc_seq()
                    if rc_seq is not None:
                        rc_msg = {
                            "type": "role_change",
                            "msg_seq": rc_seq,
                            "game_name": self.game_name,
                            "sender_id": self.my_id,
                            "receiver_id": deputy.player_id,
                            "sender_role": "NORMAL",
                            "receiver_role": "MASTER",
                            "state_order": next_order,
                        }
                        self._send_unicast_now_locked(deputy.endpoint(), rc_msg)
                self._reset_session_locked("Вы вышли из игры")
                return

            master_ep = self._find_master_endpoint_locked()
            if master_ep and self.my_id is not None:
                seq = self._alloc_seq()
                if seq is not None:
                    msg = {
                        "type": "leave",
                        "msg_seq": seq,
                        "game_name": self.game_name,
                        "sender_id": self.my_id,
                        "receiver_id": self._master_id_locked(),
                    }
                    self._send_unicast_now_locked(master_ep, msg)
            self._reset_session_locked("Вы вышли из игры")

    def invite_robot_from_server(self):
        now = time.monotonic()
        with self.lock:
            if not self.in_session or self.my_role != "MASTER" or not self.config:
                return
            srv_ip = self.server_ip
            if not srv_ip:
                self._trigger_dns_async()
                self._report_error("Адрес сервера курса ещё не разрешён")
                return
            ann = self._build_announcement_locked(now, omit_self_endpoint=False)
            self._send_unicast_now_locked((srv_ip, COURSE_SERVER_PORT), ann)
            self.status_banner = "Приглашение робота отправлено серверу курса"

    def _same_local_endpoint(self, player: PlayerInfo, addr: Tuple[str, int]) -> bool:
        if player.endpoint() == addr:
            return True
        if player.port == addr[1] and (player.ip == "127.0.0.1" or addr[0] == "127.0.0.1"):
            return True
        return False

    def _find_player_id_by_addr_locked(self, addr: Tuple[str, int]) -> Optional[int]:
        for pid, p in self.players.items():
            if self._same_local_endpoint(p, addr):
                return pid
        return None

    def _send_unicast_now_locked(self, ep: Tuple[str, int], msg: dict) -> bool:
        is_ping = msg.get("type") == "ping" and isinstance(msg.get("msg_seq"), int)
        if is_ping and self.my_role != "MASTER" and ep in self.ping_unsupported_peers:
            return False

        raw = ProtocolCodec.serialize_msg(msg)
        if raw is None:
            if self.in_session:
                self._report_error("Превышен размер пакета 1200 байт")
                self._reset_session_locked("Сессия завершена из-за размера пакета")
            return False

        sent_at = time.monotonic()
        target_pid = None
        ping_key = None
        if is_ping:
            target_pid = self._find_player_id_by_addr_locked(ep)
            if target_pid is None and self.my_role != "MASTER":
                target_pid = self._master_id_locked()
            ping_key = (ep[0], ep[1], msg["msg_seq"])

        try:
            self.game_sock.sendto(raw, ep)
        except OSError:
            return False

        self.last_tx_to_peer[ep] = sent_at
        if ping_key is not None:
            cutoff = sent_at - 3.0
            self.ping_sent_at = {k: v for k, v in self.ping_sent_at.items() if v[0] >= cutoff}
            self.ping_sent_at[ping_key] = (sent_at, target_pid)
        return True

    def _queue_unicast_locked(self, ep: Tuple[str, int], msg: dict, kind: str, now: float):
        if kind in ("state", "steer"):
            for k in [k for k, v in self.pending_out.items() if v.kind == kind and v.endpoint == ep]:
                del self.pending_out[k]

        seq = msg["msg_seq"]
        peer_pending = [k for k, v in self.pending_out.items() if v.endpoint == ep]
        if len(peer_pending) >= MAX_PENDING_PER_PEER:
            if kind in ("steer", "state"):
                del self.pending_out[peer_pending[0]]
            else:
                return
        req = PendingRequest(seq, ep, msg, kind, now)
        self.pending_out[(ep[0], ep[1], seq)] = req
        self._send_unicast_now_locked(ep, msg)
        req.last_sent_at = now

    def _send_ack_locked(
        self,
        ep: Tuple[str, int],
        game_name: str,
        msg_seq: int,
        sender_id: Optional[int] = None,
        receiver_id: Optional[int] = None,
    ):
        ack = {"type": "ack", "msg_seq": msg_seq, "game_name": game_name}
        if sender_id is not None:
            ack["sender_id"] = sender_id
        if receiver_id is not None:
            ack["receiver_id"] = receiver_id
        self._send_unicast_now_locked(ep, ack)

    def _check_and_record_dedup_locked(self, ep: Tuple[str, int], msg_seq: int) -> Tuple[str, Optional[dict]]:
        st = self.dedup_by_peer.get(ep)
        if st is None:
            st = PeerDedupState()
            self.dedup_by_peer[ep] = st
        if msg_seq in st.responses:
            return ("duplicate", st.responses[msg_seq])
        if st.highest_h is not None:
            low = max(0, st.highest_h - (DEDUP_WINDOW_SIZE - 1))
            if msg_seq < low:
                return ("stale", None)
        return ("new", None)

    def _save_dedup_response_locked(self, ep: Tuple[str, int], msg_seq: int, resp: dict):
        st = self.dedup_by_peer.setdefault(ep, PeerDedupState())
        st.responses[msg_seq] = resp
        if st.highest_h is None or msg_seq > st.highest_h:
            st.highest_h = msg_seq
        low = max(0, st.highest_h - (DEDUP_WINDOW_SIZE - 1))
        for k in [k for k in st.responses if k < low]:
            del st.responses[k]

    def _rx_loop(self):
        while self.running:
            got_any = False
            try:
                data, addr = self.mcast_sock.recvfrom(2048)
                got_any = True
                msg = ProtocolCodec.parse_msg(data)
                if msg and self.running:
                    with self.lock:
                        if not self.running:
                            break
                        self.last_mcast_rx = time.monotonic()
                        self._handle_packet_locked(msg, addr, from_multicast=True)
            except (socket.timeout, OSError, ValueError):
                if not self.running:
                    break

            try:
                data, addr = self.game_sock.recvfrom(2048)
                got_any = True
                msg = ProtocolCodec.parse_msg(data)
                if msg and self.running:
                    with self.lock:
                        if not self.running:
                            break
                        if self.server_ip and addr[0] == self.server_ip and addr[1] == COURSE_SERVER_PORT:
                            self.last_server_rx = time.monotonic()
                        self._handle_packet_locked(msg, addr, from_multicast=False)
            except (socket.timeout, OSError, ValueError):
                if not self.running:
                    break

            if not got_any:
                time.sleep(0.003)

    def _handle_packet_locked(self, msg: dict, addr: Tuple[str, int], from_multicast: bool):
        now = time.monotonic()
        mtype = msg.get("type")
        if not isinstance(mtype, str):
            return

        if mtype == "discover":
            if self.in_session and self.my_role == "MASTER" and self.config:
                ann = self._build_announcement_locked(now, omit_self_endpoint=False)
                self._send_unicast_now_locked(addr, ann)
            return

        if mtype == "announcement":
            is_course_server = bool(
                self.server_ip and addr[0] == self.server_ip and addr[1] == COURSE_SERVER_PORT
            )
            source = "Сервер курса" if (is_course_server and not from_multicast) else "Локальная сеть"
            self._process_announcement_locked(msg, addr, source, now)
            return

        gname = msg.get("game_name")
        if not isinstance(gname, str) or not gname or ProtocolCodec.utf8_len(gname) > MAX_GAME_NAME_BYTES:
            return
        if not self.in_session or gname != self.game_name:
            return

        master_id = self._master_id_locked()
        master_player = self.players.get(master_id) if master_id is not None else None

        if mtype in ("state", "ping") and self.my_role != "MASTER":
            if master_player and master_player.player_id != self.my_id:
                if not self._same_local_endpoint(master_player, addr):
                    if (
                        mtype == "state"
                        and isinstance(msg.get("state_order"), int)
                        and msg["state_order"] > self.state_order
                    ):
                        master_player.ip = addr[0]
                        master_player.port = addr[1]
                    else:
                        return
                else:
                    master_player.port = addr[1]

        self.last_rx_from_peer[addr] = now
        self.ping_unsupported_peers.discard(addr)
        self.ping_consecutive_timeouts.pop(addr, None)
        if master_player and self._same_local_endpoint(master_player, addr):
            self.last_rx_from_peer[master_player.endpoint()] = now
            self.ping_unsupported_peers.discard(master_player.endpoint())
            self.ping_consecutive_timeouts.pop(master_player.endpoint(), None)

        msg_seq = msg.get("msg_seq")
        if not isinstance(msg_seq, int) or msg_seq < 0:
            return

        if mtype == "ack":
            cutoff = now - 3.0
            self.ping_sent_at = {k: v for k, v in self.ping_sent_at.items() if v[0] >= cutoff}

            matched_key = None
            for k in list(self.ping_sent_at.keys()):
                if k[2] == msg_seq and (k[0] == addr[0] or k[1] == addr[1]):
                    matched_key = k
                    break
            if matched_key is None:
                for k in list(self.ping_sent_at.keys()):
                    if k[2] == msg_seq:
                        matched_key = k
                        break

            if matched_key is not None:
                sent_at, target_pid = self.ping_sent_at.pop(matched_key)
                peer_ep = (matched_key[0], matched_key[1])
                self.ping_consecutive_timeouts.pop(peer_ep, None)
                self.ping_unsupported_peers.discard(peer_ep)
                self.ping_unsupported_peers.discard(addr)

                rtt_ms = max(0.0, (now - sent_at) * 1000.0)
                pid = target_pid
                if pid is None:
                    pid = self._find_player_id_by_addr_locked(addr)
                if pid is None and isinstance(msg.get("sender_id"), int) and msg["sender_id"] != self.my_id:
                    pid = msg["sender_id"]
                if pid is None and self.my_role != "MASTER":
                    pid = self._master_id_locked()
                if pid is not None and pid != self.my_id:
                    prev = self.player_ping_ms.get(pid)
                    self.player_ping_ms[pid] = rtt_ms if prev is None else (prev * 0.7 + rtt_ms * 0.3)

            for k in [
                k for k in self.pending_out if k[2] == msg_seq and (k[0] == addr[0] or k[1] == addr[1])
            ]:
                req = self.pending_out.pop(k, None)
                if req and req.kind == "join":
                    if isinstance(msg.get("receiver_id"), int):
                        self.my_id = msg["receiver_id"]
                    if self.config is not None:
                        self.awaiting_config_since = None
                        self._flush_buffered_states_locked(now)
            return

        needs_reply = mtype in (
            "join",
            "steer",
            "status_change",
            "leave",
            "state",
            "role_change",
            "error",
            "ping",
        )
        if needs_reply:
            status_dup, cached = self._check_and_record_dedup_locked(addr, msg_seq)
            if status_dup == "stale":
                return
            if status_dup == "duplicate" and cached is not None:
                if cached.get("kind") == "error":
                    self._send_unicast_now_locked(addr, cached["payload"])
                else:
                    self._send_ack_locked(
                        addr,
                        self.game_name,
                        msg_seq,
                        sender_id=self.my_id,
                        receiver_id=msg.get("sender_id"),
                    )
                return

        if mtype == "ping":
            self._send_ack_locked(
                addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=msg.get("sender_id")
            )
            return

        if mtype == "error":
            self._send_ack_locked(
                addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=msg.get("sender_id")
            )
            err_text = str(msg.get("error_message", "Ошибка удалённого узла"))
            req_seq = msg.get("request_seq")
            if isinstance(req_seq, int):
                for k in [k for k in self.pending_out if k[2] == req_seq]:
                    pending = self.pending_out.pop(k, None)
                    if pending and pending.kind == "join":
                        self._reset_session_locked()
                        self._report_error(err_text)
                        return
            self._report_error(err_text)
            return

        if mtype == "join":
            if self.my_role != "MASTER":
                return
            self._handle_join_locked(msg, addr, msg_seq, now)
            return

        if mtype == "steer":
            if self.my_role != "MASTER":
                return
            sender_id = msg.get("sender_id")
            direction = msg.get("direction")
            player = self.players.get(sender_id) if isinstance(sender_id, int) else None
            if (
                player
                and self._same_local_endpoint(player, addr)
                and player.status == "PLAYING"
                and direction in OPPOSITE_DIR
            ):
                player.port = addr[1]
                player.last_seen = now
                if msg_seq >= self.last_steer_seq_applied.get(sender_id, -1):
                    snake = self.snakes.get(sender_id)
                    if snake and self.config and len(snake.cells) >= 2:
                        hx, hy = snake.cells[0]
                        nx, ny = snake.cells[1]
                        dx, dy = DIR_DELTA[direction]
                        tx, ty = ProtocolCodec.norm_coord(
                            hx + dx, hy + dy, self.config.width, self.config.height
                        )
                        if (tx, ty) != (nx, ny):
                            snake.head_direction = direction
                            self.last_steer_seq_applied[sender_id] = msg_seq
            self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=sender_id)
            self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})
            return

        if mtype == "status_change":
            if self.my_role != "MASTER":
                return
            sender_id = msg.get("sender_id")
            new_status = msg.get("status")
            player = self.players.get(sender_id) if isinstance(sender_id, int) else None
            if player and self._same_local_endpoint(player, addr) and new_status in ("PLAYING", "VIEWING"):
                player.port = addr[1]
                if msg_seq > self.last_status_seq_applied.get(sender_id, -1):
                    self.last_status_seq_applied[sender_id] = msg_seq
                    ok, err = self._apply_status_change_locked(sender_id, new_status, now)
                    if not ok:
                        err_seq = self._alloc_seq()
                        if err_seq is not None:
                            err_msg = {
                                "type": "error",
                                "msg_seq": err_seq,
                                "game_name": self.game_name,
                                "request_seq": msg_seq,
                                "error_message": err,
                            }
                            self._queue_unicast_locked(addr, err_msg, "error", now)
                            self._save_dedup_response_locked(
                                addr, msg_seq, {"kind": "error", "payload": err_msg}
                            )
                        return
            self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=sender_id)
            self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})
            return

        if mtype == "leave":
            if self.my_role != "MASTER":
                return
            sender_id = msg.get("sender_id")
            if isinstance(sender_id, int) and sender_id in self.players:
                p = self.players[sender_id]
                if self._same_local_endpoint(p, addr):
                    self._remove_player_locked(sender_id, now)
                    self._mark_state_dirty_locked(increment_order=True)
            self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=sender_id)
            self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})
            return

        if mtype == "role_change":
            self._handle_role_change_locked(msg, addr, msg_seq, now)
            return

        if mtype == "state":
            self._handle_state_locked(msg, addr, msg_seq, now)
            return

    @staticmethod
    def _normalize_catalog_ip(ip: str, local_ips: Set[str]) -> str:
        if ip.startswith("127.") or ip in local_ips:
            return "127.0.0.1"
        return ip

    @staticmethod
    def _is_valid_config_dict(raw_cfg: Any) -> bool:
        if not isinstance(raw_cfg, dict):
            return False
        required = ("width", "height", "food_static", "state_delay_ms")
        if not all(k in raw_cfg and isinstance(raw_cfg[k], int) for k in required):
            return False
        cfg = GameConfig.from_dict(raw_cfg)
        return bool(cfg and cfg.is_valid())

    def _process_announcement_locked(self, msg: dict, addr: Tuple[str, int], source: str, now: float):
        games = msg.get("games")
        if not isinstance(games, list):
            return

        local_ips = set(self._get_ipv4_interfaces())

        for g in games:
            if not isinstance(g, dict):
                continue
            gname = g.get("game_name")
            if not isinstance(gname, str) or not gname or ProtocolCodec.utf8_len(gname) > MAX_GAME_NAME_BYTES:
                continue
            raw_cfg = g.get("config", {})
            cfg = GameConfig.from_dict(raw_cfg) if self._is_valid_config_dict(raw_cfg) else None
            players_raw = g.get("players", [])
            master_ep = addr
            if source != "Сервер курса" and isinstance(players_raw, list):
                for p in players_raw:
                    if isinstance(p, dict) and p.get("role") == "MASTER":
                        ip = p.get("ip")
                        port = p.get("port")
                        if (
                                isinstance(ip, str)
                                and ProtocolCodec.is_valid_ipv4(ip)
                                and isinstance(port, int)
                                and 1 <= port <= 65535
                        ):
                            master_ep = (ip, port)
                        break

            players_count = (
                len(players_raw) if isinstance(players_raw, list) else int(g.get("players_count", 0))
            )
            snakes_count = int(g.get("snakes_count", 0))
            can_join = bool(g.get("can_join", players_count < MAX_PLAYERS and snakes_count < MAX_SNAKES))

            norm_ip = self._normalize_catalog_ip(master_ep[0], local_ips)
            norm_ep = (norm_ip, master_ep[1])

            for old_key in [
                k
                for k in self.catalog
                if k[0] == gname
                   and k[2] == norm_ep[1]
                   and self._normalize_catalog_ip(k[1], local_ips) == norm_ip
                   and k != (gname, norm_ep[0], norm_ep[1])
            ]:
                del self.catalog[old_key]

            key = (gname, norm_ep[0], norm_ep[1])
            prev_entry = self.catalog.get(key)
            effective_cfg = cfg or (prev_entry.config if prev_entry else None)
            self.catalog[key] = GameCatalogEntry(
                game_name=gname,
                master_endpoint=master_ep,
                source=source,
                config=effective_cfg,
                players_count=players_count,
                snakes_count=snakes_count,
                can_join=can_join,
                updated_at=now,
            )

            if self.in_session and gname == self.game_name and effective_cfg:
                if self.config is None:
                    self.config = GameConfig(
                        effective_cfg.width,
                        effective_cfg.height,
                        effective_cfg.food_static,
                        effective_cfg.state_delay_ms,
                        effective_cfg.max_snake_len,
                    )
                    self.awaiting_config_since = None
                    self._flush_buffered_states_locked(now)
                elif self.my_role != "MASTER":
                    # Синхронизируем размеры поля и тайминги, сохраняя локальный max_snake_len если он не пришёл в анонсе
                    self.config.width = effective_cfg.width
                    self.config.height = effective_cfg.height
                    self.config.food_static = effective_cfg.food_static
                    self.config.state_delay_ms = effective_cfg.state_delay_ms

            if self.in_session and self.failover_search_since is not None and gname == self.game_name:
                self.failover_search_since = None
                if effective_cfg:
                    self.config = GameConfig(
                        effective_cfg.width,
                        effective_cfg.height,
                        effective_cfg.food_static,
                        effective_cfg.state_delay_ms,
                        effective_cfg.max_snake_len,
                    )
                seq = self._alloc_seq()
                if seq is not None:
                    jmsg = {
                        "type": "join",
                        "msg_seq": seq,
                        "game_name": self.game_name,
                        "player_name": self.my_name,
                        "requested_status": self.my_status,
                    }
                    self._queue_unicast_locked(master_ep, jmsg, "join", now)

    def _handle_state_locked(self, msg: dict, addr: Tuple[str, int], msg_seq: int, now: float):
        s_order = msg.get("state_order")
        if not isinstance(s_order, int) or s_order < 0:
            return
        self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=msg.get("sender_id"))
        self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})

        if self.config is None:
            raw_cfg = msg.get("config")
            if self._is_valid_config_dict(raw_cfg):
                cfg = GameConfig.from_dict(raw_cfg)
                if cfg:
                    self.config = cfg
                    self.awaiting_config_since = None
                    self._apply_state_snapshot_locked(msg, addr, now)
                    self._flush_buffered_states_locked(now)
                    return

            best = max(self.buffered_states.keys()) if self.buffered_states else -1
            if s_order > best:
                self.buffered_states = {s_order: msg}
            return

        self._apply_state_snapshot_locked(msg, addr, now)

    def _apply_state_snapshot_locked(self, msg: dict, sender_addr: Tuple[str, int], now: float):
        s_order = msg.get("state_order", 0)
        if not isinstance(s_order, int) or s_order < 0:
            return
        sender_is_new_master = any(
            p.role == "MASTER" and p.player_id != self.my_id and self._same_local_endpoint(p, sender_addr)
            for p in self.players.values()
        )
        if self.state_order > 0 and (
                s_order < self.state_order or (s_order == self.state_order and not sender_is_new_master)
        ):
            return

        raw_cfg = msg.get("config")
        if self.config is None:
            if self._is_valid_config_dict(raw_cfg):
                cfg = GameConfig.from_dict(raw_cfg)
                if cfg:
                    self.config = cfg
        elif self.my_role != "MASTER" and self._is_valid_config_dict(raw_cfg):
            cfg = GameConfig.from_dict(raw_cfg)
            if cfg:
                self.config.width = cfg.width
                self.config.height = cfg.height
                self.config.food_static = cfg.food_static
                self.config.state_delay_ms = cfg.state_delay_ms

        if not self.config:
            return
        cfg = self.config

        self.state_order = s_order
        self.turn_steer_locked = False
        self.desired_dir = None

        nxt_id = msg.get("next_player_id")
        if isinstance(nxt_id, int) and nxt_id > self.next_player_id:
            self.next_player_id = nxt_id

        new_players: Dict[int, PlayerInfo] = {}
        for p in msg.get("players", []):
            if not isinstance(p, dict):
                continue
            pid = p.get("id")
            pname = p.get("name")
            role = p.get("role", "NORMAL")
            status = p.get("status", "VIEWING")
            score = p.get("score", 0)
            ip = p.get("ip")
            port = p.get("port")
            if not isinstance(ip, str) or not ProtocolCodec.is_valid_ipv4(ip):
                ip = sender_addr[0]
            if not isinstance(port, int) or not (1 <= port <= 65535):
                port = sender_addr[1]
            if role == "MASTER" and pid != self.my_id:
                ip = sender_addr[0]
                if sender_addr[1] > 0:
                    port = sender_addr[1]
            if isinstance(pid, int) and isinstance(pname, str):
                prev = self.players.get(pid)
                last_seen = prev.last_seen if prev else now
                kills = prev.kills if prev else self.player_kills.get(pid, 0)
                new_players[pid] = PlayerInfo(
                    pid, pname, ip, port, role, status, int(score), kills, last_seen
                )

        self.players = new_players
        self.player_kills = {pid: p.kills for pid, p in self.players.items()}
        self.player_ping_ms = {pid: rtt for pid, rtt in self.player_ping_ms.items() if pid in self.players}
        if self.my_id is not None and self.my_id in self.players:
            me = self.players[self.my_id]
            self.my_role = me.role
            self.my_status = me.status

        new_snakes: Dict[int, SnakeInfo] = {}
        for s in msg.get("snakes", []):
            if not isinstance(s, dict):
                continue
            pid = s.get("player_id")
            hdir = s.get("head_direction", RIGHT)
            pts_raw = s.get("points", [])
            if isinstance(pid, int) and pid in self.players and isinstance(pts_raw, list):
                pts = [(int(x[0]), int(x[1])) for x in pts_raw if isinstance(x, (list, tuple)) and len(x) == 2]
                cells = ProtocolCodec.decode_snake_cells(pts, cfg.width, cfg.height)
                if cells:
                    new_snakes[pid] = SnakeInfo(pid, cells, int(hdir))
        self.snakes = new_snakes

        new_food: Set[Tuple[int, int]] = set()
        for f in msg.get("food", []):
            if isinstance(f, (list, tuple)) and len(f) == 2:
                fx, fy = ProtocolCodec.norm_coord(int(f[0]), int(f[1]), cfg.width, cfg.height)
                new_food.add((fx, fy))
        self.food = new_food

    def _handle_join_locked(self, msg: dict, addr: Tuple[str, int], msg_seq: int, now: float):
        pname = msg.get("player_name")
        req_status = msg.get("requested_status", "PLAYING")
        if (
            not isinstance(pname, str)
            or ProtocolCodec.utf8_len(pname) == 0
            or ProtocolCodec.utf8_len(pname) > MAX_PLAYER_NAME_BYTES
        ):
            self._send_join_error_locked(addr, msg_seq, "Некорректное имя игрока", now)
            return
        if req_status not in ("PLAYING", "VIEWING"):
            self._send_join_error_locked(addr, msg_seq, "Некорректный статус", now)
            return

        for p in self.players.values():
            if self._same_local_endpoint(p, addr):
                p.port = addr[1]
                p.last_seen = now
                self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=p.player_id)
                self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})
                self._mark_state_dirty_locked(increment_order=False)
                return

        if len(self.players) >= MAX_PLAYERS:
            self._send_join_error_locked(addr, msg_seq, "Достигнут лимит участников (6)", now)
            return
        if self.next_player_id >= INT32_MAX:
            self._send_join_error_locked(addr, msg_seq, "Исчерпан диапазон ID", now)
            return
        if req_status == "PLAYING" and (len(self.snakes) >= MAX_SNAKES or not self._can_spawn_snake_locked()):
            self._send_join_error_locked(addr, msg_seq, "Нет места для новой змейки", now)
            return

        new_id = self.next_player_id
        self.next_player_id += 1
        self.players[new_id] = PlayerInfo(
            player_id=new_id,
            name=pname,
            ip=addr[0],
            port=addr[1],
            role="NORMAL",
            status=req_status,
            score=0,
            last_seen=now,
        )
        self.last_rx_from_peer[addr] = now

        if req_status == "PLAYING":
            self._spawn_snake_locked(new_id)

        self._ensure_deputy_locked(now)
        self._replenish_food_locked()

        self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=new_id)
        self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})
        self._mark_state_dirty_locked(increment_order=True)

    def _send_join_error_locked(self, addr: Tuple[str, int], req_seq: int, err_text: str, now: float):
        err_seq = self._alloc_seq()
        if err_seq is None:
            return
        err_msg = {
            "type": "error",
            "msg_seq": err_seq,
            "game_name": self.game_name,
            "request_seq": req_seq,
            "error_message": err_text,
        }
        self._queue_unicast_locked(addr, err_msg, "error", now)
        self._save_dedup_response_locked(addr, req_seq, {"kind": "error", "payload": err_msg})

    def _handle_role_change_locked(self, msg: dict, addr: Tuple[str, int], msg_seq: int, now: float):
        sender_role = msg.get("sender_role")
        receiver_role = msg.get("receiver_role")
        if sender_role is None and receiver_role is None:
            return
        s_order = msg.get("state_order", 0)
        if not isinstance(s_order, int) or s_order < 0:
            return

        if s_order >= self.state_order:
            if receiver_role == "MASTER" and self.my_id is not None:
                self.my_role = "MASTER"
                if self.my_id in self.players:
                    self.players[self.my_id].role = "MASTER"
                for pid, p in list(self.players.items()):
                    if pid != self.my_id and p.role == "MASTER":
                        self._remove_player_locked(pid, now)
                self._ensure_deputy_locked(now)
                self._replenish_food_locked()
                self.state_order = max(self.state_order + 1, s_order)
                self._mark_state_dirty_locked(increment_order=False)
            elif receiver_role == "DEPUTY" and self.my_id is not None:
                self.my_role = "DEPUTY"
                if self.my_id in self.players:
                    self.players[self.my_id].role = "DEPUTY"

        self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=msg.get("sender_id"))
        self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})

    def _handle_state_locked(self, msg: dict, addr: Tuple[str, int], msg_seq: int, now: float):
        s_order = msg.get("state_order")
        if not isinstance(s_order, int) or s_order < 0:
            return
        self._send_ack_locked(addr, self.game_name, msg_seq, sender_id=self.my_id, receiver_id=msg.get("sender_id"))
        self._save_dedup_response_locked(addr, msg_seq, {"kind": "ack"})

        if self.config is None:
            raw_cfg = msg.get("config")
            if self._is_valid_config_dict(raw_cfg):
                cfg = GameConfig.from_dict(raw_cfg)
                if cfg:
                    self.config = cfg
                    self.awaiting_config_since = None
                    self._apply_state_snapshot_locked(msg, addr, now)
                    self._flush_buffered_states_locked(now)
                    return

            best = max(self.buffered_states.keys()) if self.buffered_states else -1
            if s_order > best:
                self.buffered_states = {s_order: msg}
            return

        self._apply_state_snapshot_locked(msg, addr, now)

    def _flush_buffered_states_locked(self, now: float):
        if not self.config or not self.buffered_states:
            return
        best_order = max(self.buffered_states.keys())
        msg = self.buffered_states[best_order]
        self.buffered_states.clear()
        master_ep = self._find_master_endpoint_locked() or ("127.0.0.1", 0)
        self._apply_state_snapshot_locked(msg, master_ep, now)

    def _apply_state_snapshot_locked(self, msg: dict, sender_addr: Tuple[str, int], now: float):
        s_order = msg.get("state_order", 0)
        if not isinstance(s_order, int) or s_order < 0:
            return
        sender_is_new_master = any(
            p.role == "MASTER" and p.player_id != self.my_id and self._same_local_endpoint(p, sender_addr)
            for p in self.players.values()
        )
        if self.state_order > 0 and (
            s_order < self.state_order or (s_order == self.state_order and not sender_is_new_master)
        ):
            return

        raw_cfg = msg.get("config")
        if self.config is None:
            if self._is_valid_config_dict(raw_cfg):
                cfg = GameConfig.from_dict(raw_cfg)
                if cfg:
                    self.config = cfg
        elif self.my_role != "MASTER" and self._is_valid_config_dict(raw_cfg):
            cfg = GameConfig.from_dict(raw_cfg)
            if cfg:
                self.config.width = cfg.width
                self.config.height = cfg.height
                self.config.food_static = cfg.food_static
                self.config.state_delay_ms = cfg.state_delay_ms

        if not self.config:
            return
        cfg = self.config

        self.state_order = s_order
        self.turn_steer_locked = False
        self.desired_dir = None

        nxt_id = msg.get("next_player_id")
        if isinstance(nxt_id, int) and nxt_id > self.next_player_id:
            self.next_player_id = nxt_id

        new_players: Dict[int, PlayerInfo] = {}
        for p in msg.get("players", []):
            if not isinstance(p, dict):
                continue
            pid = p.get("id")
            pname = p.get("name")
            role = p.get("role", "NORMAL")
            status = p.get("status", "VIEWING")
            score = p.get("score", 0)
            ip = p.get("ip")
            port = p.get("port")
            if not isinstance(ip, str) or not ProtocolCodec.is_valid_ipv4(ip):
                ip = sender_addr[0]
            if not isinstance(port, int) or not (1 <= port <= 65535):
                port = sender_addr[1]
            if role == "MASTER" and pid != self.my_id:
                ip = sender_addr[0]
                if sender_addr[1] > 0:
                    port = sender_addr[1]
            if isinstance(pid, int) and isinstance(pname, str):
                prev = self.players.get(pid)
                last_seen = prev.last_seen if prev else now
                kills = prev.kills if prev else self.player_kills.get(pid, 0)
                new_players[pid] = PlayerInfo(
                    pid, pname, ip, port, role, status, int(score), kills, last_seen
                )

        self.players = new_players
        self.player_kills = {pid: p.kills for pid, p in self.players.items()}
        self.player_ping_ms = {pid: rtt for pid, rtt in self.player_ping_ms.items() if pid in self.players}
        if self.my_id is not None and self.my_id in self.players:
            me = self.players[self.my_id]
            self.my_role = me.role
            self.my_status = me.status

        new_snakes: Dict[int, SnakeInfo] = {}
        for s in msg.get("snakes", []):
            if not isinstance(s, dict):
                continue
            pid = s.get("player_id")
            hdir = s.get("head_direction", RIGHT)
            pts_raw = s.get("points", [])
            if isinstance(pid, int) and pid in self.players and isinstance(pts_raw, list):
                pts = [(int(x[0]), int(x[1])) for x in pts_raw if isinstance(x, (list, tuple)) and len(x) == 2]
                cells = ProtocolCodec.decode_snake_cells(pts, cfg.width, cfg.height)
                if cells:
                    new_snakes[pid] = SnakeInfo(pid, cells, int(hdir))
        self.snakes = new_snakes

        new_food: Set[Tuple[int, int]] = set()
        for f in msg.get("food", []):
            if isinstance(f, (list, tuple)) and len(f) == 2:
                fx, fy = ProtocolCodec.norm_coord(int(f[0]), int(f[1]), cfg.width, cfg.height)
                new_food.add((fx, fy))
        self.food = new_food

    def _occupied_by_snakes_locked(self) -> Set[Tuple[int, int]]:
        occ: Set[Tuple[int, int]] = set()
        for sn in self.snakes.values():
            occ.update(sn.cells)
        return occ

    def _can_spawn_snake_locked(self) -> bool:
        if not self.config:
            return False
        w, h = self.config.width, self.config.height
        occ = self._occupied_by_snakes_locked()
        for cy in range(h):
            for cx in range(w):
                if self._try_place_at_center_locked(cx, cy, w, h, occ, pick_random=False) is not None:
                    return True
        return False

    def _try_place_at_center_locked(
        self, cx: int, cy: int, w: int, h: int, occ: Set[Tuple[int, int]], pick_random: bool
    ) -> Optional[List[Tuple[int, int]]]:
        for dy in range(-2, 3):
            for dx in range(-2, 3):
                nx, ny = ProtocolCodec.norm_coord(cx + dx, cy + dy, w, h)
                if (nx, ny) in occ:
                    return None
        head = ProtocolCodec.norm_coord(cx, cy, w, h)
        if head in self.food:
            return None

        neighbors = [
            ProtocolCodec.norm_coord(cx, cy - 1, w, h),
            ProtocolCodec.norm_coord(cx, cy + 1, w, h),
            ProtocolCodec.norm_coord(cx - 1, cy, w, h),
            ProtocolCodec.norm_coord(cx + 1, cy, w, h),
        ]
        if pick_random:
            random.shuffle(neighbors)
        for tail in neighbors:
            if tail not in self.food and tail != head:
                return [head, tail]
        return None

    def _spawn_snake_locked(self, player_id: int) -> bool:
        if not self.config or len(self.snakes) >= MAX_SNAKES:
            return False
        w, h = self.config.width, self.config.height
        occ = self._occupied_by_snakes_locked()
        coords = [(x, y) for y in range(h) for x in range(w)]
        random.shuffle(coords)
        for cx, cy in coords:
            placed = self._try_place_at_center_locked(cx, cy, w, h, occ, pick_random=True)
            if placed:
                hx, hy = placed[0]
                tx, ty = placed[1]
                if tx == ProtocolCodec.norm_coord(hx + 1, hy, w, h)[0] and ty == hy:
                    hdir = LEFT
                elif tx == ProtocolCodec.norm_coord(hx - 1, hy, w, h)[0] and ty == hy:
                    hdir = RIGHT
                elif ty == ProtocolCodec.norm_coord(hx, hy + 1, w, h)[1] and tx == hx:
                    hdir = UP
                else:
                    hdir = DOWN
                self.snakes[player_id] = SnakeInfo(player_id, placed, hdir)
                return True
        return False

    def _replenish_food_locked(self):
        if not self.config:
            return
        target = self.config.food_static + len(self.snakes)
        if len(self.food) >= target:
            return
        occ = self._occupied_by_snakes_locked()
        free_cells = [
            (x, y)
            for y in range(self.config.height)
            for x in range(self.config.width)
            if (x, y) not in occ and (x, y) not in self.food
        ]
        random.shuffle(free_cells)
        for cell in free_cells[: target - len(self.food)]:
            self.food.add(cell)

    def _apply_status_change_locked(self, player_id: int, new_status: str, now: float) -> Tuple[bool, str]:
        p = self.players.get(player_id)
        if not p:
            return False, "Участник не найден"
        if p.status == new_status:
            self._mark_state_dirty_locked(increment_order=False)
            return True, ""
        if new_status == "VIEWING":
            p.status = "VIEWING"
            self.snakes.pop(player_id, None)
            self._replenish_food_locked()
            self._mark_state_dirty_locked(increment_order=True)
            return True, ""
        if player_id in self.snakes:
            p.status = "PLAYING"
            self._mark_state_dirty_locked(increment_order=False)
            return True, ""
        if len(self.snakes) >= MAX_SNAKES or not self._can_spawn_snake_locked():
            return False, "Нет места для возвращения в игру"
        if self._spawn_snake_locked(player_id):
            p.status = "PLAYING"
            self._replenish_food_locked()
            self._mark_state_dirty_locked(increment_order=True)
            return True, ""
        return False, "Не удалось разместить змейку"

    def _remove_player_locked(self, player_id: int, now: float):
        p = self.players.pop(player_id, None)
        self.snakes.pop(player_id, None)
        self.player_ping_ms.pop(player_id, None)
        self.player_kills.pop(player_id, None)
        if p and p.role == "DEPUTY":
            self._ensure_deputy_locked(now)
        self._replenish_food_locked()

    def _ensure_deputy_locked(self, now: float):
        if any(p.role == "DEPUTY" and p.player_id != self.my_id for p in self.players.values()):
            return
        candidates = [p for p in self.players.values() if p.player_id != self.my_id and p.role == "NORMAL"]
        if not candidates:
            return
        chosen = candidates[0]
        chosen.role = "DEPUTY"
        seq = self._alloc_seq()
        if seq is not None:
            rc = {
                "type": "role_change",
                "msg_seq": seq,
                "game_name": self.game_name,
                "sender_id": self.my_id,
                "receiver_id": chosen.player_id,
                "sender_role": "MASTER",
                "receiver_role": "DEPUTY",
                "state_order": self.state_order,
            }
            self._queue_unicast_locked(chosen.endpoint(), rc, "role", now)

    def _step_turn_locked(self, now: float):
        if not self.config or not self.snakes:
            self._replenish_food_locked()
            self._mark_state_dirty_locked(increment_order=True)
            return

        w, h = self.config.width, self.config.height

        if self.my_id in self.snakes and self.desired_dir in OPPOSITE_DIR:
            sn = self.snakes[self.my_id]
            if len(sn.cells) >= 2:
                hx, hy = sn.cells[0]
                nx, ny = sn.cells[1]
                dx, dy = DIR_DELTA[self.desired_dir]
                if ProtocolCodec.norm_coord(hx + dx, hy + dy, w, h) != (nx, ny):
                    sn.head_direction = self.desired_dir

        new_heads: Dict[int, Tuple[int, int]] = {}
        ate_food: Dict[int, bool] = {}
        for pid, sn in self.snakes.items():
            dx, dy = DIR_DELTA.get(sn.head_direction, (1, 0))
            hx, hy = sn.cells[0]
            nh = ProtocolCodec.norm_coord(hx + dx, hy + dy, w, h)
            new_heads[pid] = nh
            food_here = nh in self.food
            ate_food[pid] = food_here
            if food_here:
                p = self.players.get(pid)
                if p:
                    p.score = min(INT32_MAX, p.score + 1)

        for pid, ate in ate_food.items():
            if ate:
                self.food.discard(new_heads[pid])

        proposed_cells: Dict[int, List[Tuple[int, int]]] = {}
        for pid, sn in self.snakes.items():
            if ate_food[pid] and len(sn.cells) < self.config.max_snake_len:
                proposed_cells[pid] = [new_heads[pid]] + sn.cells
            else:
                proposed_cells[pid] = [new_heads[pid]] + sn.cells[:-1]

        dead_ids: Set[int] = set()
        kill_credits: Dict[int, int] = {}
        heads_by_cell: Dict[Tuple[int, int], List[int]] = {}
        for pid, nh in new_heads.items():
            heads_by_cell.setdefault(nh, []).append(pid)

        for _cell, pids in heads_by_cell.items():
            if len(pids) > 1:
                dead_ids.update(pids)

        for pid, nh in new_heads.items():
            for other_pid, cells in proposed_cells.items():
                if pid == other_pid:
                    if nh in cells[1:]:
                        dead_ids.add(pid)
                elif nh in cells:
                    dead_ids.add(pid)
                    if nh != new_heads.get(other_pid):
                        other_p = self.players.get(other_pid)
                        if other_p:
                            other_p.score = min(INT32_MAX, other_p.score + 1)
                        kill_credits[other_pid] = kill_credits.get(other_pid, 0) + 1
        for killer_id, delta in kill_credits.items():
            if killer_id in dead_ids:
                continue
            killer_p = self.players.get(killer_id)
            if killer_p:
                killer_p.kills = min(INT32_MAX, killer_p.kills + delta)
            self.player_kills[killer_id] = min(
                INT32_MAX, self.player_kills.get(killer_id, 0) + delta
            )

        for pid in dead_ids:
            self.snakes.pop(pid, None)
            if pid in self.players:
                self.players[pid].status = "VIEWING"
        for pid, cells in proposed_cells.items():
            if pid not in dead_ids and pid in self.snakes:
                self.snakes[pid].cells = cells

        self.turn_steer_locked = False
        self.desired_dir = None

        self._replenish_food_locked()
        self._mark_state_dirty_locked(increment_order=True)

    def _mark_state_dirty_locked(self, increment_order: bool = True):
        if increment_order:
            self.state_order += 1
        self._state_dirty = True

    def _build_state_msg_locked(self, order: int, receiver_id: Optional[int] = None) -> dict:
        players_list = [p.to_dict(omit_endpoint=(p.player_id == self.my_id)) for p in self.players.values()]
        w = self.config.width if self.config else 20
        h = self.config.height if self.config else 15
        snakes_list = [
            {
                "player_id": sn.player_id,
                "head_direction": sn.head_direction,
                "points": ProtocolCodec.encode_snake_cells(sn.cells, w, h),
            }
            for sn in self.snakes.values()
        ]
        msg = {
            "type": "state",
            "game_name": self.game_name,
            "state_order": order,
            "next_player_id": self.next_player_id,
            "config": self.config.to_dict() if self.config else {},
            "players": players_list,
            "snakes": snakes_list,
            "food": [[x, y] for x, y in sorted(self.food)],
        }
        if self.my_id is not None:
            msg["sender_id"] = self.my_id
        if receiver_id is not None:
            msg["receiver_id"] = receiver_id
        return msg

    def _publish_state_locked(self, now: float):
        for pid, p in list(self.players.items()):
            if pid == self.my_id:
                continue
            ep = p.endpoint()
            seq = self._alloc_seq()
            if seq is None:
                continue
            msg = self._build_state_msg_locked(self.state_order, receiver_id=pid)
            msg["msg_seq"] = seq
            self._queue_unicast_locked(ep, msg, "state", now)
        self.last_state_publish_time = now
        self._state_dirty = False

    def _build_announcement_locked(
            self,
            now: float,
            omit_self_endpoint: bool = True,
            receiver_id: Optional[int] = None,
    ) -> dict:
        players_list = [
            p.to_dict(omit_endpoint=(omit_self_endpoint and p.player_id == self.my_id))
            for p in self.players.values()
        ]
        can_join = (len(self.players) < MAX_PLAYERS) and (len(self.snakes) < MAX_SNAKES)
        ann = {
            "type": "announcement",
            "game_name": self.game_name,
            "games": [
                {
                    "game_name": self.game_name,
                    "config": self.config.to_dict() if self.config else {},
                    "players": players_list,
                    "players_count": len(self.players),
                    "snakes_count": len(self.snakes),
                    "can_join": can_join,
                }
            ],
        }
        if self.my_id is not None:
            ann["sender_id"] = self.my_id
        if receiver_id is not None:
            ann["receiver_id"] = receiver_id
        return ann

    def _publish_state_locked(self, now: float):
        base_msg = self._build_state_msg_locked(self.state_order)
        for pid, p in list(self.players.items()):
            if pid == self.my_id:
                continue
            ep = p.endpoint()
            seq = self._alloc_seq()
            if seq is None:
                continue
            msg = dict(base_msg)
            msg["msg_seq"] = seq
            msg["receiver_id"] = pid
            self._queue_unicast_locked(ep, msg, "state", now)
        self.last_state_publish_time = now
        self._state_dirty = False

    def _find_master_endpoint_locked(self) -> Optional[Tuple[str, int]]:
        for p in self.players.values():
            if p.role == "MASTER" and p.player_id != self.my_id:
                return p.endpoint()
        return None

    def _master_id_locked(self) -> Optional[int]:
        for p in self.players.values():
            if p.role == "MASTER":
                return p.player_id
        return None

    def _find_deputy_locked(self) -> Optional[PlayerInfo]:
        for p in self.players.values():
            if p.role == "DEPUTY" and p.player_id != self.my_id:
                return p
        return None

    def _net_loop(self):
        ping_timeout_s = max(PING_INTERVAL_S * 3.0, 1.2)
        while self.running:
            time.sleep(0.025)
            now = time.monotonic()
            need_dns = False
            with self.lock:
                if not self.running:
                    break
                for k in [k for k, v in self.catalog.items() if (now - v.updated_at) > GAME_EXPIRE_S]:
                    del self.catalog[k]

                if self.awaiting_config_since is None and self.failover_search_since is None:
                    if (now - self.last_catalog_discover) >= DISCOVER_CATALOG_S:
                        self.last_catalog_discover = now
                        if self.server_ip:
                            self._send_unicast_now_locked((self.server_ip, COURSE_SERVER_PORT), {"type": "discover"})
                        else:
                            need_dns = True
                        disc_msg = ProtocolCodec.serialize_msg({"type": "discover"})
                        if disc_msg:
                            try:
                                self.game_sock.sendto(disc_msg, (MULTICAST_GROUP, MULTICAST_PORT))
                            except OSError:
                                pass

                if self.in_session:
                    if self.awaiting_config_since is not None:
                        if (now - self.awaiting_config_since) >= JOIN_TIMEOUT_S:
                            self._reset_session_locked()
                            self._report_error("Превышен таймаут подключения (5000 мс)")
                        elif (now - self.last_config_discover) >= DISCOVER_CONFIG_S:
                            self.last_config_discover = now
                            if self.server_ip:
                                self._send_unicast_now_locked(
                                    (self.server_ip, COURSE_SERVER_PORT), {"type": "discover"}
                                )
                            else:
                                need_dns = True

                    if (
                            self.failover_search_since is not None
                            and (now - self.failover_search_since) >= FAILOVER_JOIN_S
                    ):
                        self._reset_session_locked()
                        self._report_error("Не найден новый анонс после смены MASTER (3000 мс)")

                    for _key, req in list(self.pending_out.items()):
                        if (now - req.last_sent_at) >= RETRY_INTERVAL_S:
                            if self._send_unicast_now_locked(req.endpoint, req.msg):
                                req.last_sent_at = now

                    expired_pings = [
                        (k, v)
                        for k, v in self.ping_sent_at.items()
                        if (now - v[0]) >= ping_timeout_s
                    ]
                    if expired_pings:
                        for k, (sent_at, target_pid) in expired_pings:
                            del self.ping_sent_at[k]
                            ep = (k[0], k[1])
                            if self.my_role != "MASTER":
                                streak = self.ping_consecutive_timeouts.get(ep, 0) + 1
                                self.ping_consecutive_timeouts[ep] = streak
                                if streak >= 5:
                                    self.ping_unsupported_peers.add(ep)
                                    if target_pid is not None:
                                        self.player_ping_ms.pop(target_pid, None)
                                    m_id = self._master_id_locked()
                                    if m_id is not None:
                                        self.player_ping_ms.pop(m_id, None)

                    peers_to_check: Set[Tuple[str, int]] = set()
                    if self.my_role == "MASTER":
                        for pid, p in self.players.items():
                            if pid != self.my_id:
                                peers_to_check.add(p.endpoint())
                    else:
                        m_ep = self._find_master_endpoint_locked()
                        if m_ep and m_ep not in self.ping_unsupported_peers:
                            peers_to_check.add(m_ep)

                    for ep in peers_to_check:
                        if (now - self.last_ping_tx_to_peer.get(ep, 0.0)) >= PING_INTERVAL_S:
                            self.last_ping_tx_to_peer[ep] = now
                            pseq = self._alloc_seq()
                            if pseq is not None:
                                self._send_unicast_now_locked(
                                    ep,
                                    {
                                        "type": "ping",
                                        "msg_seq": pseq,
                                        "game_name": self.game_name,
                                        "sender_id": self.my_id,
                                    },
                                )

                    if self.my_role == "MASTER":
                        dead_players = [
                            pid
                            for pid, p in self.players.items()
                            if pid != self.my_id
                               and (now - self.last_rx_from_peer.get(p.endpoint(), p.last_seen)) > DEAD_PEER_TIMEOUT_S
                        ]
                        if dead_players:
                            for pid in dead_players:
                                self._remove_player_locked(pid, now)
                            self._mark_state_dirty_locked(increment_order=True)
                    else:
                        m_ep = self._find_master_endpoint_locked()
                        m_player = next(
                            (p for p in self.players.values() if p.role == "MASTER" and p.player_id != self.my_id),
                            None,
                        )
                        last_m_rx = None
                        if m_ep is not None:
                            last_m_rx = self.last_rx_from_peer.get(m_ep)
                            if last_m_rx is None and m_player is not None:
                                last_m_rx = next(
                                    (
                                        ts
                                        for ep, ts in self.last_rx_from_peer.items()
                                        if self._same_local_endpoint(m_player, ep)
                                    ),
                                    None,
                                )
                        is_course_master = bool(
                            m_ep and self.server_ip and m_ep[0] == self.server_ip and m_ep[1] == COURSE_SERVER_PORT
                        )
                        if is_course_master and self.last_server_rx > 0:
                            last_m_rx = max(last_m_rx or 0.0, self.last_server_rx)

                        delay_s = (self.config.state_delay_ms / 1000.0) if self.config else 0.0
                        failover_timeout_s = max(
                            DEAD_PEER_TIMEOUT_S,
                            delay_s * 3.5 if (is_course_master and self.my_role == "DEPUTY") else DEAD_PEER_TIMEOUT_S,
                        )

                        if m_ep and last_m_rx is not None and (now - last_m_rx) > failover_timeout_s:
                            print(
                                f"[failover] role={self.my_role} m_ep={m_ep} "
                                f"silence={now - last_m_rx:.2f}s timeout={failover_timeout_s:.2f}s "
                                f"pending={len(self.pending_out)}"
                            )
                            self._handle_master_failure_locked(m_ep, now)

            if need_dns and self.running:
                self._trigger_dns_async()

    def _handle_master_failure_locked(self, old_master_ep: Tuple[str, int], now: float):
        old_master_id = next(
            (pid for pid, p in self.players.items() if self._same_local_endpoint(p, old_master_ep)),
            None,
        )
        for ep_key in [k for k in self.pending_out if (k[0], k[1]) == old_master_ep]:
            del self.pending_out[ep_key]
        self.dedup_by_peer.pop(old_master_ep, None)
        self.ping_unsupported_peers.clear()
        self.ping_consecutive_timeouts.clear()
        self.ping_sent_at.clear()
        if old_master_id is not None:
            self.player_ping_ms.pop(old_master_id, None)

        if self.my_role == "DEPUTY":
            _, local_port = self.game_sock.getsockname()
            self.my_role = "MASTER"
            if self.my_id in self.players:
                me = self.players[self.my_id]
                me.role = "MASTER"
                me.ip = "127.0.0.1"
                me.port = local_port
            if old_master_id is not None:
                self._remove_player_locked(old_master_id, now)
            self._ensure_deputy_locked(now)
            self._replenish_food_locked()
            self.state_order += 1
            self._mark_state_dirty_locked(increment_order=False)
            self._publish_state_locked(now)
            self.status_banner = "Вы стали новым MASTER (failover)"
        else:
            deputy = self._find_deputy_locked()
            deputy_rx = self.last_rx_from_peer.get(deputy.endpoint()) if deputy else None
            if deputy_rx is None and deputy:
                deputy_rx = next(
                    (ts for ep, ts in self.last_rx_from_peer.items() if self._same_local_endpoint(deputy, ep)),
                    None,
                )
            if not deputy or deputy_rx is None or (now - deputy_rx) > DEAD_PEER_TIMEOUT_S:
                self._reset_session_locked()
                self._report_error("MASTER недоступен, резервный DEPUTY отсутствует")
                return
            if old_master_id is not None:
                self.players.pop(old_master_id, None)
                self.snakes.pop(old_master_id, None)
            deputy.role = "MASTER"
            self.last_rx_from_peer[deputy.endpoint()] = now
            self._migrate_pending_locked(deputy.endpoint(), receiver_id=deputy.player_id)
            self.status_banner = f"Переключение на DEPUTY #{deputy.player_id}"

    def _migrate_pending_locked(self, new_ep: Tuple[str, int], receiver_id: Optional[int] = None):
        migrated: Dict[Tuple[str, int, int], PendingRequest] = {}
        for _, req in self.pending_out.items():
            req.endpoint = new_ep
            if receiver_id is not None:
                req.msg["receiver_id"] = receiver_id
            migrated[(new_ep[0], new_ep[1], req.msg_seq)] = req
        self.pending_out = migrated

    def _game_loop(self):
        last_ann = 0.0
        while self.running:
            time.sleep(0.015)
            now = time.monotonic()
            with self.lock:
                if not self.running:
                    break
                if not self.in_session or not self.config:
                    continue
                if self.my_role == "MASTER":
                    if (now - last_ann) >= ANNOUNCE_INTERVAL_S:
                        last_ann = now
                        ann = self._build_announcement_locked(now, omit_self_endpoint=True)
                        raw = ProtocolCodec.serialize_msg(ann)
                        if raw:
                            try:
                                self.game_sock.sendto(raw, (MULTICAST_GROUP, MULTICAST_PORT))
                            except OSError:
                                pass

                    delay_s = self.config.state_delay_ms / 1000.0
                    if (now - self.last_turn_time) >= delay_s:
                        self.last_turn_time = now
                        self._step_turn_locked(now)

                    if self._state_dirty or (now - self.last_state_publish_time) >= STATE_PUBLISH_INTERVAL_S:
                        self._publish_state_locked(now)

    def snapshot_for_ui(self) -> dict:
        with self.lock:
            dedup_catalog: Dict[str, GameCatalogEntry] = {}
            for entry in self.catalog.values():
                prev = dedup_catalog.get(entry.game_name)
                if prev is None:
                    dedup_catalog[entry.game_name] = entry
                    continue

                entry_rank = (
                    entry.updated_at,
                    1 if entry.config else 0,
                    1 if entry.source == "Сервер курса" else 0,
                )
                prev_rank = (
                    prev.updated_at,
                    1 if prev.config else 0,
                    1 if prev.source == "Сервер курса" else 0,
                )
                if entry_rank > prev_rank:
                    dedup_catalog[entry.game_name] = entry

            kills_map = {
                pid: max(self.player_kills.get(pid, 0), p.kills)
                for pid, p in self.players.items()
            }

            return {
                "catalog": list(dedup_catalog.values()),
                "mcast_ok": (time.monotonic() - self.last_mcast_rx) < 4.0,
                "server_ok": (self.server_ip is not None) and ((time.monotonic() - self.last_server_rx) < 4.0),
                "in_session": self.in_session,
                "game_name": self.game_name,
                "my_id": self.my_id,
                "my_role": self.my_role,
                "my_status": self.my_status,
                "state_order": self.state_order,
                "config": self.config.to_dict() if self.config else None,
                "players": sorted(self.players.values(), key=lambda p: (-p.score, p.player_id)),
                "player_ping_ms": dict(self.player_ping_ms),
                "player_kills": kills_map,
                "snakes": {pid: (list(s.cells), s.head_direction) for pid, s in self.snakes.items()},
                "food": set(self.food),
                "status_banner": self.status_banner,
                "last_error": self.last_error,
            }

    def close(self):
        with self.lock:
            self.running = False
        for s in (self.game_sock, self.mcast_sock):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass
        for t in (self.rx_thread, self.net_thread, self.game_thread):
            if t.is_alive() and threading.current_thread() is not t:
                t.join(timeout=0.2)

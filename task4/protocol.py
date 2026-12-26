import socket
from typing import Any, Dict, List, Optional, Tuple

COURSE_SERVER_HOST = "snakes.ippolitov.me"
COURSE_SERVER_PORT = 9193
MULTICAST_GROUP = "239.192.0.4"
MULTICAST_PORT = 9193
BROADCAST_IP = "255.255.255.255"

PROTOCOL_VERSION = 2
MAX_PACKET_BYTES = 1200

MIN_WIDTH, MAX_WIDTH = 10, 100
MIN_HEIGHT, MAX_HEIGHT = 10, 100
MIN_FOOD_STATIC, MAX_FOOD_STATIC = 0, 10
MIN_DELAY_MS, MAX_DELAY_MS = 100, 3000

DEFAULT_GAME_NAME_PREFIX = "Игра-"
DEFAULT_PLAYER_NAME = "Игрок"
DEFAULT_CREATE_ON_COURSE_SERVER = False
DEFAULT_CREATE_WIDTH = 20
DEFAULT_CREATE_HEIGHT = 15
DEFAULT_CREATE_FOOD_STATIC = 2
DEFAULT_CREATE_DELAY_MS = 300
DEFAULT_CREATE_MAX_SNAKE_LEN = 32

CREATE_DIALOG_GEOMETRY = "360x450"
CREATE_DIALOG_MINSIZE = (340, 430)
MAIN_WINDOW_GEOMETRY = "1280x850"
UI_REFRESH_INTERVAL_MS = 100

MAX_PLAYERS = 6
MAX_SNAKES = 4
MIN_SNAKE_LEN = 2
MAX_SNAKE_LEN = 32
MAX_PLAYER_NAME_BYTES = 24
MAX_GAME_NAME_BYTES = 32
MAX_ERROR_MSG_BYTES = 128

RETRY_INTERVAL_S = 0.200
PING_INTERVAL_S = 0.3
DEAD_PEER_TIMEOUT_S = 2.000
STATE_PUBLISH_INTERVAL_S = 0.1
ANNOUNCE_INTERVAL_S = 1.000
GAME_EXPIRE_S = 4.000
DISCOVER_CATALOG_S = 1.000
DISCOVER_CONFIG_S = 0.500
JOIN_TIMEOUT_S = 5.000
FAILOVER_JOIN_S = 3.000
DEDUP_WINDOW_SIZE = 1024
MAX_PENDING_PER_PEER = 64
PEER_ALIVE_TIMEOUT_S = 4.000

INT32_MAX = 2_147_483_647

UP = 1
DOWN = 2
LEFT = 3
RIGHT = 4

OPPOSITE_DIR = {UP: DOWN, DOWN: UP, LEFT: RIGHT, RIGHT: LEFT}
DIR_DELTA = {UP: (0, -1), DOWN: (0, 1), LEFT: (-1, 0), RIGHT: (1, 0)}

ROLE_NORMAL, ROLE_MASTER, ROLE_DEPUTY = 0, 1, 2
STATUS_PLAYING, STATUS_VIEWING = 0, 1
TYPE_HUMAN, TYPE_ROBOT = 0, 1

ROLE_TO_STR = {ROLE_NORMAL: "NORMAL", ROLE_MASTER: "MASTER", ROLE_DEPUTY: "DEPUTY"}
STR_TO_ROLE = {v: k for k, v in ROLE_TO_STR.items()}
STATUS_TO_STR = {STATUS_PLAYING: "PLAYING", STATUS_VIEWING: "VIEWING"}
STR_TO_STATUS = {v: k for k, v in STATUS_TO_STR.items()}


class _WireIO:
    WIRE_VARINT = 0
    WIRE_64BIT = 1
    WIRE_BYTES = 2
    WIRE_32BIT = 5

    @staticmethod
    def encode_varint(val: int) -> bytes:
        if val < 0:
            val &= (1 << 64) - 1
        out = bytearray()
        while True:
            b = val & 0x7F
            val >>= 7
            if val:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        return bytes(out)

    @staticmethod
    def decode_varint(buf: bytes, pos: int) -> Tuple[int, int]:
        shift = 0
        result = 0
        while pos < len(buf):
            b = buf[pos]
            pos += 1
            result |= (b & 0x7F) << shift
            if not (b & 0x80):
                return result, pos
            shift += 7
            if shift > 70:
                raise ValueError("varint too long")
        raise ValueError("unexpected end of varint")

    @staticmethod
    def to_int32(val: int) -> int:
        val &= 0xFFFFFFFF
        return val - 0x100000000 if val & 0x80000000 else val

    @staticmethod
    def zigzag_encode(n: int) -> int:
        return ((n << 1) ^ (n >> 31)) & 0xFFFFFFFF

    @staticmethod
    def zigzag_decode(n: int) -> int:
        return (n >> 1) ^ -(n & 1)

    @classmethod
    def field_varint(cls, field_num: int, val: int) -> bytes:
        return cls.encode_varint((field_num << 3) | cls.WIRE_VARINT) + cls.encode_varint(val)

    @classmethod
    def field_bytes(cls, field_num: int, payload: bytes) -> bytes:
        return cls.encode_varint((field_num << 3) | cls.WIRE_BYTES) + cls.encode_varint(len(payload)) + payload

    @classmethod
    def field_string(cls, field_num: int, text: str) -> bytes:
        return cls.field_bytes(field_num, text.encode("utf-8"))

    @classmethod
    def iter_fields(cls, buf: bytes):
        pos = 0
        n = len(buf)
        while pos < n:
            tag, pos = cls.decode_varint(buf, pos)
            field_num = tag >> 3
            wire_type = tag & 0x07
            if field_num == 0:
                raise ValueError("invalid field number 0")
            if wire_type == cls.WIRE_VARINT:
                val, pos = cls.decode_varint(buf, pos)
                yield field_num, wire_type, val
            elif wire_type == cls.WIRE_64BIT:
                if pos + 8 > n:
                    raise ValueError("truncated 64-bit field")
                val = buf[pos : pos + 8]
                pos += 8
                yield field_num, wire_type, val
            elif wire_type == cls.WIRE_32BIT:
                if pos + 4 > n:
                    raise ValueError("truncated 32-bit field")
                val = buf[pos : pos + 4]
                pos += 4
                yield field_num, wire_type, val
            elif wire_type == cls.WIRE_BYTES:
                length, pos = cls.decode_varint(buf, pos)
                if length < 0 or pos + length > n:
                    raise ValueError("truncated length-delimited field")
                val = buf[pos : pos + length]
                pos += length
                yield field_num, wire_type, val
            else:
                raise ValueError(f"unsupported wire type {wire_type}")


class ProtocolCodec:
    @staticmethod
    def utf8_len(s: str) -> int:
        return len(s.encode("utf-8"))

    @staticmethod
    def is_valid_ipv4(ip: str) -> bool:
        parts = ip.split(".")
        if len(parts) != 4:
            return False
        for p in parts:
            if not p.isdigit():
                return False
            if len(p) > 1 and p[0] == "0":
                return False
            val = int(p)
            if val < 0 or val > 255:
                return False
        return len(ip.encode("ascii")) <= 15

    @classmethod
    def resolve_ipv4(cls, host: str) -> Optional[str]:
        try:
            infos = socket.getaddrinfo(host, None, socket.AF_INET, socket.SOCK_DGRAM)
            if infos:
                ip = infos[0][4][0]
                return ip if cls.is_valid_ipv4(ip) else None
        except OSError:
            return None
        return None

    @staticmethod
    def norm_coord(x: int, y: int, w: int, h: int) -> Tuple[int, int]:
        return (x % w + w) % w, (y % h + h) % h

    @classmethod
    def encode_snake_cells(cls, points: List[Tuple[int, int]], w: int, h: int) -> List[Tuple[int, int]]:
        if not points:
            return []
        hx, hy = cls.norm_coord(points[0][0], points[0][1], w, h)
        result: List[Tuple[int, int]] = [(hx, hy)]
        if len(points) == 1:
            return result

        def step_offset(a: Tuple[int, int], b: Tuple[int, int]) -> Tuple[int, int]:
            ax, ay = cls.norm_coord(a[0], a[1], w, h)
            bx, by = cls.norm_coord(b[0], b[1], w, h)
            dx = bx - ax
            dy = by - ay
            if dx == w - 1:
                dx = -1
            elif dx == -(w - 1):
                dx = 1
            if dy == h - 1:
                dy = -1
            elif dy == -(h - 1):
                dy = 1
            return (dx, dy)

        cur_dx, cur_dy = step_offset(points[0], points[1])
        acc_dx, acc_dy = cur_dx, cur_dy

        for i in range(1, len(points) - 1):
            ndx, ndy = step_offset(points[i], points[i + 1])
            same_axis = (cur_dx != 0 and ndx != 0 and (cur_dx > 0) == (ndx > 0)) or (
                cur_dy != 0 and ndy != 0 and (cur_dy > 0) == (ndy > 0)
            )
            if same_axis:
                acc_dx += ndx
                acc_dy += ndy
            else:
                result.append((acc_dx, acc_dy))
                cur_dx, cur_dy = ndx, ndy
                acc_dx, acc_dy = ndx, ndy

        result.append((acc_dx, acc_dy))
        return result

    @classmethod
    def decode_snake_cells(cls, encoded: List[Tuple[int, int]], w: int, h: int) -> List[Tuple[int, int]]:
        if not encoded:
            return []
        cx, cy = cls.norm_coord(encoded[0][0], encoded[0][1], w, h)
        cells = [(cx, cy)]
        for dx, dy in encoded[1:]:
            if dx != 0 and dy != 0:
                return []
            if dx == 0 and dy == 0:
                continue
            steps = abs(dx) if dx != 0 else abs(dy)
            sx = (1 if dx > 0 else -1) if dx != 0 else 0
            sy = (1 if dy > 0 else -1) if dy != 0 else 0
            for _ in range(steps):
                cx, cy = cls.norm_coord(cx + sx, cy + sy, w, h)
                cells.append((cx, cy))
        return cells

    @staticmethod
    def _role_to_int(role: Any) -> int:
        return role if isinstance(role, int) else STR_TO_ROLE.get(str(role), ROLE_NORMAL)

    @staticmethod
    def _status_to_int(status: Any) -> int:
        return status if isinstance(status, int) else STR_TO_STATUS.get(str(status), STATUS_PLAYING)

    @classmethod
    def _encode_player(cls, p: dict) -> bytes:
        out = bytearray()
        out += _WireIO.field_string(1, str(p.get("name", "")))
        out += _WireIO.field_varint(2, int(p.get("id", 0)))
        ip = p.get("ip") or p.get("ip_address")
        if isinstance(ip, str) and cls.is_valid_ipv4(ip):
            out += _WireIO.field_string(3, ip)
        port = p.get("port")
        if isinstance(port, int) and 1 <= port <= 65535:
            out += _WireIO.field_varint(4, port)
        out += _WireIO.field_varint(5, cls._role_to_int(p.get("role", ROLE_NORMAL)))
        ptype = p.get("type", TYPE_HUMAN)
        if isinstance(ptype, int) and ptype != TYPE_HUMAN:
            out += _WireIO.field_varint(6, ptype)
        out += _WireIO.field_varint(7, max(0, min(INT32_MAX, int(p.get("score", 0)))))
        out += _WireIO.field_varint(8, cls._status_to_int(p.get("status", STATUS_VIEWING)))
        return bytes(out)

    @classmethod
    def _decode_player(cls, buf: bytes) -> dict:
        d: Dict[str, Any] = {"type": TYPE_HUMAN, "score": 0}
        has_name = has_id = has_role = has_status = False
        for fnum, wtype, val in _WireIO.iter_fields(buf):
            if fnum == 1 and wtype == _WireIO.WIRE_BYTES:
                d["name"] = val.decode("utf-8")
                has_name = True
            elif fnum == 2 and wtype == _WireIO.WIRE_VARINT:
                d["id"] = _WireIO.to_int32(val)
                has_id = True
            elif fnum == 3 and wtype == _WireIO.WIRE_BYTES:
                ip = val.decode("ascii")
                if cls.is_valid_ipv4(ip):
                    d["ip"] = ip
            elif fnum == 4 and wtype == _WireIO.WIRE_VARINT:
                d["port"] = _WireIO.to_int32(val)
            elif fnum == 5 and wtype == _WireIO.WIRE_VARINT:
                d["role"] = ROLE_TO_STR.get(_WireIO.to_int32(val), "NORMAL")
                has_role = True
            elif fnum == 6 and wtype == _WireIO.WIRE_VARINT:
                d["type"] = _WireIO.to_int32(val)
            elif fnum == 7 and wtype == _WireIO.WIRE_VARINT:
                d["score"] = _WireIO.to_int32(val)
            elif fnum == 8 and wtype == _WireIO.WIRE_VARINT:
                d["status"] = STATUS_TO_STR.get(_WireIO.to_int32(val), "VIEWING")
                has_status = True
        if not (has_name and has_id and has_role and has_status):
            raise ValueError("missing required GamePlayer fields")
        return d

    @staticmethod
    def _encode_config(cfg: dict) -> bytes:
        out = bytearray()
        for key, fnum in (("width", 1), ("height", 2), ("food_static", 3), ("state_delay_ms", 5)):
            if key in cfg and cfg[key] is not None:
                out += _WireIO.field_varint(fnum, int(cfg[key]))
        return bytes(out)

    @staticmethod
    def _decode_config(buf: bytes) -> dict:
        cfg: Dict[str, Any] = {}
        for fnum, wtype, val in _WireIO.iter_fields(buf):
            if wtype != _WireIO.WIRE_VARINT:
                continue
            v = _WireIO.to_int32(val)
            if fnum == 1:
                cfg["width"] = v
            elif fnum == 2:
                cfg["height"] = v
            elif fnum == 3:
                cfg["food_static"] = v
            elif fnum == 5:
                cfg["state_delay_ms"] = v
        return cfg

    @staticmethod
    def _encode_coord(x: int, y: int) -> bytes:
        out = bytearray()
        zx = _WireIO.zigzag_encode(int(x))
        zy = _WireIO.zigzag_encode(int(y))
        if zx != 0:
            out += _WireIO.field_varint(1, zx)
        if zy != 0:
            out += _WireIO.field_varint(2, zy)
        return bytes(out)

    @staticmethod
    def _decode_coord(buf: bytes) -> Tuple[int, int]:
        x = y = 0
        for fnum, wtype, val in _WireIO.iter_fields(buf):
            if wtype != _WireIO.WIRE_VARINT:
                continue
            if fnum == 1:
                x = _WireIO.zigzag_decode(val)
            elif fnum == 2:
                y = _WireIO.zigzag_decode(val)
        return x, y

    @classmethod
    def _encode_snake(cls, sn: dict) -> bytes:
        out = bytearray()
        out += _WireIO.field_varint(1, int(sn.get("player_id", 0)))
        for pt in sn.get("points", []):
            out += _WireIO.field_bytes(2, cls._encode_coord(int(pt[0]), int(pt[1])))
        out += _WireIO.field_varint(4, int(sn.get("head_direction", RIGHT)))
        return bytes(out)

    @classmethod
    def _decode_snake(cls, buf: bytes) -> dict:
        pid = hdir = None
        points: List[List[int]] = []
        for fnum, wtype, val in _WireIO.iter_fields(buf):
            if fnum == 1 and wtype == _WireIO.WIRE_VARINT:
                pid = _WireIO.to_int32(val)
            elif fnum == 2 and wtype == _WireIO.WIRE_BYTES:
                cx, cy = cls._decode_coord(val)
                points.append([cx, cy])
            elif fnum == 4 and wtype == _WireIO.WIRE_VARINT:
                hdir = _WireIO.to_int32(val)
        if pid is None or hdir is None:
            raise ValueError("missing required Snake fields")
        return {"player_id": pid, "points": points, "head_direction": hdir}

    @classmethod
    def _encode_state_msg(cls, msg: dict) -> bytes:
        st = bytearray()
        st += _WireIO.field_varint(1, int(msg.get("state_order", 0)))
        for sn in msg.get("snakes", []):
            st += _WireIO.field_bytes(2, cls._encode_snake(sn))
        for f in msg.get("food", []):
            st += _WireIO.field_bytes(3, cls._encode_coord(int(f[0]), int(f[1])))
        players_payload = bytearray()
        for p in msg.get("players", []):
            players_payload += _WireIO.field_bytes(1, cls._encode_player(p))
        st += _WireIO.field_bytes(4, bytes(players_payload))
        st += _WireIO.field_varint(5, int(msg.get("next_player_id", 1)))
        return _WireIO.field_bytes(1, bytes(st))

    @classmethod
    def _decode_state_msg(cls, buf: bytes) -> dict:
        st_buf = b""
        for fnum, wtype, val in _WireIO.iter_fields(buf):
            if fnum == 1 and wtype == _WireIO.WIRE_BYTES:
                st_buf = val
                break
        if not st_buf:
            raise ValueError("missing StateMsg.state")

        out: Dict[str, Any] = {"snakes": [], "food": [], "players": []}
        has_order = has_players = has_next_id = False
        for fnum, wtype, val in _WireIO.iter_fields(st_buf):
            if fnum == 1 and wtype == _WireIO.WIRE_VARINT:
                out["state_order"] = _WireIO.to_int32(val)
                has_order = True
            elif fnum == 2 and wtype == _WireIO.WIRE_BYTES:
                out["snakes"].append(cls._decode_snake(val))
            elif fnum == 3 and wtype == _WireIO.WIRE_BYTES:
                fx, fy = cls._decode_coord(val)
                out["food"].append([fx, fy])
            elif fnum == 4 and wtype == _WireIO.WIRE_BYTES:
                has_players = True
                for pf, pw, pv in _WireIO.iter_fields(val):
                    if pf == 1 and pw == _WireIO.WIRE_BYTES:
                        out["players"].append(cls._decode_player(pv))
            elif fnum == 5 and wtype == _WireIO.WIRE_VARINT:
                out["next_player_id"] = _WireIO.to_int32(val)
                has_next_id = True
        if not (has_order and has_players and has_next_id):
            raise ValueError("missing required GameState fields")
        return out

    @classmethod
    def _encode_announcement_msg(cls, msg: dict) -> bytes:
        ann = bytearray()
        for g in msg.get("games", []):
            item = bytearray()
            players_payload = bytearray()
            for p in g.get("players", []):
                players_payload += _WireIO.field_bytes(1, cls._encode_player(p))
            item += _WireIO.field_bytes(1, bytes(players_payload))
            item += _WireIO.field_bytes(2, cls._encode_config(g.get("config", {})))
            item += _WireIO.field_varint(3, 1 if bool(g.get("can_join", True)) else 0)
            item += _WireIO.field_string(4, str(g.get("game_name", "")))
            ann += _WireIO.field_bytes(1, bytes(item))
        return bytes(ann)

    @classmethod
    def _decode_announcement_msg(cls, buf: bytes) -> dict:
        games: List[dict] = []
        for fnum, wtype, val in _WireIO.iter_fields(buf):
            if fnum != 1 or wtype != _WireIO.WIRE_BYTES:
                continue
            g: Dict[str, Any] = {"players": [], "config": {}, "can_join": True}
            has_players = has_config = has_name = False
            for gf, gw, gv in _WireIO.iter_fields(val):
                if gf == 1 and gw == _WireIO.WIRE_BYTES:
                    has_players = True
                    for pf, pw, pv in _WireIO.iter_fields(gv):
                        if pf == 1 and pw == _WireIO.WIRE_BYTES:
                            g["players"].append(cls._decode_player(pv))
                elif gf == 2 and gw == _WireIO.WIRE_BYTES:
                    decoded_cfg = cls._decode_config(gv)
                    if {"width", "height", "food_static", "state_delay_ms"}.issubset(decoded_cfg.keys()):
                        g["config"] = decoded_cfg
                        has_config = True
                elif gf == 3 and gw == _WireIO.WIRE_VARINT:
                    g["can_join"] = bool(gv)
                elif gf == 4 and gw == _WireIO.WIRE_BYTES:
                    g["game_name"] = gv.decode("utf-8")
                    has_name = True
            if has_players and has_config and has_name:
                games.append(g)
        return {"games": games}

    @classmethod
    def serialize_msg(cls, msg: dict) -> Optional[bytes]:
        if not isinstance(msg, dict):
            return None
        mtype = msg.get("type")
        if not isinstance(mtype, str):
            return None

        out = bytearray()
        out += _WireIO.field_varint(1, int(msg.get("msg_seq", 0)))
        if msg.get("sender_id") is not None:
            out += _WireIO.field_varint(10, int(msg["sender_id"]))
        if msg.get("receiver_id") is not None:
            out += _WireIO.field_varint(11, int(msg["receiver_id"]))
        out += _WireIO.field_varint(13, PROTOCOL_VERSION)
        if msg.get("game_name") is not None:
            out += _WireIO.field_string(17, str(msg["game_name"]))

        if mtype == "ping":
            out += _WireIO.field_bytes(2, b"")
        elif mtype == "steer":
            out += _WireIO.field_bytes(3, _WireIO.field_varint(1, int(msg["direction"])))
        elif mtype == "ack":
            out += _WireIO.field_bytes(4, b"")
        elif mtype == "state":
            out += _WireIO.field_bytes(5, cls._encode_state_msg(msg))
        elif mtype == "announcement":
            out += _WireIO.field_bytes(6, cls._encode_announcement_msg(msg))
        elif mtype == "join":
            j = bytearray()
            ptype = int(msg.get("player_type", TYPE_HUMAN))
            if ptype != TYPE_HUMAN:
                j += _WireIO.field_varint(1, ptype)
            j += _WireIO.field_string(3, str(msg["player_name"]))
            j += _WireIO.field_string(4, str(msg.get("game_name", "")))
            j += _WireIO.field_varint(6, cls._status_to_int(msg.get("requested_status", STATUS_PLAYING)))
            out += _WireIO.field_bytes(7, bytes(j))
        elif mtype == "error":
            e = bytearray()
            e += _WireIO.field_string(1, str(msg.get("error_message", "")))
            e += _WireIO.field_varint(2, int(msg.get("request_seq", 0)))
            out += _WireIO.field_bytes(8, bytes(e))
        elif mtype == "role_change":
            rc = bytearray()
            if msg.get("sender_role") is not None:
                rc += _WireIO.field_varint(1, cls._role_to_int(msg["sender_role"]))
            if msg.get("receiver_role") is not None:
                rc += _WireIO.field_varint(2, cls._role_to_int(msg["receiver_role"]))
            rc += _WireIO.field_varint(3, int(msg.get("state_order", 0)))
            out += _WireIO.field_bytes(9, bytes(rc))
        elif mtype == "discover":
            out += _WireIO.field_bytes(12, b"")
        elif mtype == "status_change":
            out += _WireIO.field_bytes(15, _WireIO.field_varint(1, cls._status_to_int(msg["status"])))
        elif mtype == "leave":
            out += _WireIO.field_bytes(16, b"")
        else:
            return None

        raw = bytes(out)
        return raw if len(raw) <= MAX_PACKET_BYTES else None

    @classmethod
    def parse_msg(cls, data: bytes) -> Optional[dict]:
        if not data or len(data) > MAX_PACKET_BYTES:
            return None
        try:
            out: Dict[str, Any] = {}
            has_seq = has_ver = False
            for fnum, wtype, val in _WireIO.iter_fields(data):
                if fnum == 1 and wtype == _WireIO.WIRE_VARINT:
                    out["msg_seq"] = val
                    has_seq = True
                elif fnum == 10 and wtype == _WireIO.WIRE_VARINT:
                    out["sender_id"] = _WireIO.to_int32(val)
                elif fnum == 11 and wtype == _WireIO.WIRE_VARINT:
                    out["receiver_id"] = _WireIO.to_int32(val)
                elif fnum == 13 and wtype == _WireIO.WIRE_VARINT:
                    out["protocol_version"] = val
                    has_ver = True
                elif fnum == 17 and wtype == _WireIO.WIRE_BYTES:
                    out["game_name"] = val.decode("utf-8")
                elif fnum == 2 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "ping"
                elif fnum == 3 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "steer"
                    for sf, sw, sv in _WireIO.iter_fields(val):
                        if sf == 1 and sw == _WireIO.WIRE_VARINT:
                            out["direction"] = _WireIO.to_int32(sv)
                elif fnum == 4 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "ack"
                elif fnum == 5 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "state"
                    out.update(cls._decode_state_msg(val))
                elif fnum == 6 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "announcement"
                    out.update(cls._decode_announcement_msg(val))
                elif fnum == 7 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "join"
                    out["player_type"] = TYPE_HUMAN
                    for jf, jw, jv in _WireIO.iter_fields(val):
                        if jf == 1 and jw == _WireIO.WIRE_VARINT:
                            out["player_type"] = _WireIO.to_int32(jv)
                        elif jf == 3 and jw == _WireIO.WIRE_BYTES:
                            out["player_name"] = jv.decode("utf-8")
                        elif jf == 4 and jw == _WireIO.WIRE_BYTES:
                            out["join_game_name"] = jv.decode("utf-8")
                        elif jf == 6 and jw == _WireIO.WIRE_VARINT:
                            out["requested_status"] = STATUS_TO_STR.get(_WireIO.to_int32(jv), "PLAYING")
                elif fnum == 8 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "error"
                    for ef, ew, ev in _WireIO.iter_fields(val):
                        if ef == 1 and ew == _WireIO.WIRE_BYTES:
                            out["error_message"] = ev.decode("utf-8")
                        elif ef == 2 and ew == _WireIO.WIRE_VARINT:
                            out["request_seq"] = ev
                elif fnum == 9 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "role_change"
                    for rf, rw, rv in _WireIO.iter_fields(val):
                        if rf == 1 and rw == _WireIO.WIRE_VARINT:
                            out["sender_role"] = ROLE_TO_STR.get(_WireIO.to_int32(rv), "NORMAL")
                        elif rf == 2 and rw == _WireIO.WIRE_VARINT:
                            out["receiver_role"] = ROLE_TO_STR.get(_WireIO.to_int32(rv), "NORMAL")
                        elif rf == 3 and rw == _WireIO.WIRE_VARINT:
                            out["state_order"] = _WireIO.to_int32(rv)
                elif fnum == 12 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "discover"
                elif fnum == 15 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "status_change"
                    for cf, cw, cv in _WireIO.iter_fields(val):
                        if cf == 1 and cw == _WireIO.WIRE_VARINT:
                            out["status"] = STATUS_TO_STR.get(_WireIO.to_int32(cv), "VIEWING")
                elif fnum == 16 and wtype == _WireIO.WIRE_BYTES:
                    out["type"] = "leave"

            if not (has_seq and has_ver) or out.get("protocol_version") != PROTOCOL_VERSION or "type" not in out:
                return None
            if out["type"] == "join" and "game_name" not in out and "join_game_name" in out:
                out["game_name"] = out["join_game_name"]
            return out
        except Exception:
            return None

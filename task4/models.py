from typing import Dict, List, Optional, Tuple

from protocol import (
    INT32_MAX,
    MAX_DELAY_MS,
    MAX_FOOD_STATIC,
    MAX_HEIGHT,
    MAX_SNAKE_LEN,
    MAX_WIDTH,
    MIN_DELAY_MS,
    MIN_FOOD_STATIC,
    MIN_HEIGHT,
    MIN_SNAKE_LEN,
    MIN_WIDTH,
)


class GameConfig:
    def __init__(
        self,
        width: int = 20,
        height: int = 15,
        food_static: int = 2,
        state_delay_ms: int = 300,
        max_snake_len: int = MAX_SNAKE_LEN,
    ):
        self.width = width
        self.height = height
        self.food_static = food_static
        self.state_delay_ms = state_delay_ms
        self.max_snake_len = max_snake_len

    def is_valid(self) -> bool:
        return (
            MIN_WIDTH <= self.width <= MAX_WIDTH
            and MIN_HEIGHT <= self.height <= MAX_HEIGHT
            and MIN_FOOD_STATIC <= self.food_static <= MAX_FOOD_STATIC
            and MIN_DELAY_MS <= self.state_delay_ms <= MAX_DELAY_MS
            and MIN_SNAKE_LEN <= self.max_snake_len <= MAX_SNAKE_LEN
        )

    def to_dict(self) -> dict:
        return {
            "width": self.width,
            "height": self.height,
            "food_static": self.food_static,
            "state_delay_ms": self.state_delay_ms,
            "max_snake_len": self.max_snake_len,
        }

    @classmethod
    def from_dict(cls, d: dict) -> Optional["GameConfig"]:
        try:
            cfg = cls(
                width=int(d.get("width", 40)),
                height=int(d.get("height", 30)),
                food_static=int(d.get("food_static", 1)),
                state_delay_ms=int(d.get("state_delay_ms", 1000)),
                max_snake_len=int(d.get("max_snake_len", MAX_SNAKE_LEN)),
            )
            return cfg if cfg.is_valid() else None
        except Exception:
            return None


class PlayerInfo:
    def __init__(
        self,
        player_id: int,
        name: str,
        ip: str,
        port: int,
        role: str,
        status: str,
        score: int = 0,
        kills: int = 0,
        last_seen: float = 0.0,
    ):
        self.player_id = player_id
        self.name = name
        self.ip = ip
        self.port = port
        self.role = role
        self.status = status
        self.score = max(0, min(INT32_MAX, score))
        self.kills = max(0, min(INT32_MAX, kills))
        self.last_seen = last_seen

    def endpoint(self) -> Tuple[str, int]:
        return (self.ip, self.port)

    def to_dict(self, omit_endpoint: bool = False) -> dict:
        d = {
            "id": self.player_id,
            "name": self.name,
            "role": self.role,
            "status": self.status,
            "score": self.score,
        }
        if not omit_endpoint:
            d["ip"] = self.ip
            d["port"] = self.port
        return d


class SnakeInfo:
    def __init__(self, player_id: int, cells: List[Tuple[int, int]], head_direction: int):
        self.player_id = player_id
        self.cells = cells
        self.head_direction = head_direction


class GameCatalogEntry:
    def __init__(
        self,
        game_name: str,
        master_endpoint: Tuple[str, int],
        source: str,
        config: Optional[GameConfig],
        players_count: int,
        snakes_count: int,
        can_join: bool,
        updated_at: float,
    ):
        self.game_name = game_name
        self.master_endpoint = master_endpoint
        self.source = source
        self.config = config
        self.players_count = players_count
        self.snakes_count = snakes_count
        self.can_join = can_join
        self.updated_at = updated_at


class PendingRequest:
    def __init__(
        self,
        msg_seq: int,
        endpoint: Tuple[str, int],
        msg: dict,
        kind: str,
        created_at: float,
    ):
        self.msg_seq = msg_seq
        self.endpoint = endpoint
        self.msg = msg
        self.kind = kind
        self.created_at = created_at
        self.last_sent_at: float = 0.0


class PeerDedupState:
    def __init__(self):
        self.highest_h: Optional[int] = None
        self.responses: Dict[int, dict] = {}

# pipeline/nlp/training/checkpoint.py
# spec010-managed: v1
"""Hợp đồng giữa orchestrator và worker huấn luyện từng chunk, cùng trạng thái resume.

- ChunkJob: orchestrator -> worker (file JSON).
- RESULT_KEYS: worker -> orchestrator (file kết quả JSON). Mọi số đo phải là số THẬT do worker đo.
- ChunkState: trạng thái cấp orchestrator (state.json, ghi nguyên tử). Trọng số/optimizer/scheduler
  do worker tự lưu và trả đường dẫn qua checkpoint_path.
"""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path

RESULT_KEYS = (
    "chunk_id", "rows_seen", "global_step", "train_loss", "val_macro_f1", "val_accuracy",
    "peak_ram_gb", "peak_vram_gb", "rows_per_sec", "checkpoint_path",
)
STATE_FILE = "state.json"


def atomic_write_json(path: str | Path, obj) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


@dataclass
class ChunkJob:
    chunk_id: int
    index: int
    total_chunks: int
    shard_dir: str
    out_dir: str
    config_path: str
    prev_checkpoint: str | None = None
    global_step: int = 0
    rows_seen_before: int = 0

    def save(self, path: str | Path) -> None:
        atomic_write_json(path, asdict(self))

    @classmethod
    def load(cls, path: str | Path) -> "ChunkJob":
        return cls(**json.loads(Path(path).read_text(encoding="utf-8")))


@dataclass
class ChunkState:
    completed: list[int] = field(default_factory=list)
    f1_history: list[float] = field(default_factory=list)
    last_checkpoint: str | None = None
    global_step: int = 0
    rows_seen: int = 0
    stopped: bool = False
    stop_reason: str | None = None


def load_state(out_dir: str | Path) -> ChunkState:
    p = Path(out_dir) / STATE_FILE
    if not p.exists():
        return ChunkState()
    return ChunkState(**json.loads(p.read_text(encoding="utf-8")))


def save_state(out_dir: str | Path, state: ChunkState) -> None:
    atomic_write_json(Path(out_dir) / STATE_FILE, asdict(state))

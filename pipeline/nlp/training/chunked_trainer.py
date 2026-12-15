# pipeline/nlp/training/chunked_trainer.py
# spec010-managed: v1
"""Vòng điều phối huấn luyện theo chunk. Mỗi chunk chạy trong MỘT subprocess để OS thu hồi RAM/VRAM.

Orchestrator là nơi DUY NHẤT ghi chunk_log.jsonl và state.json; worker chỉ trả file kết quả.
Resume: chunk đã nằm trong state.completed bị bỏ qua. Dừng sớm theo learning_curve.should_stop.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Callable

from pipeline.nlp.data.chunk_reader import list_shards, shard_path
from pipeline.nlp.evaluation.learning_curve import should_stop
from pipeline.nlp.paths import REPO_ROOT
from pipeline.nlp.training.checkpoint import RESULT_KEYS, ChunkJob, load_state, save_state


class ChunkFailed(RuntimeError):
    pass


def run_chunk_subprocess(job: ChunkJob) -> dict:
    chunks_dir = Path(job.out_dir) / "chunks"
    chunks_dir.mkdir(parents=True, exist_ok=True)
    stem = f"chunk_{job.chunk_id:04d}"
    job_file, log_file, result_file = (chunks_dir / f"{stem}{s}" for s in (".job.json", ".log", ".result.json"))
    result_file.unlink(missing_ok=True)
    job.save(job_file)
    with log_file.open("w", encoding="utf-8") as log:
        proc = subprocess.run(
            [sys.executable, "-m", "pipeline.nlp.training.train_one_chunk", "--job", str(job_file)],
            cwd=REPO_ROOT, stdout=log, stderr=subprocess.STDOUT,
        )
    if proc.returncode != 0:
        tail = "\n".join(log_file.read_text(encoding="utf-8", errors="replace").splitlines()[-15:])
        raise ChunkFailed(f"Chunk {job.chunk_id} lỗi (exit {proc.returncode}); log: {log_file}\n{tail}")
    if not result_file.exists():
        raise ChunkFailed(f"Chunk {job.chunk_id} kết thúc nhưng không có file kết quả: {result_file}")
    return json.loads(result_file.read_text(encoding="utf-8"))


def _append_jsonl(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
        f.flush()


def run_chunked_training(
    cfg: dict,
    shards_root: str | Path,
    out_dir: str | Path,
    *,
    config_path: str = "configs/nlp/config.yaml",
    runner: Callable[[ChunkJob], dict] | None = None,
) -> dict:
    ct = cfg["chunked_training"]
    runner = runner or run_chunk_subprocess
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    shard_ids = list_shards(shards_root)[: int(ct["max_chunks"])]
    if not shard_ids:
        raise FileNotFoundError(f"Chưa có shard nào trong {shards_root}; chạy lệnh 'shards' trước")
    es = ct.get("early_stop", {})
    state = load_state(out_dir)
    log_path = out_dir / "chunk_log.jsonl"

    for index, sid in enumerate(shard_ids):
        if sid in state.completed:
            continue
        if state.stopped:
            break
        job = ChunkJob(
            chunk_id=sid, index=index, total_chunks=len(shard_ids),
            shard_dir=str(shard_path(shards_root, sid)), out_dir=str(out_dir), config_path=config_path,
            prev_checkpoint=state.last_checkpoint, global_step=state.global_step,
            rows_seen_before=state.rows_seen,
        )
        result = runner(job)
        missing = [k for k in RESULT_KEYS if k not in result]
        if missing:
            raise ChunkFailed(f"Kết quả chunk {sid} thiếu khóa: {missing}")
        if result["chunk_id"] != sid:
            raise ChunkFailed(f"Kết quả chunk_id={result['chunk_id']} không khớp chunk {sid}")
        _append_jsonl(log_path, result)
        state.completed.append(sid)
        state.f1_history.append(float(result["val_macro_f1"]))
        state.last_checkpoint = result["checkpoint_path"]
        state.global_step = int(result["global_step"])
        state.rows_seen = int(result["rows_seen"])
        if should_stop(state.f1_history, int(es.get("patience", 2)), float(es.get("min_delta", 0.002))):
            state.stopped, state.stop_reason = True, "early_stop"
        save_state(out_dir, state)

    return {
        "completed": list(state.completed), "stopped": state.stopped, "stop_reason": state.stop_reason,
        "best_val_macro_f1": max(state.f1_history) if state.f1_history else None,
        "last_checkpoint": state.last_checkpoint, "log": str(log_path),
    }

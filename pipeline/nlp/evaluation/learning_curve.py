# pipeline/nlp/evaluation/learning_curve.py
# spec010-managed: v1
"""Đường cong học từ chunk_log.jsonl và điều kiện dừng sớm."""
from __future__ import annotations

import json
from pathlib import Path


def read_chunk_log(path: str | Path) -> list[dict]:
    """Đọc log; nếu một chunk xuất hiện nhiều lần (chạy lại sau lỗi) thì giữ dòng cuối."""
    p = Path(path)
    if not p.exists():
        return []
    latest: dict[int, dict] = {}
    order: list[int] = []
    for line in p.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        cid = entry["chunk_id"]
        if cid not in latest:
            order.append(cid)
        latest[cid] = entry
    return [latest[c] for c in order]


def should_stop(history: list[float], patience: int = 2, min_delta: float = 0.002) -> bool:
    """Dừng khi `patience` chunk gần nhất không vượt điểm TỐT NHẤT trước đó quá min_delta."""
    if patience < 1 or len(history) <= patience:
        return False
    best_before = max(history[:-patience])
    return (max(history[-patience:]) - best_before) < min_delta


def plot_learning_curve(entries: list[dict], out_png: str | Path) -> Path:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    xs = [e["rows_seen"] for e in entries]
    ys = [e["val_macro_f1"] for e in entries]
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.plot(xs, ys, marker="o")
    ax.set_xlabel("Số dòng đã huấn luyện")
    ax.set_ylabel("Macro-F1 (val cố định)")
    ax.grid(alpha=0.3)
    out_png = Path(out_png)
    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out_png, dpi=120)
    plt.close(fig)
    return out_png

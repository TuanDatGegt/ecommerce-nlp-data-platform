# pipeline/nlp/pipeline.py
# spec010-managed: v1
"""CLI điều phối SPEC-010. Mỗi lệnh làm việc thật hoặc dừng với lỗi rõ ràng; không in "thành công" giả.

  sample    lấy mẫu nhỏ nhiều category từ Silver (train/val/test + manifest) cho baseline
  shards    chia Silver thành shard trộn đều category (chỉ build max_chunks shard)
  baseline  huấn luyện + đánh giá TF-IDF + Logistic Regression trên mẫu
  train     huấn luyện transformer theo chunk (cần T-1009)
  curve     in/vẽ đường cong học từ chunk_log.jsonl
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pipeline.nlp import paths
from pipeline.nlp.config import load_config


def _fields(cfg):
    return tuple(cfg["data"]["text_fields"])


def _split(cfg):
    s = cfg["data"]["split"]
    return (float(s["train"]), float(s["val"]))


def cmd_sample(cfg, args):
    from pipeline.nlp.data.sampler import create_sample

    sm = cfg["sampling"]
    manifest = create_sample(
        paths.silver_dir(), paths.sample_dir(), categories=args.categories or None,
        per_category=args.per_category or int(sm["per_category"]), min_chars=int(cfg["data"]["min_chars"]),
        seed=int(cfg["data"]["split"]["seed"]), fields=_fields(cfg), split=_split(cfg), duckdb_cfg=cfg.get("duckdb"),
    )
    print(f"Đã ghi mẫu vào {paths.sample_dir()}: {manifest['total_rows']} dòng, "
          f"{ {k: v['rows'] for k, v in manifest['splits'].items()} }")


def cmd_shards(cfg, args):
    from pipeline.nlp.data.shard_builder import build_shards

    ct = cfg["chunked_training"]
    manifest = build_shards(
        paths.silver_dir(), paths.shards_dir(), num_shards=int(ct["num_shards"]), num_build=int(ct["max_chunks"]),
        min_chars=int(cfg["data"]["min_chars"]), seed=int(cfg["data"]["split"]["seed"]), fields=_fields(cfg),
        split=_split(cfg), categories=args.categories or None, overwrite=args.overwrite, duckdb_cfg=cfg.get("duckdb"),
    )
    print(f"Đã build {len(manifest['shards'])} shard ({manifest['rows_total']} dòng) tại {paths.shards_dir()}")


def cmd_baseline(cfg, args):
    import pandas as pd

    from pipeline.nlp.models.traditional_ml import save_baseline, train_and_evaluate

    d = paths.sample_dir()
    if not (d / "train.parquet").exists():
        raise FileNotFoundError(f"Chưa có mẫu tại {d}; chạy lệnh 'sample' trước")
    train, val, test = (pd.read_parquet(d / f"{n}.parquet") for n in ("train", "val", "test"))
    model, val_metrics = train_and_evaluate(train["text"], train["label"], val["text"], val["label"], cfg.get("baseline"))
    from pipeline.nlp.evaluation.metrics import compute_nlp_metrics

    test_metrics = compute_nlp_metrics(list(test["label"]), model.predict(list(test["text"])))
    out = paths.reports_dir() / "baseline"
    out.mkdir(parents=True, exist_ok=True)
    (out / "metrics.json").write_text(json.dumps({"val": val_metrics, "test": test_metrics,
                                                  "train_rows": int(len(train))}, indent=2), encoding="utf-8")
    save_baseline(model, paths.nlp_root() / "models" / "baseline" / "model.joblib")
    print(f"Baseline: val macro-F1={val_metrics['f1_macro']:.4f}, test macro-F1={test_metrics['f1_macro']:.4f} -> {out}")


def cmd_train(cfg, args):
    from pipeline.nlp.training.chunked_trainer import run_chunked_training

    summary = run_chunked_training(cfg, paths.shards_dir(), paths.runs_dir(args.run_name), config_path=args.config)
    print(json.dumps(summary, indent=2, ensure_ascii=False))


def cmd_curve(cfg, args):
    from pipeline.nlp.evaluation.learning_curve import plot_learning_curve, read_chunk_log

    run = paths.runs_dir(args.run_name)
    entries = read_chunk_log(run / "chunk_log.jsonl")
    if not entries:
        raise FileNotFoundError(f"Chưa có chunk_log.jsonl trong {run}")
    for e in entries:
        print(f"chunk {e['chunk_id']:>3}  rows_seen={e['rows_seen']:>10}  val_macro_f1={e['val_macro_f1']:.4f}")
    try:
        print("Biểu đồ:", plot_learning_curve(entries, run / "learning_curve.png"))
    except ImportError:
        print("Chưa cài matplotlib nên bỏ qua bước vẽ biểu đồ")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="run_nlp_pipeline", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--config", default=None, help="mặc định: configs/nlp/config.yaml")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("sample")
    s.add_argument("--categories", nargs="*")
    s.add_argument("--per-category", type=int)
    s.set_defaults(fn=cmd_sample)
    s = sub.add_parser("shards")
    s.add_argument("--categories", nargs="*")
    s.add_argument("--overwrite", action="store_true")
    s.set_defaults(fn=cmd_shards)
    sub.add_parser("baseline").set_defaults(fn=cmd_baseline)
    for name, fn in (("train", cmd_train), ("curve", cmd_curve)):
        s = sub.add_parser(name)
        s.add_argument("--run-name", default="sentiment_v1")
        s.set_defaults(fn=fn)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cfg = load_config(args.config)
    if args.config is None:
        args.config = "configs/nlp/config.yaml"
    args.fn(cfg, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())

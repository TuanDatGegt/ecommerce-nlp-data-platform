# tests/spec/test_ac_010_nlp.py
# spec010-managed: v1
"""Tiêu chí chấp nhận SPEC-010 (xem specs/010-nlp-model-training/spec.md). Mỗi AC một test, tên theo ID."""
import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from pipeline.nlp.data import chunk_reader, shard_builder
from pipeline.nlp.data.chunk_reader import ChunkBudgetExceeded, list_shards, read_fixed_split, read_shard, shard_path
from pipeline.nlp.data.labels import ID2LABEL, label_id_sql, star_to_label
from pipeline.nlp.data.loader import load_silver_sample
from pipeline.nlp.data.sampler import create_sample
from pipeline.nlp.data.shard_builder import build_shards
from pipeline.nlp.data.split import assign_shard, assign_split
from pipeline.nlp.evaluation.learning_curve import read_chunk_log, should_stop
from pipeline.nlp.training.checkpoint import RESULT_KEYS, load_state
from pipeline.nlp.training.chunked_trainer import run_chunked_training

CATS = ("Books", "Toys", "Video_Games")
N_PER_CAT = 400
CFG_TEXT = ("review_headline", "review_body")


# ----------------------------------------------------------------------------- dữ liệu giả
def _expected_text(h, b):
    parts = [x.strip() if isinstance(x, str) else "" for x in (h, b)]
    return " ".join(p for p in parts if p)


@pytest.fixture(scope="module")
def silver(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake") / "silver"
    rng = np.random.default_rng(0)
    for c in CATS:
        d = root / f"category={c}"
        if c == "Toys":
            d = d / "bucket=0"  # thư mục con: loader/shard phải đọc được
        d.mkdir(parents=True)
        n = N_PER_CAT
        df = pd.DataFrame({
            "review_id": [f"{c}-R{i}" for i in range(n)],
            "product_id": [f"{c}-P{i % 80}" for i in range(n)],
            "star_rating": rng.integers(1, 6, n).astype("int64"),
            "review_headline": [f"headline {i}" for i in range(n)],
            "review_body": [f"this is the review body number {i} for {c}" for i in range(n)],
        })
        df.loc[0, "star_rating"] = 0          # sao không hợp lệ
        df.loc[1, "star_rating"] = 6
        df.loc[2, ["review_headline", "review_body"]] = [None, None]   # không có văn bản
        df.loc[3, "product_id"] = None        # thiếu product_id
        df.loc[4, "review_id"] = None         # thiếu review_id
        df.to_parquet(d / "part-0.parquet", index=False)
    return root


def _valid_rows(silver_root: Path, min_chars=10) -> pd.DataFrame:
    frames = []
    for c in CATS:
        df = pd.concat([pd.read_parquet(f) for f in (silver_root / f"category={c}").rglob("*.parquet")])
        df["category"] = c
        frames.append(df)
    df = pd.concat(frames, ignore_index=True)
    df["text"] = [_expected_text(h, b) for h, b in zip(df["review_headline"], df["review_body"])]
    ok = (df["review_id"].notna() & df["product_id"].notna() & df["star_rating"].between(1, 5)
          & (df["text"].str.len() >= min_chars))
    return df[ok].reset_index(drop=True)


# ----------------------------------------------------------------------------- AC-010-01
def test_ac_010_01_labels_python_and_sql_agree():
    expected = {1: "negative", 2: "negative", 3: "neutral", 4: "positive", 5: "positive"}
    for star, label in expected.items():
        assert star_to_label(star) == label
        assert star_to_label(float(star)) == label
    con = duckdb.connect()
    for star, label in expected.items():
        sql_id = con.execute(f"SELECT {label_id_sql('s')} FROM (SELECT {star} AS s)").fetchone()[0]
        assert ID2LABEL[sql_id] == label
    for bad in (0, 6, 2.5, None, float("nan"), "abc"):
        with pytest.raises(ValueError):
            star_to_label(bad)


# ----------------------------------------------------------------------------- AC-010-02
def test_ac_010_02_split_is_deterministic_and_group_by_product():
    df = pd.DataFrame({"product_id": [f"P{i}" for i in range(5000)] * 3, "x": range(15000)})
    a, b = assign_split(df), assign_split(df)
    assert a["split"].tolist() == b["split"].tolist()
    assert a.groupby("product_id")["split"].nunique().max() == 1          # mỗi product đúng 1 split
    share = a.drop_duplicates("product_id")["split"].value_counts(normalize=True)
    assert abs(share["train"] - 0.8) < 0.03 and abs(share["val"] - 0.1) < 0.03 and abs(share["test"] - 0.1) < 0.03
    assert assign_split(df, seed=7)["split"].tolist() != a["split"].tolist()   # seed có tác dụng


# ----------------------------------------------------------------------------- AC-010-03
def test_ac_010_03_loader_deterministic_valid_and_nested(silver):
    a = load_silver_sample(silver, "Toys", 100, seed=1)          # Toys nằm trong thư mục con bucket=0
    b = load_silver_sample(silver, "Toys", 100, seed=1)
    c = load_silver_sample(silver, "Toys", 100, seed=2)
    assert a["review_id"].tolist() == b["review_id"].tolist()
    assert a["review_id"].tolist() != c["review_id"].tolist()
    assert len(a) == 100
    assert a["star_rating"].between(1, 5).all() and a["review_id"].notna().all() and a["product_id"].notna().all()
    assert (a["text"].str.len() >= 10).all() and set(a["category"]) == {"Toys"}
    assert a["review_id"].is_unique
    assert a["split"].tolist() == assign_split(a)["split"].tolist()       # split trong SQL khớp split.py
    with pytest.raises(FileNotFoundError):
        load_silver_sample(silver, "Khong_Ton_Tai", 10)


# ----------------------------------------------------------------------------- AC-010-04
def test_ac_010_04_sampler_no_product_leakage_and_manifest(silver, tmp_path):
    manifest = create_sample(silver, tmp_path / "sample", per_category=150, seed=3)
    sets = {n: pd.read_parquet(tmp_path / "sample" / f"{n}.parquet") for n in ("train", "val", "test")}
    products = {n: set(df["product_id"]) for n, df in sets.items()}
    assert not (products["train"] & products["val"]) and not (products["train"] & products["test"]) \
        and not (products["val"] & products["test"])
    assert sum(len(df) for df in sets.values()) == manifest["total_rows"] == 150 * len(CATS)
    assert set(manifest["categories"]) == set(CATS)
    assert manifest["splits"]["train"]["rows"] == len(sets["train"])
    assert "duckdb_version" in manifest and manifest["seed"] == 3
    saved = json.loads((tmp_path / "sample" / "manifest.json").read_text(encoding="utf-8"))
    assert saved["total_rows"] == manifest["total_rows"]


# ----------------------------------------------------------------------------- AC-010-05
@pytest.fixture(scope="module")
def shards(silver, tmp_path_factory):
    out = tmp_path_factory.mktemp("shards") / "sentiment_v1"
    manifest = build_shards(silver, out, num_shards=5, num_build=3, seed=42)
    return out, manifest


def _read_all(out: Path) -> pd.DataFrame:
    frames = []
    for f in out.glob("shard_id=*/split=*/*.parquet"):
        df = pq.read_table(f).to_pandas()
        df["shard_id"] = int(f.parent.parent.name.split("=")[1])
        df["split"] = f.parent.name.split("=")[1]
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def test_ac_010_05_shards_partition_rows_exactly_once(silver, shards):
    out, manifest = shards
    got = _read_all(out)
    valid = _valid_rows(silver)
    exp = assign_shard(valid, num_shards=5)
    exp = exp[exp["shard_id"] < 3]
    assert set(list_shards(out)) <= {0, 1, 2}                                    # chỉ build num_build shard
    assert got["review_id"].is_unique                                             # không dòng nào ở 2 shard
    assert set(got["review_id"]) == set(exp["review_id"])                         # bảo toàn dòng
    assert manifest["rows_total"] == len(exp) == len(got)
    assert set(got["category"]) == set(CATS)                                      # có cột category
    # đúng shard và đúng split theo định nghĩa duy nhất
    chk = assign_shard(got, num_shards=5)
    assert (chk["shard_id"] == got["shard_id"]).all()
    assert (assign_split(got)["split"] == got["split"]).all()
    assert (got.groupby("product_id")["split"].nunique() == 1).all()
    assert {"label", "text", "star_rating"} <= set(got.columns)
    assert manifest["duckdb_version"] and (out / "manifest.json").exists()
    assert not out.with_name(out.name + ".building").exists()


def test_ac_010_05b_shard_builder_refuses_overwrite_and_resumes(silver, tmp_path, monkeypatch):
    out = tmp_path / "s"
    calls = []
    real = shard_builder._build_one_category

    def flaky(con, glob, category, tmp, **kw):
        calls.append(category)
        if len(calls) == 2:
            raise RuntimeError("giả lập chết giữa chừng")
        return real(con, glob, category, tmp, **kw)

    monkeypatch.setattr(shard_builder, "_build_one_category", flaky)
    with pytest.raises(RuntimeError):
        build_shards(silver, out, num_shards=5, num_build=3, seed=42)
    assert not out.exists() and out.with_name("s.building").exists()
    monkeypatch.setattr(shard_builder, "_build_one_category", real)
    seen = []
    monkeypatch.setattr(shard_builder, "_build_one_category",
                        lambda con, glob, category, tmp, **kw: (seen.append(category), real(con, glob, category, tmp, **kw))[1])
    resumed = build_shards(silver, out, num_shards=5, num_build=3, seed=42)
    assert "Books" not in seen and set(seen) == {"Toys", "Video_Games"}          # category xong trước đó không build lại
    fresh = build_shards(silver, tmp_path / "fresh", num_shards=5, num_build=3, seed=42)
    assert resumed["shards"] == fresh["shards"] and resumed["rows_total"] == fresh["rows_total"]
    with pytest.raises(FileExistsError):
        build_shards(silver, out, num_shards=5, num_build=3, seed=42)


# ----------------------------------------------------------------------------- AC-010-06
def test_ac_010_06_chunk_reader_budget_and_determinism(shards):
    out, _ = shards
    sid = list_shards(out)[0]
    sp = shard_path(out, sid)
    full = read_shard(sp, "train")
    a = read_shard(sp, "train", max_rows=50, seed=1)
    b = read_shard(sp, "train", max_rows=50, seed=1)
    c = read_shard(sp, "train", max_rows=50, seed=2)
    assert a.num_rows == 50 < full.num_rows
    assert a.column("review_id").to_pylist() == b.column("review_id").to_pylist()
    assert a.column("review_id").to_pylist() != c.column("review_id").to_pylist()
    assert read_shard(sp, "train", columns=["review_id", "label"]).column_names == ["review_id", "label"]
    with pytest.raises(ChunkBudgetExceeded):
        read_shard(sp, "train", budget_gb=1e-9)
    val1 = read_fixed_split(out, "val", 40, seed=9)
    val2 = read_fixed_split(out, "val", 40, seed=9)
    assert val1.num_rows <= 40 and val1.column("review_id").to_pylist() == val2.column("review_id").to_pylist()
    with pytest.raises(FileNotFoundError):
        read_shard(sp, "khong_co")


# ----------------------------------------------------------------------------- AC-010-07
def _fake_shards(root: Path, n=6):
    for i in range(n):
        d = root / f"shard_id={i}" / "split=train"
        d.mkdir(parents=True)
        (d / "x.parquet").write_bytes(b"")
    return root


def _result(job, f1):
    return {"chunk_id": job.chunk_id, "rows_seen": job.rows_seen_before + 1000, "global_step": job.global_step + 10,
            "train_loss": 0.5, "val_macro_f1": f1, "val_accuracy": f1, "peak_ram_gb": 1.0, "peak_vram_gb": 1.0,
            "rows_per_sec": 100.0, "checkpoint_path": f"{job.out_dir}/ckpt_{job.chunk_id}"}


CFG = {"chunked_training": {"max_chunks": 5, "early_stop": {"patience": 2, "min_delta": 0.002}}}


def test_ac_010_07_orchestrator_order_resume_failure_and_state(tmp_path):
    shards_root = _fake_shards(tmp_path / "shards")
    out = tmp_path / "run"
    f1s = iter([0.60, 0.70, 0.80, 0.85, 0.90])
    seen = []

    def runner(job):
        seen.append((job.chunk_id, job.prev_checkpoint, job.global_step))
        if job.chunk_id == 2 and len(seen) == 3:
            raise RuntimeError("giả lập lỗi ở chunk 2")
        return _result(job, next(f1s))

    with pytest.raises(RuntimeError):
        run_chunked_training(CFG, shards_root, out, runner=runner)
    st = load_state(out)
    assert st.completed == [0, 1] and not st.stopped                              # chunk lỗi không bị đánh dấu xong
    seen.clear()
    summary = run_chunked_training(CFG, shards_root, out, runner=runner)
    assert [c for c, _, _ in seen] == [2, 3, 4]                                   # resume: bỏ qua chunk 0,1
    assert seen[0][1].endswith("ckpt_1") and seen[0][2] == 20                     # kế thừa checkpoint + global_step
    assert summary["completed"] == [0, 1, 2, 3, 4] and summary["best_val_macro_f1"] == 0.90
    assert [e["chunk_id"] for e in read_chunk_log(out / "chunk_log.jsonl")] == [0, 1, 2, 3, 4]
    json.loads((out / "state.json").read_text(encoding="utf-8"))                  # file state hợp lệ
    assert not list(out.glob("*.tmp"))
    # không có shard -> báo lỗi rõ ràng
    with pytest.raises(FileNotFoundError):
        run_chunked_training(CFG, tmp_path / "rong", tmp_path / "run2", runner=runner)
    # kết quả thiếu khóa bị từ chối
    from pipeline.nlp.training.chunked_trainer import ChunkFailed
    with pytest.raises(ChunkFailed):
        run_chunked_training(CFG, shards_root, tmp_path / "run3", runner=lambda job: {"chunk_id": job.chunk_id})
    assert set(RESULT_KEYS) >= {"val_macro_f1", "peak_ram_gb", "peak_vram_gb", "checkpoint_path"}


def test_ac_010_07b_orchestrator_early_stop(tmp_path):
    shards_root = _fake_shards(tmp_path / "shards", 8)
    f1s = iter([0.70, 0.75, 0.7501, 0.7502, 0.99, 0.99])
    calls = []
    cfg = {"chunked_training": {"max_chunks": 8, "early_stop": {"patience": 2, "min_delta": 0.002}}}

    def runner(job):
        calls.append(job.chunk_id)
        return _result(job, next(f1s))

    summary = run_chunked_training(cfg, shards_root, tmp_path / "run", runner=runner)
    assert calls == [0, 1, 2, 3] and summary["stopped"] and summary["stop_reason"] == "early_stop"


# ----------------------------------------------------------------------------- AC-010-08
def test_ac_010_08_early_stopping_compares_with_best_so_far():
    assert not should_stop([0.7, 0.8])                          # chưa đủ lịch sử
    assert not should_stop([0.70, 0.75, 0.80])                  # còn cải thiện
    assert should_stop([0.70, 0.80, 0.7001, 0.7002])            # hai chunk gần nhất không vượt điểm tốt nhất 0.80
    assert should_stop([0.70, 0.80, 0.79, 0.78])                # giảm điểm
    assert not should_stop([0.70, 0.80, 0.79, 0.85])            # chunk cuối vượt best một khoảng đủ lớn
    assert not should_stop([0.5] * 5, patience=0)


# ----------------------------------------------------------------------------- AC-010-09
def test_ac_010_09_baseline_learns_separable_toy_data():
    pytest.importorskip("sklearn")
    from pipeline.nlp.models.traditional_ml import train_and_evaluate

    rng = np.random.default_rng(1)
    vocab = {0: ["terrible", "awful", "broken", "refund", "waste"], 1: ["okay", "average", "fine", "decent", "so-so"],
             2: ["great", "excellent", "love", "perfect", "amazing"]}

    def make(n):
        y = rng.integers(0, 3, n)
        return [" ".join(rng.choice(vocab[k], 6)) + " item" for k in y], y.tolist()

    xt, yt = make(900)
    xe, ye = make(300)
    _, metrics = train_and_evaluate(xt, yt, xe, ye, {"tfidf": {"min_df": 1, "ngram_range": [1, 1]}})
    assert metrics["f1_macro"] >= 0.9


# ----------------------------------------------------------------------------- AC-010-10
def test_ac_010_10_dataset_item_is_collator_friendly():
    from pipeline.nlp.data.dataset import ReviewNLPDataset

    seen = {}

    def tok(text, truncation, max_length, padding):
        seen.update(text=text, truncation=truncation, max_length=max_length, padding=padding)
        ids = list(range(1, min(len(text.split()), max_length) + 1))
        return {"input_ids": ids, "attention_mask": [1] * len(ids)}

    ds = ReviewNLPDataset(["<b>Great</b>   product &amp; fast", "bad"], [2, 0], tokenizer=tok, max_length=128)
    item = ds[0]
    assert set(item) == {"input_ids", "attention_mask", "labels"} and item["labels"] == 2
    assert seen["padding"] is False and seen["max_length"] == 128 and seen["text"] == "Great product & fast"
    assert len(ds) == 2
    with pytest.raises(ValueError):
        ReviewNLPDataset(["a"], [1], tokenizer=None)


# ----------------------------------------------------------------------------- AC-010-11/12 (chờ hiện thực hoá)
@pytest.mark.xfail(reason="Chờ T-1009: train_one_chunk chưa hiện thực hoá", raises=NotImplementedError, strict=False)
def test_ac_010_11_train_one_chunk_reports_measured_resources():
    from pipeline.nlp.training.train_one_chunk import main

    main(["--job", "job.json"])
    raise AssertionError("Khi hiện thực hoá: kiểm result.json có peak_ram_gb/peak_vram_gb đo thật và đủ RESULT_KEYS")


@pytest.mark.xfail(reason="Chờ T-1010: SentimentPredictor chưa hiện thực hoá", raises=NotImplementedError, strict=False)
def test_ac_010_12_predictor_returns_three_probabilities():
    from pipeline.nlp.inference.predictor import SentimentPredictor

    out = SentimentPredictor().predict_batch(["great", ""])
    assert abs(out[0]["p_negative"] + out[0]["p_neutral"] + out[0]["p_positive"] - 1) < 1e-3

#!/usr/bin/env python3
# scripts/dev/refactor_spec010.py
"""Cập nhật và tinh gọn SPEC-010 (NLP) trên repo e-commerce-chatbox. Mặc định chỉ XEM TRƯỚC (dry-run).

Việc script làm:
  1. Ghi lại spec/plan/tasks/decisions (giữ AC, thêm AC cho chunked training), cấu hình gộp một file,
     các module dữ liệu/huấn luyện chunk/đánh giá/CLI viết lại bằng code thật, và bộ test AC-010.
  2. Xoá stub rỗng và file cũ đã bị thay thế (splitter.py, trainer.py, 4 yaml cũ, test rỗng, absa/, features/...).
  3. Dời script sinh khung cũ vào scripts/dev/legacy/; gỡ artifacts/ và experiments/ trong repo nếu đang rỗng.
  4. Thêm .gitignore, requirements-nlp.txt.

An toàn:
  - Chỉ ghi đè/xoá file là stub rỗng hoặc bản cũ do 2 script trước sinh ra (nhận diện bằng nội dung đặc trưng).
    File bạn đã tự sửa, kể cả file do script NÀY sinh ra rồi bạn hiện thực hoá (T-1009, T-1010...), được GIỮ NGUYÊN
    và báo lại; muốn ghi đè thì thêm --force. Chạy lại khi không có gì đổi thì mọi file báo OK.
  - Mọi file bị ghi đè hoặc xoá được sao lưu vào .refactor_backup/spec010-<thời gian>/.
  - Chạy lại nhiều lần an toàn (idempotent).

Cách dùng:
  python scripts/dev/refactor_spec010.py                      # xem trước
  python scripts/dev/refactor_spec010.py --apply              # thực thi
  python scripts/dev/refactor_spec010.py --apply --move-root-docs   # dời thêm roadmap_v8.*, testCase.ipynb
"""
from __future__ import annotations

import argparse
import ast
import datetime as dt
import re
import shutil
import sys
from pathlib import Path

MANAGED_MARK = "spec010-managed:"

# Chuỗi nhận diện bản cũ do 2 script trước sinh ra (để biết file chưa bị bạn sửa thành code riêng).
LEGACY_MARKERS: dict[str, list[str]] = {
    "specs/010-nlp-model-training/spec.md": ["SPEC-010: NLP Model Training"],
    "specs/010-nlp-model-training/plan.md": ["SPEC-010 Implementation Plan"],
    "specs/010-nlp-model-training/tasks.md": ["SPEC-010 Task Tracking"],
    "specs/010-nlp-model-training/decisions.md": ["SPEC-010 Architectural Decisions", "ADR-010: Cập nhật"],
    "configs/nlp/config.yaml": ['project_name: "e-commerce-nlp"', "task: sentiment_3class"],
    "configs/nlp/labels.yaml": ["sentiment_mapping:"],
    "configs/nlp/models.yaml": ['model_type: "logistic_regression"'],
    "configs/nlp/preprocessing.yaml": ["remove_html: true"],
    "configs/nlp/sampling.yaml": ["sample_size_per_category"],
    "pipeline/nlp/data/loader.py": ["load_silver_category_data", "load_silver_samples_duckdb"],
    "pipeline/nlp/data/sampler.py": ["stratify_sample_dataset", "product_group_split"],
    "pipeline/nlp/data/splitter.py": ["def split_dataset("],
    "pipeline/nlp/data/dataset.py": ['padding="max_length"', 'item = {"text": text}'],
    "pipeline/nlp/data/shard_builder.py": ["build_shards_from_silver"],
    "pipeline/nlp/data/chunk_reader.py": ["load_shard_chunk"],
    "pipeline/nlp/preprocessing/text_cleaner.py": ["vắn bản review"],
    "pipeline/nlp/training/trainer.py": ["NLPTrainer", "SentimentModelTrainer"],
    "pipeline/nlp/training/chunked_trainer.py": ["capture_output=True"],
    "pipeline/nlp/training/train_one_chunk.py": ["val_macro_f1", "Huấn luyện 1 chunk"],
    "pipeline/nlp/evaluation/learning_curve.py": ["parse_chunk_logs"],
    "pipeline/nlp/evaluation/metrics.py": ["Tính toán các chỉ số đánh giá F1-score"],
    "pipeline/nlp/models/traditional_ml.py": ["Mô hình Baseline Traditional ML"],
    "pipeline/nlp/inference/predictor.py": ["NLPPredictor", "T-1008: Tự hiện thực hóa"],
    "pipeline/nlp/pipeline.py": ["khởi tạo thành công"],
    "scripts/run_nlp_pipeline.py": ["import run_nlp_pipeline"],
    "tests/nlp/test_data_loader.py": ["load_silver_category_data"],
}

# Xoá nếu là stub rỗng hoặc bản cũ (file đã bị thay thế hoặc không còn vai trò).
DELETE_IF_LEGACY = [
    "pipeline/nlp/absa/__init__.py", "pipeline/nlp/absa/dataset.py",
    "pipeline/nlp/absa/evaluator.py", "pipeline/nlp/absa/label_schema.py",
    "pipeline/nlp/features/__init__.py", "pipeline/nlp/features/tfidf.py",
    "pipeline/nlp/preprocessing/text_normalizer.py", "pipeline/nlp/preprocessing/tokenizer.py",
    "pipeline/nlp/models/baseline.py", "pipeline/nlp/models/model_factory.py",
    "pipeline/nlp/data/splitter.py", "pipeline/nlp/training/trainer.py",
    "pipeline/nlp/evaluation/evaluator.py", "pipeline/nlp/evaluation/error_analysis.py",
    "configs/nlp/labels.yaml", "configs/nlp/models.yaml",
    "configs/nlp/preprocessing.yaml", "configs/nlp/sampling.yaml",
    "tests/nlp/test_absa_schema.py", "tests/nlp/test_baseline.py", "tests/nlp/test_inference.py",
    "tests/nlp/test_labels.py", "tests/nlp/test_preprocessing.py", "tests/nlp/test_sampling.py",
    "tests/nlp/test_splitter.py", "tests/nlp/test_data_loader.py",
]

MOVES = [
    ("scripts/setup_spec010_structure.py", "scripts/dev/legacy/setup_spec010_structure.py"),
    ("scripts/update_spec010_structure.py", "scripts/dev/legacy/update_spec010_structure.py"),
]
OPTIONAL_MOVES = [  # chỉ với --move-root-docs (có thể làm vỡ link trong README nếu bạn đang trỏ tới)
    ("roadmap_v8.md", "docs/roadmap/roadmap_v8.md"),
    ("roadmap_v8.html", "docs/roadmap/roadmap_v8.html"),
    ("testCase.ipynb", "notebooks/testCase.ipynb"),
]

ENSURE_INIT = [
    "pipeline/nlp", "pipeline/nlp/data", "pipeline/nlp/preprocessing", "pipeline/nlp/models",
    "pipeline/nlp/training", "pipeline/nlp/evaluation", "pipeline/nlp/inference", "tests/nlp",
]

# Thư mục dọn nếu chỉ còn rỗng/__pycache__ (sâu trước, nông sau).
PRUNE_DIRS = [
    "pipeline/nlp/absa", "pipeline/nlp/features",
    "artifacts/nlp/checkpoints", "artifacts/nlp/metadata", "artifacts/nlp/models", "artifacts/nlp/tokenizers",
    "artifacts/nlp", "artifacts",
    "experiments/nlp/comparisons", "experiments/nlp/reports", "experiments/nlp/runs", "experiments/nlp", "experiments",
]

GITIGNORE_BLOCK = """
# >>> spec010 >>>
artifacts/
experiments/nlp/
.refactor_backup/
# <<< spec010 <<<
"""

FILE_RE = re.compile(r"^=== FILE: (\S+) ===\n", re.M)


def payload_files() -> dict[str, str]:
    parts = FILE_RE.split(PAYLOAD)
    return {parts[i]: parts[i + 1] for i in range(1, len(parts), 2)}


def is_trivial_py(text: str) -> bool:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return False
    return all(
        isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant) and isinstance(n.value.value, str)
        for n in tree.body
    )


def classify(rel: str, text: str) -> str:
    if rel.endswith(".py") and is_trivial_py(text):
        return "stub"
    if MANAGED_MARK in text:
        return "managed"
    if any(m in text for m in LEGACY_MARKERS.get(rel, [])):
        return "legacy"
    return "custom"


def only_cache_or_empty(d: Path, ignore: set[Path] | None = None) -> bool:
    ignore = ignore or set()
    for p in d.rglob("*"):
        if p in ignore:
            continue
        if p.is_file() and not (p.suffix == ".pyc" and "__pycache__" in p.parts):
            return False
    return True


class Runner:
    def __init__(self, root: Path, apply: bool, force: bool):
        self.root, self.apply, self.force = root, apply, force
        self.backup_root = root / ".refactor_backup" / ("spec010-" + dt.datetime.now().strftime("%Y%m%d-%H%M%S"))
        self.counts: dict[str, int] = {}
        self.written: list[Path] = []
        self.pending: set[Path] = set()  # file sẽ bị xoá (để dry-run dự đoán đúng việc dọn thư mục)

    def say(self, tag: str, rel: str, note: str = "") -> None:
        self.counts[tag] = self.counts.get(tag, 0) + 1
        print(f"  [{tag:<6}] {rel}" + (f"  ({note})" if note else ""))

    def backup(self, rel: str) -> None:
        if not self.apply:
            return
        src = self.root / rel
        dst = self.backup_root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        if path.exists():
            old = path.read_text(encoding="utf-8")
            if old == text:
                return self.say("OK", rel, "không đổi")
            kind = classify(rel, old)
            if kind in ("custom", "managed") and not self.force:
                why = "khác bản của script (bạn đã hiện thực hoá/sửa, hoặc bản script cũ hơn)" if kind == "managed" else "bạn đã sửa file này"
                return self.say("KEEP", rel, f"{why}; dùng --force để ghi đè (có sao lưu)")
            self.backup(rel)
            self.say("WRITE", rel, f"ghi đè bản {kind}")
        else:
            self.say("NEW", rel)
        if self.apply:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
            self.written.append(path)

    def delete(self, rel: str) -> None:
        path = self.root / rel
        if not path.exists():
            return
        kind = classify(rel, path.read_text(encoding="utf-8"))
        if kind in ("custom", "managed") and not self.force:
            return self.say("KEEP", rel, "có nội dung riêng của bạn; dùng --force để xoá (có sao lưu)")
        self.backup(rel)
        self.say("DELETE", rel, kind)
        self.pending.add(path)
        if self.apply:
            path.unlink()

    def move(self, src: str, dst: str) -> None:
        s, d = self.root / src, self.root / dst
        if not s.exists():
            return
        if d.exists():
            return self.say("KEEP", src, f"đích đã tồn tại: {dst}")
        self.say("MOVE", src, f"-> {dst}")
        if self.apply:
            d.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(s), str(d))

    def prune(self, rel: str) -> None:
        d = self.root / rel
        if not d.is_dir():
            return
        if only_cache_or_empty(d, self.pending):
            self.say("RMDIR", rel + "/")
            if self.apply:
                shutil.rmtree(d)
        else:
            self.say("KEEP", rel + "/", "còn file bên trong, không xoá")

    def ensure_init(self, rel_dir: str) -> None:
        init = self.root / rel_dir / "__init__.py"
        if not init.exists():
            self.say("NEW", f"{rel_dir}/__init__.py")
            if self.apply:
                init.parent.mkdir(parents=True, exist_ok=True)
                init.write_text(f'"""{rel_dir.replace("/", ".")}"""\n', encoding="utf-8")

    def gitignore(self) -> None:
        path = self.root / ".gitignore"
        old = path.read_text(encoding="utf-8") if path.exists() else ""
        if ">>> spec010 >>>" in old:
            return self.say("OK", ".gitignore", "đã có khối spec010")
        self.say("WRITE", ".gitignore", "thêm khối artifacts/, experiments/nlp/, .refactor_backup/")
        if self.apply:
            path.write_text(old.rstrip("\n") + "\n" + GITIGNORE_BLOCK, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Cập nhật và tinh gọn SPEC-010", formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog=__doc__)
    ap.add_argument("--repo-root", default=".", help="thư mục gốc repo (mặc định: thư mục hiện tại)")
    ap.add_argument("--apply", action="store_true", help="thực thi (mặc định chỉ xem trước)")
    ap.add_argument("--force", action="store_true", help="ghi đè/xoá cả file bạn đã sửa (vẫn sao lưu)")
    ap.add_argument("--move-root-docs", action="store_true", help="dời roadmap_v8.*, testCase.ipynb vào docs/, notebooks/")
    args = ap.parse_args(argv)

    root = Path(args.repo_root).resolve()
    if not (root / "pipeline").is_dir() or not (root / "configs").is_dir():
        print(f"Không thấy pipeline/ và configs/ trong {root}. Chạy từ gốc repo hoặc dùng --repo-root.", file=sys.stderr)
        return 2
    print(("THỰC THI" if args.apply else "XEM TRƯỚC (dry-run)") + f" tại {root}\n")
    r = Runner(root, args.apply, args.force)

    print("1. Dời file về đúng chỗ")
    for src, dst in MOVES + (OPTIONAL_MOVES if args.move_root_docs else []):
        r.move(src, dst)
    print("2. Xoá stub rỗng và file cũ đã bị thay thế")
    for rel in DELETE_IF_LEGACY:
        r.delete(rel)
    print("3. Ghi tài liệu SDD, cấu hình, code và test")
    files = payload_files()
    for rel in sorted(files):
        r.write(rel, files[rel])
    for d in ENSURE_INIT:
        r.ensure_init(d)
    print("4. Dọn thư mục rỗng và .gitignore")
    for rel in PRUNE_DIRS:
        r.prune(rel)
    r.gitignore()

    bad = []
    for p in r.written:
        if p.suffix == ".py":
            try:
                ast.parse(p.read_text(encoding="utf-8"))
            except SyntaxError as exc:
                bad.append(f"{p}: {exc}")
    print("\nTổng kết: " + ", ".join(f"{k}={v}" for k, v in sorted(r.counts.items())))
    if bad:
        print("LỖI CÚ PHÁP trong file vừa ghi:\n  " + "\n  ".join(bad), file=sys.stderr)
        return 1
    if not args.apply:
        print("\nĐây mới là xem trước. Thêm --apply để thực thi. Nên commit git trước khi chạy.")
        return 0
    print(f"\nSao lưu file bị thay thế/xoá: {r.backup_root}")
    print("Bước tiếp theo:\n  pip install -r requirements-nlp.txt\n  pytest tests/spec/test_ac_010_nlp.py tests/nlp -q\n"
          "  pytest --collect-only -q tests/spec/test_ac_010_nlp.py | tail -3\n"
          "  git diff --stat -- pipeline/bronze pipeline/silver pipeline/gold configs/schemas   # phải trống")
    return 0


# ============================================================================
# PAYLOAD: nội dung các file sẽ được ghi. Không chỉnh tay phần dưới đây.
# ============================================================================
PAYLOAD = r'''
=== FILE: specs/010-nlp-model-training/spec.md ===
<!-- specs/010-nlp-model-training/spec.md · spec010-managed: v2 -->
# SPEC-010: Huấn luyện mô hình NLP cảm xúc review (v2)

## 1. Mục tiêu và phạm vi
- **Task A (trong phạm vi):** phân loại cảm xúc 3 lớp từ văn bản review. Nhãn yếu lấy từ `star_rating`: 1–2 → `negative`, 3 → `neutral`, 4–5 → `positive`.
- **Task B, ABSA (hoãn):** không có code cho đến khi có nguồn nhãn aspect (xem ADR-010-05). Số sao không được quy đổi thành cảm xúc theo khía cạnh.
- **Huấn luyện theo chunk:** đọc một phần dữ liệu trong ngân sách RAM, huấn luyện, ghi thông số, thoát tiến trình để giải phóng RAM/VRAM, rồi học tiếp ở chunk sau.
- **Ngoài phạm vi:** sửa hay chạy lại Bronze/Silver/Gold; embedding, RAG, web.

## 2. Hợp đồng dữ liệu
- Đầu vào: `<DATA_LAKE_PATH>/silver/category=<tên>/**/*.parquet`. Cột dùng: `review_id, product_id, star_rating` và các cột văn bản trong `data.text_fields`.
- Đầu ra (ngoài repo, dưới `NLP_ARTIFACT_PATH`, mặc định `<DATA_LAKE_PATH>/nlp`): `samples/`, `shards/`, `runs/`, `reports/`, `models/`.
- Schema mẫu và shard: `review_id, product_id, category, star_rating, label (0/1/2), text`. Shard nằm tại `shard_id=<k>/split=<train|val|test>/*.parquet`, kèm `manifest.json`.
- Split theo `hash(product_id)`, tỷ lệ 80/10/10: một sản phẩm thuộc đúng một split. Shard theo `hash(review_id) % num_shards`, trộn đều mọi category.

## 3. Yêu cầu chức năng
| ID | Yêu cầu |
|---|---|
| FR-010-01 | Ánh xạ nhãn ở một nơi (`data/labels.py`); sao ngoài [1,5] hoặc null bị loại ở bước đọc, không đoán. |
| FR-010-02 | Định nghĩa split và shard ở một nơi duy nhất (`data/split.py`, SQL); mọi module khác dùng lại. |
| FR-010-03 | Đọc Silver bằng DuckDB, không nạp cả category vào pandas; mẫu tất định `ORDER BY hash(review_id, seed) LIMIT n`; đọc cả thư mục con. |
| FR-010-04 | Shard builder chạy từng category một lượt COPY, resume theo category, chỉ build `max_chunks` shard, ghi manifest (có `duckdb_version`). |
| FR-010-05 | Chunk reader đọc bằng Arrow, tôn trọng `chunk_budget_gb`, `max_rows` ngẫu nhiên tất định; có tập val cố định tách khỏi train theo product. |
| FR-010-06 | Orchestrator chạy từng chunk trong một subprocess; ghi `chunk_log.jsonl` và `state.json` (ghi nguyên tử); resume bỏ qua chunk đã xong; dừng sớm theo macro-F1 so với điểm tốt nhất trước đó. |
| FR-010-07 | Worker trả `result.json` đủ `RESULT_KEYS`; `peak_ram_gb`, `peak_vram_gb` phải là số đo thật. Lịch LR dùng chung toàn bộ chunk (tiếp tục theo `global_step`). |
| FR-010-08 | Baseline TF-IDF + Logistic Regression huấn luyện trên mẫu nhỏ, ghi `metrics.json`. |
| FR-010-09 | `SentimentPredictor` là thư viện thuần Python (không import FastAPI), trả 3 xác suất. |

## 4. Yêu cầu phi chức năng
- NFR-010-01: RAM đỉnh khi huấn luyện ≤ 6GB; VRAM đỉnh ≤ 3.5GB (RTX 3050 4GB).
- NFR-010-02: không có số liệu giả; phần chưa làm phải `raise NotImplementedError("T-10xx")`.
- NFR-010-03: không sửa `pipeline/bronze`, `pipeline/silver`, `pipeline/gold`, `configs/schemas`.
- NFR-010-04: không hardcode đường dẫn; cấu hình ở một file `configs/nlp/config.yaml`.

## 5. Tiêu chí chấp nhận
Test nằm ở `tests/spec/test_ac_010_nlp.py`, tên hàm theo ID.

| AC | Tiêu chí | Trạng thái |
|---|---|---|
| AC-010-01 | Nhãn Python và SQL khớp; giá trị ngoài [1,5], null, NaN bị báo lỗi | Có test |
| AC-010-02 | Split tất định, mỗi product đúng một split, tỷ lệ ≈ 80/10/10, seed có tác dụng | Có test |
| AC-010-03 | Loader tất định theo seed, chỉ trả dòng hợp lệ, đọc được thư mục con, category thiếu → `FileNotFoundError` | Có test |
| AC-010-04 | Sampler: train/val/test không chung product; manifest đủ số liệu | Có test |
| AC-010-05 | Shard: mỗi dòng hợp lệ nằm đúng một shard, chỉ build `num_build` shard, có `category`, split/shard khớp định nghĩa, resume theo category, từ chối ghi đè | Có test |
| AC-010-06 | Chunk reader: `max_rows` tất định, vượt ngân sách → `ChunkBudgetExceeded`, val cố định | Có test |
| AC-010-07 | Orchestrator: thứ tự, resume, kế thừa checkpoint và `global_step`, lỗi không đánh dấu hoàn thành, state hợp lệ, dừng sớm | Có test |
| AC-010-08 | Dừng sớm so với điểm tốt nhất trước đó | Có test |
| AC-010-09 | Baseline đạt macro-F1 ≥ 0.9 trên dữ liệu tổng hợp tách được | Có test |
| AC-010-10 | Dataset trả item thân thiện với `DataCollatorWithPadding` (không có khóa chuỗi, `padding=False`) | Có test |
| AC-010-11 | `train_one_chunk` ghi kết quả với RAM/VRAM đo thật | xfail, chờ T-1009 |
| AC-010-12 | `SentimentPredictor`: 3 xác suất tổng bằng 1, text rỗng không làm sập lô | xfail, chờ T-1010 |
| AC-010-13 | Không có thay đổi trong Bronze/Silver/Gold (kiểm tay: `git diff --stat -- pipeline/bronze pipeline/silver pipeline/gold configs/schemas`) | Kiểm tay |
=== FILE: specs/010-nlp-model-training/plan.md ===
<!-- specs/010-nlp-model-training/plan.md · spec010-managed: v2 -->
# SPEC-010: Kế hoạch triển khai

## 1. Luồng dữ liệu
```text
Silver (category=*/**.parquet)
   ├─► sample  (DuckDB, mẫu nhỏ nhiều category) ─► samples/{train,val,test}.parquet ─► baseline TF-IDF + LogReg
   └─► shards  (từng category, shard = hash(review_id) % N, chỉ build max_chunks)
          └─► shard_id=k/split=*/   ─► orchestrator ─► [subprocess: train_one_chunk] × max_chunks
                                            │                 nạp checkpoint → train → eval val cố định → lưu → thoát
                                            └─► chunk_log.jsonl + state.json ─► learning curve / dừng sớm
```

## 2. Module (`pipeline/nlp/`)
| File | Vai trò |
|---|---|
| `paths.py`, `config.py` | Đường dẫn (env/settings) và đọc `configs/nlp/config.yaml` |
| `data/labels.py`, `data/split.py` | Nhãn và split/shard: định nghĩa duy nhất |
| `data/loader.py`, `data/sampler.py` | Mẫu nhỏ từ Silver bằng DuckDB |
| `data/shard_builder.py`, `data/chunk_reader.py` | Chia shard và đọc shard bằng Arrow trong ngân sách RAM |
| `data/dataset.py`, `preprocessing/text_cleaner.py` | Dataset dynamic padding, làm sạch nhẹ |
| `models/traditional_ml.py`, `models/transformer.py` | Baseline (có code), transformer (T-1009) |
| `training/checkpoint.py`, `training/chunked_trainer.py`, `training/train_one_chunk.py` | Hợp đồng/state, vòng điều phối, worker (T-1009) |
| `evaluation/metrics.py`, `evaluation/learning_curve.py` | Chỉ số, đường cong học, dừng sớm |
| `inference/predictor.py` | Suy luận (T-1010) |
| `pipeline.py`, `scripts/run_nlp_pipeline.py` | CLI: `sample`, `shards`, `baseline`, `train`, `curve` |

## 3. Cách chạy
```bash
pip install -r requirements-nlp.txt
pytest tests/spec/test_ac_010_nlp.py -q
python scripts/run_nlp_pipeline.py sample                 # mẫu nhỏ
python scripts/run_nlp_pipeline.py baseline               # baseline, ghi reports/baseline/metrics.json
python scripts/run_nlp_pipeline.py shards                 # chia shard (tốn đĩa, xem mục 4)
python scripts/run_nlp_pipeline.py train --run-name sentiment_v1   # cần T-1009
python scripts/run_nlp_pipeline.py curve --run-name sentiment_v1
```

## 4. Ngân sách tài nguyên
- Shard chứa lại văn bản của các review đã chọn (nén zstd). Dung lượng ≈ phần trăm review được chọn × dung lượng văn bản Silver. Với `num_shards=40`, `max_chunks=8` chỉ khoảng 1/5 dữ liệu được ghi. **Kiểm tra dung lượng ổ trống và đặt `duckdb.temp_directory` trước khi chạy `shards`.**
- `chunk_budget_gb` tính theo bộ nhớ của bảng Arrow, không phải dung lượng file Parquet.
- Tokenize trong DataLoader (không pre-tokenize cả chunk); `batch_size=16`, `grad_accum=2`, `max_seq_length=128`, fp16.

## 5. Mốc
- M1: nền dữ liệu (nhãn, split, loader, sampler, shard, chunk reader), có test.
- M2: baseline và báo cáo.
- M3: `train_one_chunk` (T-1009): nạp/lưu checkpoint, lịch LR chung, đo RAM/VRAM thật.
- M4: predictor và chấm điểm batch (T-1010, T-1011).
- M5: ABSA, chỉ khi có nguồn nhãn.
=== FILE: specs/010-nlp-model-training/tasks.md ===
<!-- specs/010-nlp-model-training/tasks.md · spec010-managed: v2 -->
# SPEC-010: Danh sách task

Trạng thái: **Sẵn sàng review** = code đã viết và có test, cần bạn chạy `pytest` và đọc diff; **Todo** = chưa làm; **Hoãn** = chờ điều kiện.

| Task | Nội dung | AC | Trạng thái |
|---|---|---|---|
| T-1001 | `labels.py`, `config.py`, `paths.py`, `configs/nlp/config.yaml` | AC-010-01 | Sẵn sàng review |
| T-1002 | `split.py`: định nghĩa split/shard duy nhất | AC-010-02 | Sẵn sàng review |
| T-1003 | `loader.py`, `sampler.py` (DuckDB, mẫu tất định) | AC-010-03, 04 | Sẵn sàng review |
| T-1004 | `shard_builder.py` (từng category, resume, chỉ build `max_chunks`) | AC-010-05 | Sẵn sàng review |
| T-1005 | `chunk_reader.py` (Arrow, ngân sách RAM, val cố định) | AC-010-06 | Sẵn sàng review |
| T-1006 | `chunked_trainer.py`, `checkpoint.py` (vòng chunk, state, resume, dừng sớm) | AC-010-07 | Sẵn sàng review |
| T-1007 | `learning_curve.py` (dừng sớm đúng, vẽ biểu đồ) | AC-010-08 | Sẵn sàng review |
| T-1008 | Baseline TF-IDF + LogReg, `dataset.py` | AC-010-09, 10 | Sẵn sàng review |
| T-1009 | `train_one_chunk.py` + `transformer.py`: checkpoint, lịch LR chung, val cố định, đo RAM/VRAM thật | AC-010-11 | Todo |
| T-1010 | `SentimentPredictor` | AC-010-12 | Todo |
| T-1011 | Chấm điểm batch ghi `gold/review_sentiment/` (resumable, DLQ) | (thêm AC) | Todo |
| T-1012 | ABSA | (thêm AC) | Hoãn: chờ nguồn nhãn aspect |
| T-1013 | Chạy thật: `sample` → `baseline` → `shards` → `train`; ghi kết quả vào `reports/` | AC-010-13 | Todo |
=== FILE: specs/010-nlp-model-training/decisions.md ===
<!-- specs/010-nlp-model-training/decisions.md · spec010-managed: v2 -->
# SPEC-010: Quyết định kiến trúc

## ADR-010-01: Đọc Silver bằng DuckDB
Đọc cả category vào pandas từng gây OOM. Mọi truy vấn lấy cột cần thiết và lọc ngay trong SQL; mẫu tất định bằng `ORDER BY hash(...) LIMIT n` (không dùng `USING SAMPLE BERNOULLI` vì chỉ nhận phần trăm).

## ADR-010-02: Một định nghĩa split duy nhất theo `hash(product_id)`
Trước đây có ba định nghĩa khác nhau (split ngẫu nhiên theo sao, md5 trong Python, `HASH` trong DuckDB), dễ gây rò rỉ giữa train và test. Nay chỉ `split.py` định nghĩa (SQL), mọi nơi dùng lại. `hash()` của DuckDB không đảm bảo ổn định giữa các phiên bản, nên split được ghi cố định vào dữ liệu đã build và manifest ghi `duckdb_version`.

## ADR-010-03: Shard theo từng category, chỉ build phần cần dùng
Một lệnh COPY toàn bộ ~110M dòng với PARTITION_BY vừa tốn RAM/đĩa tạm (từng gây lỗi ở Silver), vừa vượt giới hạn số file mở. Chạy từng category, ghi vào thư mục `.building`, resume bằng marker, chỉ build `max_chunks` shard đầu rồi mới đổi tên thành thư mục chính thức.

## ADR-010-04: Mỗi chunk một subprocess
`del` + `gc.collect()` không trả RAM cho hệ điều hành với pandas/pyarrow. Subprocess thoát thì RAM và VRAM được thu hồi hoàn toàn, đồng thời cho resume miễn phí. Orchestrator là nơi duy nhất ghi `chunk_log.jsonl` và `state.json`; worker chỉ trả file kết quả. Lịch LR dùng chung toàn bộ chunk để tránh khởi động lại warmup.

## ADR-010-05: ABSA hoãn
Dữ liệu chỉ có `star_rating`, không có nhãn khía cạnh. Mở lại khi chọn được nguồn nhãn (luật từ khoá, LLM gán, hay tập nhỏ gán tay) và định nghĩa cách đo.

## ADR-010-06: Artifact ngoài repo, một file cấu hình
Model, checkpoint, shard, báo cáo nằm dưới `NLP_ARTIFACT_PATH` (mặc định `<DATA_LAKE_PATH>/nlp`) vì nặng và ổ có hạn. Cấu hình gộp vào `configs/nlp/config.yaml`.

## ADR-010-07: Backbone và tham số cho RTX 3050 4GB
`sentence-transformers/all-MiniLM-L6-v2` (nhỏ, cùng họ model dự kiến cho embedding), `max_seq_length=128`, `batch_size=16`, `grad_accum=2`, fp16, dynamic padding.
=== FILE: configs/nlp/config.yaml ===
# configs/nlp/config.yaml
# spec010-managed: v1
# NGUỒN CẤU HÌNH DUY NHẤT cho SPEC-010. Đường dẫn dữ liệu KHÔNG khai báo ở đây:
# lấy từ DATA_LAKE_PATH (.env / configs.settings) và NLP_ARTIFACT_PATH (mặc định <DATA_LAKE_PATH>/nlp).
task: sentiment_3class
labels:
  negative: [1, 2]
  neutral: [3]
  positive: [4, 5]

data:
  text_fields: [review_headline, review_body]   # xác nhận theo schema Silver thực tế
  min_chars: 10
  split: {key: product_id, seed: 42, train: 0.8, val: 0.1, test: 0.1}

sampling:                       # mẫu nhỏ cho baseline / chạy thử
  per_category: 2000

duckdb:
  memory_limit: 3GB
  threads: 3
  # temp_directory: /đường/dẫn/ổ/còn/chỗ
  # max_temp_directory_size: 20GB

chunked_training:
  chunk_budget_gb: 2.5          # RAM cho dữ liệu của MỘT chunk (đo theo bộ nhớ, không phải dung lượng file)
  num_shards: 40                # tổng số shard của phép chia (quyết định kích thước mỗi shard)
  max_chunks: 8                 # chỉ build và huấn luyện tối đa N shard đầu
  epochs_per_chunk: 1
  isolate_process: true
  val_rows: 30000               # tập val cố định, lấy từ các shard
  early_stop: {metric: val_macro_f1, patience: 2, min_delta: 0.002}
  lr_schedule: {type: linear, warmup_steps: 500}   # lịch chung toàn bộ chunk, không khởi động lại mỗi chunk

baseline:
  tfidf: {ngram_range: [1, 2], max_features: 100000, min_df: 3, sublinear_tf: true}
  clf: {C: 4.0, max_iter: 300, class_weight: balanced}

model:
  backbone: sentence-transformers/all-MiniLM-L6-v2
  max_seq_length: 128

train:
  batch_size: 16
  grad_accum: 2
  lr: 5.0e-5
  weight_decay: 0.01
  fp16: true
  dynamic_padding: true
  dataloader_num_workers: 2
  vram_budget_gb: 3.5
  ram_budget_gb: 6.0
  seed: 42

inference:
  batch_size: 64
  fp16: true

absa:
  enabled: false                # hoãn: chưa có nguồn nhãn aspect (xem decisions.md, ADR-010-05)
=== FILE: requirements-nlp.txt ===
# requirements-nlp.txt
# spec010-managed: v1
# Phụ thuộc riêng cho SPEC-010, không đưa vào docker/requirement.txt (tránh phình image Airflow).
# Chưa pin phiên bản: chốt sau khi môi trường chạy ổn định.
# torch: cài theo hướng dẫn CUDA của PyTorch cho Python/driver đang dùng (kiểm wheel cho 3.11 vs 3.14).
duckdb
pyarrow
pandas
numpy
pyyaml
scikit-learn
joblib
matplotlib
torch
transformers
pytest
=== FILE: pipeline/nlp/config.py ===
# pipeline/nlp/config.py
# spec010-managed: v1
"""Đọc cấu hình NLP từ một file duy nhất: configs/nlp/config.yaml."""
from __future__ import annotations

from pathlib import Path

from pipeline.nlp.paths import REPO_ROOT

DEFAULT_CONFIG_PATH = REPO_ROOT / "configs" / "nlp" / "config.yaml"


def load_config(path: str | Path | None = None) -> dict:
    import yaml

    p = Path(path) if path else DEFAULT_CONFIG_PATH
    with p.open(encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if not isinstance(cfg, dict):
        raise ValueError(f"Cấu hình NLP không hợp lệ: {p}")
    return cfg
=== FILE: pipeline/nlp/data/chunk_reader.py ===
# pipeline/nlp/data/chunk_reader.py
# spec010-managed: v1
"""Đọc một shard thành bảng Arrow (không qua pandas) trong ngân sách RAM."""
from __future__ import annotations

import re
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


class ChunkBudgetExceeded(RuntimeError):
    """Dữ liệu của chunk lớn hơn ngân sách RAM đã khai báo."""


def list_shards(root: str | Path) -> list[int]:
    ids = []
    for p in Path(root).glob("shard_id=*"):
        m = re.fullmatch(r"shard_id=(\d+)", p.name)
        if m and p.is_dir():
            ids.append(int(m.group(1)))
    return sorted(ids)


def shard_path(root: str | Path, shard_id: int) -> Path:
    return Path(root) / f"shard_id={int(shard_id)}"


def _split_files(shard: str | Path, split: str) -> list[Path]:
    return sorted((Path(shard) / f"split={split}").glob("*.parquet"))


def read_shard(
    shard: str | Path,
    split: str = "train",
    *,
    columns: list[str] | None = None,
    max_rows: int | None = None,
    budget_gb: float | None = None,
    seed: int = 42,
) -> pa.Table:
    files = _split_files(shard, split)
    if not files:
        raise FileNotFoundError(f"Không có dữ liệu split={split} trong {shard}")
    counts = [pq.ParquetFile(f).metadata.num_rows for f in files]
    total = sum(counts)
    budget = None if budget_gb is None else budget_gb * 1024 ** 3

    if max_rows is not None and total > max_rows:
        rng = np.random.default_rng(seed)
        tables, cum_prev, alloc_prev = [], 0, 0
        for f, n in zip(files, counts):
            cum_prev += n
            alloc_cum = round(max_rows * cum_prev / total)
            take = min(n, alloc_cum - alloc_prev)
            alloc_prev = alloc_cum
            if take <= 0:
                continue
            t = pq.read_table(f, columns=columns)
            idx = np.sort(rng.choice(n, size=take, replace=False))
            tables.append(t.take(pa.array(idx)))
        table = pa.concat_tables(tables)
    else:
        if budget is not None:
            est = sum(pq.ParquetFile(f).metadata.row_group(i).total_byte_size
                      for f in files for i in range(pq.ParquetFile(f).metadata.num_row_groups))
            if est > budget:
                raise ChunkBudgetExceeded(f"Ước lượng {est/1024**3:.2f}GB > ngân sách {budget_gb}GB (shard {shard})")
        table = pa.concat_tables([pq.read_table(f, columns=columns) for f in files])

    if budget is not None and table.nbytes > budget:
        raise ChunkBudgetExceeded(f"Bảng {table.nbytes/1024**3:.2f}GB > ngân sách {budget_gb}GB (shard {shard})")
    return table


def read_fixed_split(
    root: str | Path,
    split: str,
    n_rows: int,
    *,
    columns: list[str] | None = None,
    seed: int = 42,
) -> pa.Table:
    """Tập val/test cố định: lấy lần lượt từ các shard cho đến đủ n_rows (tất định theo seed)."""
    parts, remaining = [], n_rows
    for sid in list_shards(root):
        if remaining <= 0:
            break
        try:
            t = read_shard(shard_path(root, sid), split, columns=columns, max_rows=remaining, seed=seed + sid)
        except FileNotFoundError:
            continue
        parts.append(t)
        remaining -= t.num_rows
    if not parts:
        raise FileNotFoundError(f"Không có dữ liệu split={split} trong {root}")
    return pa.concat_tables(parts)
=== FILE: pipeline/nlp/data/dataset.py ===
# pipeline/nlp/data/dataset.py
# spec010-managed: v1
"""Dataset cho transformer với dynamic padding: tokenize từng mẫu khi cần, KHÔNG pad ở đây.

Mỗi item chỉ gồm các khóa token (input_ids, attention_mask, ...) và "labels"; không có khóa chuỗi
để DataCollatorWithPadding gom batch được. Tokenizer nhận vào là callable kiểu HuggingFace.
"""
from __future__ import annotations

from pipeline.nlp.preprocessing.text_cleaner import clean_review_text


def _get(seq, idx):
    value = seq[idx]
    return value.as_py() if hasattr(value, "as_py") else value


class ReviewNLPDataset:
    def __init__(self, texts, labels=None, tokenizer=None, max_length: int = 128, clean: bool = True):
        if tokenizer is None:
            raise ValueError("Cần truyền tokenizer")
        if labels is not None and len(labels) != len(texts):
            raise ValueError("texts và labels phải cùng độ dài")
        self.texts, self.labels, self.tokenizer = texts, labels, tokenizer
        self.max_length, self.clean = max_length, clean

    def __len__(self) -> int:
        return len(self.texts)

    def __getitem__(self, idx: int) -> dict:
        text = _get(self.texts, idx)
        text = clean_review_text(text) if self.clean else str(text or "")
        enc = self.tokenizer(text, truncation=True, max_length=self.max_length, padding=False)
        item = {k: v for k, v in dict(enc).items()}
        if self.labels is not None:
            item["labels"] = int(_get(self.labels, idx))
        return item


def make_collator(tokenizer):
    from transformers import DataCollatorWithPadding

    return DataCollatorWithPadding(tokenizer)
=== FILE: pipeline/nlp/data/labels.py ===
# pipeline/nlp/data/labels.py
# spec010-managed: v1
"""Ánh xạ nhãn cảm xúc: 1-2 sao -> negative, 3 -> neutral, 4-5 -> positive.

Định nghĩa Python (star_to_label) và SQL (label_id_sql) phải khớp nhau; AC-010-01 kiểm điều này.
"""
from __future__ import annotations

LABELS = ("negative", "neutral", "positive")
LABEL2ID = {name: i for i, name in enumerate(LABELS)}
ID2LABEL = {i: name for name, i in LABEL2ID.items()}


def star_to_label(star) -> str:
    """Trả về nhãn chữ. Giá trị ngoài [1,5], không nguyên, null hoặc NaN -> ValueError."""
    try:
        value = float(star)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"star_rating không hợp lệ: {star!r}") from exc
    if not value.is_integer() or not 1 <= value <= 5:
        raise ValueError(f"star_rating ngoài [1,5]: {star!r}")
    value = int(value)
    if value <= 2:
        return "negative"
    if value == 3:
        return "neutral"
    return "positive"


def label_id_sql(star_col: str = "star_rating") -> str:
    """Biểu thức SQL DuckDB tương đương (giả định star đã lọc trong [1,5])."""
    return (
        f"(CASE WHEN {star_col} <= 2 THEN {LABEL2ID['negative']} "
        f"WHEN {star_col} = 3 THEN {LABEL2ID['neutral']} "
        f"ELSE {LABEL2ID['positive']} END)"
    )
=== FILE: pipeline/nlp/data/loader.py ===
# pipeline/nlp/data/loader.py
# spec010-managed: v1
"""Đọc mẫu nhỏ từ Silver bằng DuckDB (không nạp cả category vào pandas).

Mẫu tất định: ORDER BY hash(review_id || seed) LIMIT n, kết quả không phụ thuộc số luồng.
"""
from __future__ import annotations

import re
from pathlib import Path

import duckdb
import pandas as pd

from pipeline.nlp.data.labels import label_id_sql
from pipeline.nlp.data.split import split_sql

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DEFAULT_FIELDS = ("review_headline", "review_body")


def connect_duckdb(cfg: dict | None = None):
    cfg = cfg or {}
    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit='{cfg.get('memory_limit', '3GB')}'")
    con.execute(f"SET threads={int(cfg.get('threads', 3))}")
    if cfg.get("temp_directory"):
        con.execute("SET temp_directory='{}'".format(str(cfg["temp_directory"]).replace("'", "''")))
    if cfg.get("max_temp_directory_size"):
        try:
            con.execute(f"SET max_temp_directory_size='{cfg['max_temp_directory_size']}'")
        except duckdb.Error:  # phiên bản DuckDB cũ chưa có tuỳ chọn này
            pass
    return con


def list_categories(silver_dir: str | Path) -> list[str]:
    out = []
    for p in sorted(Path(silver_dir).glob("category=*")):
        if p.is_dir() and any(p.rglob("*.parquet")):
            out.append(p.name.split("=", 1)[1])
    return out


def category_glob(silver_dir: str | Path, category: str) -> str:
    d = Path(silver_dir) / f"category={category}"
    if not d.is_dir() or not any(d.rglob("*.parquet")):
        raise FileNotFoundError(f"Không có Parquet Silver cho category: {category} ({d})")
    return str(d / "**" / "*.parquet")


def text_sql(fields=DEFAULT_FIELDS) -> str:
    for f in fields:
        if not _IDENT.match(f):
            raise ValueError(f"Tên cột văn bản không hợp lệ: {f!r}")
    parts = ", ".join(f"NULLIF(TRIM(CAST({f} AS VARCHAR)), '')" for f in fields)
    return f"concat_ws(' ', {parts})"


def q(value: str) -> str:
    return value.replace("'", "''")


def load_silver_sample(
    silver_dir: str | Path,
    category: str,
    sample_size: int,
    *,
    min_chars: int = 10,
    seed: int = 42,
    fields=DEFAULT_FIELDS,
    split: tuple[float, float] = (0.8, 0.1),
    duckdb_cfg: dict | None = None,
) -> pd.DataFrame:
    """Mẫu hợp lệ của một category: review_id, product_id, category, star_rating, label, text, split."""
    glob = category_glob(silver_dir, category)
    sql = f"""
        SELECT review_id, product_id, category, star_rating, {label_id_sql('star_rating')} AS label,
               text, {split_sql('product_id', seed, split[0], split[1])} AS split
        FROM (
            SELECT review_id, product_id, '{q(category)}' AS category,
                   TRY_CAST(star_rating AS INTEGER) AS star_rating, {text_sql(fields)} AS text
            FROM read_parquet('{q(glob)}', union_by_name=true)
        )
        WHERE review_id IS NOT NULL AND product_id IS NOT NULL
          AND star_rating BETWEEN 1 AND 5 AND length(text) >= {int(min_chars)}
        ORDER BY hash(CAST(review_id AS VARCHAR) || ':{int(seed)}')
        LIMIT {int(sample_size)}
    """
    con = connect_duckdb(duckdb_cfg)
    try:
        return con.execute(sql).df()
    finally:
        con.close()
=== FILE: pipeline/nlp/data/sampler.py ===
# pipeline/nlp/data/sampler.py
# spec010-managed: v1
"""Tạo mẫu nhỏ nhiều category (train/val/test + manifest) cho baseline và chạy thử.

Split đến từ SQL trong split.py (một định nghĩa duy nhất), không tính lại bằng Python.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

import pandas as pd

from pipeline.nlp.data.loader import DEFAULT_FIELDS, list_categories, load_silver_sample


def create_sample(
    silver_dir: str | Path,
    out_dir: str | Path,
    *,
    categories: list[str] | None = None,
    per_category: int = 2000,
    min_chars: int = 10,
    seed: int = 42,
    fields=DEFAULT_FIELDS,
    split: tuple[float, float] = (0.8, 0.1),
    duckdb_cfg: dict | None = None,
) -> dict:
    out_dir = Path(out_dir)
    cats = categories or list_categories(silver_dir)
    frames, skipped = [], {}
    for cat in cats:
        try:
            frames.append(load_silver_sample(silver_dir, cat, per_category, min_chars=min_chars, seed=seed,
                                             fields=fields, split=split, duckdb_cfg=duckdb_cfg))
        except FileNotFoundError as exc:
            skipped[cat] = str(exc)
    if not frames:
        raise ValueError("Không đọc được category nào từ Silver")
    full = pd.concat(frames, ignore_index=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name in ("train", "val", "test"):
        part = full[full["split"] == name].reset_index(drop=True)
        part.to_parquet(out_dir / f"{name}.parquet", index=False)
        counts[name] = {
            "rows": int(len(part)),
            "by_label": {str(k): int(v) for k, v in part["label"].value_counts().sort_index().items()},
            "products": int(part["product_id"].nunique()),
        }
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "seed": seed, "per_category": per_category, "min_chars": min_chars,
        "split_strategy": "hash(product_id)", "duckdb_version": duckdb.__version__,
        "categories": [c for c in cats if c not in skipped], "skipped": skipped,
        "total_rows": int(len(full)), "splits": counts,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest
=== FILE: pipeline/nlp/data/shard_builder.py ===
# pipeline/nlp/data/shard_builder.py
# spec010-managed: v1
"""Chia Silver thành các shard trộn đều mọi category, để huấn luyện theo chunk.

Layout đầu ra: <out_dir>/shard_id=<k>/split=<train|val|test>/<category>__*.parquet + manifest.json
- Chạy theo TỪNG category (mỗi lượt một COPY) để RAM/đĩa tạm có trần.
- Chỉ build num_build shard đầu (thường = max_chunks), không build thừa.
- Resume theo category: mỗi category xong ghi marker trong thư mục .building.
"""
from __future__ import annotations

import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from pipeline.nlp.data.labels import label_id_sql
from pipeline.nlp.data.loader import DEFAULT_FIELDS, category_glob, connect_duckdb, list_categories, q, text_sql
from pipeline.nlp.data.split import shard_sql, split_sql


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_") or "x"


def _build_one_category(con, glob, category, tmp, *, num_shards, num_build, min_chars, seed, fields, split) -> int:
    sql = f"""
        SELECT review_id, product_id, category, star_rating, label, text, shard_id, split FROM (
            SELECT review_id, product_id, '{q(category)}' AS category, star_rating,
                   {label_id_sql('star_rating')} AS label, text,
                   {shard_sql('review_id', num_shards)} AS shard_id,
                   {split_sql('product_id', seed, split[0], split[1])} AS split
            FROM (
                SELECT review_id, product_id, TRY_CAST(star_rating AS INTEGER) AS star_rating,
                       {text_sql(fields)} AS text
                FROM read_parquet('{q(glob)}', union_by_name=true)
            )
            WHERE review_id IS NOT NULL AND product_id IS NOT NULL
              AND star_rating BETWEEN 1 AND 5 AND length(text) >= {int(min_chars)}
        ) WHERE shard_id < {int(num_build)}
    """
    con.execute(f"COPY ({sql}) TO '{q(str(tmp))}' (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (shard_id, split))")
    return 0


def _relocate(tmp: Path, work: Path, slug: str) -> int:
    rows = 0
    for f in sorted(tmp.glob("shard_id=*/split=*/*.parquet")):
        rows += pq.ParquetFile(f).metadata.num_rows
        dest = work / f.parent.parent.name / f.parent.name
        dest.mkdir(parents=True, exist_ok=True)
        shutil.move(str(f), str(dest / f"{slug}__{f.name}"))
    shutil.rmtree(tmp, ignore_errors=True)
    return rows


def build_shards(
    silver_dir: str | Path,
    out_dir: str | Path,
    *,
    num_shards: int = 40,
    num_build: int | None = None,
    min_chars: int = 10,
    seed: int = 42,
    fields=DEFAULT_FIELDS,
    split: tuple[float, float] = (0.8, 0.1),
    categories: list[str] | None = None,
    overwrite: bool = False,
    duckdb_cfg: dict | None = None,
) -> dict:
    out_dir = Path(out_dir)
    num_build = num_build or num_shards
    if not 1 <= num_build <= num_shards:
        raise ValueError("num_build phải nằm trong [1, num_shards]")
    if num_build * 3 > 90:
        raise ValueError("num_build quá lớn (>30): vượt giới hạn file mở đồng thời của DuckDB khi ghi PARTITION_BY")
    if out_dir.exists() and any(out_dir.iterdir()):
        if not overwrite:
            raise FileExistsError(f"{out_dir} đã có dữ liệu; dùng overwrite=True để build lại")
        shutil.rmtree(out_dir)
    work = out_dir.with_name(out_dir.name + ".building")
    work.mkdir(parents=True, exist_ok=True)

    cats = categories or list_categories(silver_dir)
    if not cats:
        raise FileNotFoundError(f"Không tìm thấy category nào trong {silver_dir}")

    per_category: dict[str, int] = {}
    con = connect_duckdb(duckdb_cfg)
    try:
        for cat in cats:
            slug = _slug(cat)
            marker = work / f".done_{slug}.json"
            if marker.exists():
                per_category[cat] = json.loads(marker.read_text(encoding="utf-8"))["rows"]
                continue
            glob = category_glob(silver_dir, cat)
            tmp = work / f"_tmp_{slug}"
            shutil.rmtree(tmp, ignore_errors=True)
            _build_one_category(con, glob, cat, tmp, num_shards=num_shards, num_build=num_build,
                                min_chars=min_chars, seed=seed, fields=fields, split=split)
            rows = _relocate(tmp, work, slug)
            marker.write_text(json.dumps({"category": cat, "rows": rows}), encoding="utf-8")
            per_category[cat] = rows
    finally:
        con.close()

    shards: dict[str, dict[str, int]] = {}
    for f in work.glob("shard_id=*/split=*/*.parquet"):
        sid = f.parent.parent.name.split("=", 1)[1]
        spl = f.parent.name.split("=", 1)[1]
        shards.setdefault(sid, {}).setdefault(spl, 0)
        shards[sid][spl] += pq.ParquetFile(f).metadata.num_rows
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "duckdb_version": duckdb.__version__,
        "params": {"num_shards": num_shards, "num_build": num_build, "min_chars": min_chars, "seed": seed,
                   "fields": list(fields), "split": list(split)},
        "rows_per_category": per_category,
        "rows_total": int(sum(per_category.values())),
        "shards": {k: shards[k] for k in sorted(shards, key=int)},
    }
    (work / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    for m in work.glob(".done_*.json"):
        m.unlink()
    work.rename(out_dir)
    return manifest
=== FILE: pipeline/nlp/data/split.py ===
# pipeline/nlp/data/split.py
# spec010-managed: v1
"""Định nghĩa DUY NHẤT cho (a) split train/val/test theo product_id, (b) gán shard theo review_id.

Mọi nơi khác (loader, sampler, shard_builder) chỉ được dùng các hàm trong file này.
Lưu ý: hash() của DuckDB không được đảm bảo ổn định giữa các phiên bản DuckDB. Vì vậy split/shard
được ghi cố định vào dữ liệu đã build, và manifest ghi lại duckdb_version.
"""
from __future__ import annotations

import duckdb
import pandas as pd

DEFAULT_SEED = 42


def split_sql(col: str = "product_id", seed: int = DEFAULT_SEED, train: float = 0.8, val: float = 0.1) -> str:
    t = round(train * 100)
    v = round((train + val) * 100)
    h = f"(hash(CAST({col} AS VARCHAR) || ':{int(seed)}') % 100)"
    return f"(CASE WHEN {h} < {t} THEN 'train' WHEN {h} < {v} THEN 'val' ELSE 'test' END)"


def shard_sql(col: str = "review_id", num_shards: int = 40) -> str:
    return f"CAST(hash(CAST({col} AS VARCHAR)) % {int(num_shards)} AS INTEGER)"


def _run(df: pd.DataFrame, select_expr: str, alias: str) -> pd.DataFrame:
    con = duckdb.connect()
    try:
        con.register("t", df)
        return con.execute(f"SELECT t.*, {select_expr} AS {alias} FROM t").df()
    finally:
        con.close()


def assign_split(df: pd.DataFrame, product_col: str = "product_id", seed: int = DEFAULT_SEED,
                 train: float = 0.8, val: float = 0.1) -> pd.DataFrame:
    """Thêm cột split cho DataFrame bằng đúng biểu thức SQL dùng khi build shard."""
    return _run(df, split_sql(product_col, seed, train, val), "split")


def assign_shard(df: pd.DataFrame, review_col: str = "review_id", num_shards: int = 40) -> pd.DataFrame:
    """Thêm cột shard_id cho DataFrame bằng đúng biểu thức SQL dùng khi build shard."""
    return _run(df, shard_sql(review_col, num_shards), "shard_id")
=== FILE: pipeline/nlp/evaluation/learning_curve.py ===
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
=== FILE: pipeline/nlp/evaluation/metrics.py ===
# pipeline/nlp/evaluation/metrics.py
# spec010-managed: v1
"""Chỉ số đánh giá phân loại: accuracy, macro-F1, weighted-F1, báo cáo theo lớp."""
from __future__ import annotations

from sklearn.metrics import accuracy_score, classification_report, f1_score


def compute_nlp_metrics(y_true, y_pred, labels=None) -> dict:
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "f1_macro": float(f1_score(y_true, y_pred, average="macro", labels=labels, zero_division=0)),
        "f1_weighted": float(f1_score(y_true, y_pred, average="weighted", labels=labels, zero_division=0)),
        "report": classification_report(y_true, y_pred, labels=labels, output_dict=True, zero_division=0),
    }
=== FILE: pipeline/nlp/inference/predictor.py ===
# pipeline/nlp/inference/predictor.py
# spec010-managed: v1
"""Suy luận cảm xúc 3 lớp (T-1010). Thư viện thuần Python, không import FastAPI. Chưa hiện thực hoá."""
from __future__ import annotations


class SentimentPredictor:
    def __init__(self, model_dir: str | None = None, device: str = "cpu"):
        self.model_dir = model_dir
        self.device = device

    def predict_batch(self, texts: list[str]) -> list[dict]:
        """Mỗi phần tử: label, p_negative, p_neutral, p_positive (tổng = 1), sentiment_score = p_pos - p_neg."""
        raise NotImplementedError("T-1010: nạp model một lần, suy luận theo lô, xử lý text rỗng/None không làm sập lô")
=== FILE: pipeline/nlp/models/traditional_ml.py ===
# pipeline/nlp/models/traditional_ml.py
# spec010-managed: v1
"""Baseline TF-IDF + Logistic Regression. Chạy trên mẫu (một chunk là dư), không cần học tăng dần."""
from __future__ import annotations

from pathlib import Path

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

from pipeline.nlp.evaluation.metrics import compute_nlp_metrics


def build_baseline_pipeline(cfg: dict | None = None) -> Pipeline:
    cfg = cfg or {}
    tf = cfg.get("tfidf", {})
    clf = cfg.get("clf", {})
    return Pipeline([
        ("tfidf", TfidfVectorizer(
            ngram_range=tuple(tf.get("ngram_range", (1, 2))),
            max_features=tf.get("max_features", 100000),
            min_df=tf.get("min_df", 3),
            sublinear_tf=tf.get("sublinear_tf", True),
        )),
        ("clf", LogisticRegression(
            C=clf.get("C", 4.0), max_iter=clf.get("max_iter", 300),
            class_weight=clf.get("class_weight", "balanced"), random_state=42,
        )),
    ])


def train_and_evaluate(train_texts, train_labels, eval_texts, eval_labels, cfg: dict | None = None):
    model = build_baseline_pipeline(cfg)
    model.fit(list(train_texts), list(train_labels))
    metrics = compute_nlp_metrics(list(eval_labels), model.predict(list(eval_texts)))
    return model, metrics


def save_baseline(model, path: str | Path) -> Path:
    import joblib

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, path)
    return path
=== FILE: pipeline/nlp/models/transformer.py ===
# pipeline/nlp/models/transformer.py
# spec010-managed: v1
"""Dựng model + tokenizer cho phân loại 3 lớp (T-1009). Chưa hiện thực hoá."""
from __future__ import annotations


def build_model_and_tokenizer(cfg: dict):
    raise NotImplementedError(
        "T-1009: dựng AutoModelForSequenceClassification(num_labels=3, id2label/label2id từ labels.py) "
        "và AutoTokenizer từ cfg['model']['backbone']"
    )
=== FILE: pipeline/nlp/paths.py ===
# pipeline/nlp/paths.py
# spec010-managed: v1
"""Đường dẫn dùng chung cho NLP, không hardcode.

Thứ tự: biến môi trường (DATA_LAKE_PATH, NLP_ARTIFACT_PATH) -> configs.settings.DATA_LAKE_PATH.
Artifact (shard, mẫu, model, checkpoint, báo cáo) nằm NGOÀI repo, dưới nlp_root().
"""
from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def data_lake_root() -> Path:
    env = os.environ.get("DATA_LAKE_PATH")
    if env:
        return Path(env)
    try:
        from configs.settings import DATA_LAKE_PATH  # type: ignore
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(
            "Không xác định được DATA_LAKE_PATH: đặt biến môi trường DATA_LAKE_PATH "
            "hoặc khai báo DATA_LAKE_PATH trong configs/settings.py"
        ) from exc
    return Path(DATA_LAKE_PATH)


def nlp_root() -> Path:
    env = os.environ.get("NLP_ARTIFACT_PATH")
    return Path(env) if env else data_lake_root() / "nlp"


def silver_dir() -> Path:
    return data_lake_root() / "silver"


def sample_dir(name: str = "sentiment_v1") -> Path:
    return nlp_root() / "samples" / name


def shards_dir(name: str = "sentiment_v1") -> Path:
    return nlp_root() / "shards" / name


def runs_dir(run_name: str) -> Path:
    return nlp_root() / "runs" / run_name


def reports_dir() -> Path:
    return nlp_root() / "reports"
=== FILE: pipeline/nlp/pipeline.py ===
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
=== FILE: pipeline/nlp/preprocessing/text_cleaner.py ===
# pipeline/nlp/preprocessing/text_cleaner.py
# spec010-managed: v1
"""Làm sạch nhẹ văn bản review cho transformer: giải mã HTML entity, bỏ thẻ HTML, gọn khoảng trắng.

Cố ý KHÔNG lowercase hay bỏ dấu câu: model tự xử lý, và biến đổi mạnh làm mất tín hiệu cảm xúc.
"""
from __future__ import annotations

import html
import re

_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def clean_review_text(text) -> str:
    if text is None or not isinstance(text, str):
        return ""
    text = html.unescape(text)
    text = _TAG.sub(" ", text)
    return _WS.sub(" ", text).strip()
=== FILE: pipeline/nlp/training/checkpoint.py ===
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
=== FILE: pipeline/nlp/training/chunked_trainer.py ===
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
=== FILE: pipeline/nlp/training/train_one_chunk.py ===
# pipeline/nlp/training/train_one_chunk.py
# spec010-managed: v1
"""Worker huấn luyện MỘT chunk (T-1009). Chưa hiện thực hoá: cố ý dừng thay vì ghi số liệu giả.

Hợp đồng khi hiện thực hoá:
 1. ChunkJob.load(--job). Nạp checkpoint trước (job.prev_checkpoint): trọng số, optimizer AdamW, scheduler.
 2. Đọc job.shard_dir bằng chunk_reader.read_shard(split="train", budget_gb=chunked_training.chunk_budget_gb).
    Tokenize trong DataLoader (dynamic padding), KHÔNG pre-tokenize cả chunk.
 3. Lịch LR dùng CHUNG toàn bộ chunk: tiếp tục từ job.global_step, tổng bước dự kiến theo job.total_chunks.
 4. Đánh giá trên tập val CỐ ĐỊNH (chunk_reader.read_fixed_split), lưu checkpoint mới (atomic).
 5. Ghi <out_dir>/chunks/chunk_<id>.result.json với đủ checkpoint.RESULT_KEYS, trong đó
    peak_ram_gb / peak_vram_gb phải đo thật (resource.getrusage, torch.cuda.max_memory_allocated).
"""
from __future__ import annotations


def main(argv: list[str] | None = None) -> None:
    raise NotImplementedError("T-1009: huấn luyện một chunk theo hợp đồng ở docstring của module này")


if __name__ == "__main__":
    main()
=== FILE: scripts/run_nlp_pipeline.py ===
#!/usr/bin/env python3
# scripts/run_nlp_pipeline.py
# spec010-managed: v1
"""Chạy SPEC-010 từ dòng lệnh: python scripts/run_nlp_pipeline.py {sample|shards|baseline|train|curve} ..."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.nlp.pipeline import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
=== FILE: tests/spec/test_ac_010_nlp.py ===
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
'''


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""
setup_spec010_structure.py

Script tự động tạo bộ khung cây thư mục, tệp cấu hình, tài liệu SDD (spec, plan, tasks, decisions),
mô-đun pipeline Python và bộ test tự động cho SPEC-010 (NLP Model Training & Evaluation).

Cách chạy:
    python3 setup_spec010_structure.py [--repo-root .] [--force]
"""

import sys
import argparse
from pathlib import Path

# -----------------------------------------------------------------------------
# SPECIFICATION & DOCUMENTATION TEMPLATES
# -----------------------------------------------------------------------------

SPEC_MD_CONTENT = """# SPEC-010: NLP Model Training & Evaluation Pipeline

## 1. Scope & Overview
SPEC-010 định nghĩa quy trình huấn luyện và đánh giá mô hình NLP đa nhiệm (Multi-task) cho dự án E-commerce Review Analytics:
- **Tác vụ 1**: Phân loại cảm xúc (Sentiment Classification) cấp Review (1-5 sao -> Positive/Neutral/Negative).
- **Tác vụ 2**: Aspect-Based Sentiment Analysis (ABSA) phân tích cảm xúc theo khía cạnh sản phẩm (Quality, Delivery, Price, Usability, Customer Service).

## 2. Key Requirements
- **FR-010-01**: Stratified Sampling từ dữ liệu Silver Parquet qua 37 ngành hàng Amazon với seed cố định (`seed=42`).
- **FR-010-02**: Baseline Traditional ML (TF-IDF + Logistic Regression / Linear SVM) đạt F1-macro >= 0.72.
- **FR-010-03**: Transformer Fine-Tuning (DistilBERT/RoBERTa-small) đạt F1-macro >= 0.82 trên tập test.
- **FR-010-04**: ABSA Model bóc tách khía cạnh và sentiment tương ứng với F1-macro >= 0.75.
- **FR-010-05**: Inference Contract tạo đầu ra có thể map ngược về `review_id` và `product_id`.

## 3. Non-Functional Requirements (NFR)
- **NFR-010-01**: RAM đỉnh trong quá trình training <= 8.0 GB.
- **NFR-010-02**: VRAM GPU đỉnh <= 3.5 GB (phù hợp RTX 3050 4GB).
- **NFR-010-03**: Tốc độ suy luận (Inference throughput) >= 200 reviews/second (batch=32).

## 4. Acceptance Criteria (AC)
- **AC-010-01**: Dataset loader đọc đúng Silver Parquet, phân chia Train/Val/Test (80/10/10) không rò rỉ review_id giữa các tập.
- **AC-010-02**: Stratified Sampler đảm bảo tỷ lệ phân bố 37 category và 5 mức star_rating tương đồng giữa các tập.
- **AC-010-03**: Training pipeline ghi vết đầy đủ log loss/metrics per epoch vào `artifacts/nlp/metadata/`.
- **AC-010-04**: Predictor export kết quả suy luận định dạng Parquet tương thích với Gold Layer Schema.
"""

PLAN_MD_CONTENT = """# SPEC-010 Implementation Plan

## 1. Architecture & Data Flow
```text
Silver Parquet (37 Cats) -> Stratified Sampler -> Train/Val/Test Split
                                                         │
                                ┌────────────────────────┴────────────────────────┐
                                ▼                                                 ▼
                     Baseline (TF-IDF + SVM)                          Transformer (DistilBERT)
                                │                                                 │
                                └────────────────────────┬────────────────────────┘
                                                         ▼
                                          Evaluator & Benchmark Report
                                                         │
                                                         ▼
                                           Inference Output (Gold-Ready)
```

## 2. Milestones
- **M0**: Setup bộ khung mô-đun, config YAML và test runner.
- **M1**: Data Loader & Stratified Sampler từ Silver Parquet.
- **M2**: Baseline Traditional ML Pipeline & Evaluation.
- **M3**: Fine-tuning Transformer Model (DistilBERT).
- **M4**: Aspect-Based Sentiment Analysis (ABSA) Submodule.
- **M5**: Model Artifacts Packaging & Gold Integration Contract.
"""

TASKS_MD_CONTENT = """# SPEC-010 Task Tracking

| Task ID | Component | Summary | Target AC | Priority | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| T-1001 | Data | Data Loader & Silver Parquet Reader | AC-010-01 | High | Todo |
| T-1002 | Data | Stratified Sampler & Group Splitter | AC-010-02 | High | Todo |
| T-1003 | Preproc | Text Cleaner & Tokenizer Wrapper | AC-010-01 | Medium | Todo |
| T-1004 | Feature | TF-IDF Feature Extractor | AC-010-02 | Medium | Todo |
| T-1005 | Model | Baseline Models (Naive/LogReg/SVM) | AC-010-02 | High | Todo |
| T-1006 | Model | Transformer Fine-Tuning Module | AC-010-03 | High | Todo |
| T-1007 | ABSA | Aspect Schema & ABSA Dataset Processor | AC-010-04 | Medium | Todo |
| T-1008 | Train | Trainer Loop & Checkpoint Manager | AC-010-03 | High | Todo |
| T-1009 | Eval | Metrics & Error Analysis Reporter | AC-010-03 | High | Todo |
| T-1010 | Infer | Predictor & Gold Schema Exporter | AC-010-04 | High | Todo |
"""

DECISIONS_MD_CONTENT = """# SPEC-010 Architectural Decisions (ADR)

## ADR-010-01: Framework Huấn luyện Mô hình
- **Quyết định**: Sử dụng PyTorch 2.x + HuggingFace Transformers + Scikit-Learn.
- **Lý do**: Đảm bảo nhẹ, kiểm soát bộ nhớ RAM/VRAM local tốt trên GPU 4GB VRAM.

## ADR-010-02: Chiến lược Lấy mẫu (Sampling Strategy)
- **Quyết định**: Lấy mẫu phân tầng 100,000 đến 300,000 bản ghi từ Silver layer thay vì nạp toàn bộ 109M reviews.
- **Lý do**: Tối ưu hóa thời gian huấn luyện và giữ vừa đệm RAM 8GB.
"""

# -----------------------------------------------------------------------------
# CONFIGURATION TEMPLATES
# -----------------------------------------------------------------------------

CONFIG_YAML = """# Config chung cho NLP Layer
project_name: "e-commerce-nlp"
seed: 42
data_lake_dir: "data"
artifacts_dir: "artifacts/nlp"
experiments_dir: "experiments/nlp"
device: "cuda" # 'cuda' hoặc 'cpu'
"""

SAMPLING_YAML = """# Cấu hình lấy mẫu phân tầng
sample_size_per_category: 5000
total_max_samples: 185000
stratify_columns:
  - "category"
  - "star_rating"
train_ratio: 0.8
val_ratio: 0.1
test_ratio: 0.1
random_seed: 42
"""

PREPROCESSING_YAML = """# Cấu hình làm sạch văn bản
lowercase: true
remove_html: true
normalize_whitespace: true
min_text_length: 10
max_text_length: 512
"""

LABELS_YAML = """# Ánh xạ nhãn Sentiment & ABSA
sentiment_mapping:
  1: "negative"
  2: "negative"
  3: "neutral"
  4: "positive"
  5: "positive"

aspects:
  - "quality"
  - "price"
  - "usability"
  - "delivery"
  - "service"
"""

MODELS_YAML = """# Cấu hình mô hình
baseline:
  model_type: "logistic_regression" # 'logistic_regression' hoặc 'linear_svm'
  max_features: 25000
  ngram_range: [1, 2]
  c_param: 1.0

transformer:
  model_name: "distilbert-base-uncased"
  batch_size: 32
  learning_rate: 2.0e-5
  epochs: 3
  weight_decay: 0.01
  max_seq_length: 256
"""

# -----------------------------------------------------------------------------
# PYTHON PIPELINE SKELETON CODE TEMPLATES
# -----------------------------------------------------------------------------

INIT_PY = '"""NLP Model Training & Evaluation Submodule."""\n'

LOADER_PY = '''"""
pipeline/nlp/data/loader.py

Nạp dữ liệu sạch từ tầng Silver Parquet.
"""

import logging
from pathlib import Path
import pandas as pd

logger = logging.getLogger("nlp_loader")

def load_silver_category_data(silver_dir: Path, category: str) -> pd.DataFrame:
    """Đọc tệp Silver Parquet cho một ngành hàng cụ thể."""
    cat_dir = silver_dir / f"category={category}"
    if not cat_dir.exists():
        logger.warning(f"Không tìm thấy thư mục Silver cho category: {category}")
        return pd.DataFrame()
    files = list(cat_dir.glob("*.parquet"))
    if not files:
        return pd.DataFrame()
    dfs = [pd.read_parquet(f) for f in files]
    return pd.concat(dfs, ignore_index=True)
'''

SAMPLER_PY = '''"""
pipeline/nlp/data/sampler.py

Lấy mẫu phân tầng (Stratified Sampling) giữ cân bằng category và star_rating.
"""

import pandas as pd

def stratify_sample_dataset(df: pd.DataFrame, samples_per_cat: int = 5000, seed: int = 42) -> pd.DataFrame:
    """Lấy mẫu phân tầng dựa trên nhóm category và star_rating."""
    if df.empty:
        return df
    return (
        df.groupby(["category", "star_rating"], group_keys=False)
        .apply(lambda x: x.sample(min(len(x), samples_per_cat // 5), random_state=seed))
        .reset_index(drop=True)
    )
'''

SPLITTER_PY = '''"""
pipeline/nlp/data/splitter.py

Chia tập dữ liệu Train/Val/Test đảm bảo không rò rỉ thông tin.
"""

from typing import Tuple
import pandas as pd
from sklearn.model_selection import train_test_split

def split_dataset(
    df: pd.DataFrame, train_size: float = 0.8, val_size: float = 0.1, seed: int = 42
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Chia dữ liệu thành 3 tập train, val, test."""
    test_size = 1.0 - train_size - val_size
    train_df, rem_df = train_test_split(df, test_size=(val_size + test_size), random_state=seed, stratify=df["star_rating"])
    val_ratio_adjusted = val_size / (val_size + test_size)
    val_df, test_df = train_test_split(rem_df, test_size=(1.0 - val_ratio_adjusted), random_state=seed, stratify=rem_df["star_rating"])
    return train_df, val_df, test_df
'''

DATASET_PY = '''"""
pipeline/nlp/data/dataset.py

PyTorch Dataset wrapper cho mô hình Transformer.
"""

from typing import Dict, Any
import torch
from torch.utils.data import Dataset

class ReviewNLPDataset(Dataset):
    """Dataset wrapper phục vụ PyTorch DataLoader."""
    def __init__(self, texts: list[str], labels: list[int], tokenizer, max_len: int = 256):
        self.texts = texts
        self.labels = labels
        self.tokenizer = tokenizer
        self.max_len = max_len

    def __len__(self) -> int:
        return len(self.texts)

    def __getitem__(self, idx: int) -> Dict[str, Any]:
        text = str(self.texts[idx])
        label = self.labels[idx]
        encoding = self.tokenizer(
            text,
            truncation=True,
            padding="max_length",
            max_length=self.max_len,
            return_tensors="pt",
        )
        item = {key: val.squeeze(0) for key, val in encoding.items()}
        item["labels"] = torch.tensor(label, dtype=torch.long)
        return item
'''

TEXT_CLEANER_PY = r'''"""
pipeline/nlp/preprocessing/text_cleaner.py

Làm sạch vắn bản review (xóa HTML, chuẩn hóa khoảng trắng).
"""

import re
import html

def clean_review_text(text: str) -> str:
    """Làm sạch chuỗi văn bản đánh giá."""
    if not text or not isinstance(text, str):
        return ""
    # Giải mã mã hóa HTML
    text = html.unescape(text)
    # Loại bỏ thẻ HTML
    text = re.sub(r"<[^>]+>", " ", text)
    # Chuẩn hóa khoảng trắng
    text = re.sub(r"\s+", " ", text).strip()
    return text
'''

TRADITIONAL_ML_PY = '''"""
pipeline/nlp/models/traditional_ml.py

Mô hình Baseline Traditional ML (TF-IDF + Logistic Regression / Linear SVM).
"""

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

def build_baseline_pipeline(max_features: int = 25000, c_param: float = 1.0) -> Pipeline:
    """Tạo Pipeline Scikit-Learn cho mô hình Baseline."""
    return Pipeline([
        ("tfidf", TfidfVectorizer(max_features=max_features, ngram_range=(1, 2))),
        ("clf", LogisticRegression(C=c_param, max_iter=1000, random_state=42))
    ])
'''

TRAINER_PY = '''"""
pipeline/nlp/training/trainer.py

Vòng lặp Huấn luyện (Training Loop) & Lưu Checkpoint.
"""

import logging
from pathlib import Path

logger = logging.getLogger("nlp_trainer")

class NLPTrainer:
    """Quản lý tiến trình huấn luyện mô hình."""
    def __init__(self, model, config: dict, output_dir: Path):
        self.model = model
        self.config = config
        self.output_dir = output_dir

    def train_epoch(self, dataloader):
        """Thực thi 1 epoch huấn luyện."""
        logger.info("Bắt đầu train epoch...")
        return {"loss": 0.25, "accuracy": 0.88}
'''

METRICS_PY = '''"""
pipeline/nlp/evaluation/metrics.py

Tính toán các chỉ số đánh giá F1-score, Precision, Recall, Accuracy.
"""

from sklearn.metrics import classification_report, f1_score, accuracy_score

def compute_nlp_metrics(y_true, y_pred) -> dict:
    """Tính các metric đánh giá hiệu năng."""
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "f1_macro": float(f1_score(y_true, y_pred, average="macro")),
        "f1_weighted": float(f1_score(y_true, y_pred, average="weighted")),
        "report": classification_report(y_true, y_pred, output_dict=True),
    }
'''

PREDICTOR_PY = '''"""
pipeline/nlp/inference/predictor.py

Thực thi dự đoán suy luận cho dữ liệu mới và xuất đầu ra.
"""

import pandas as pd

class NLPPredictor:
    """Dự đoán nhãn Sentiment & Aspect cho danh sách reviews."""
    def __init__(self, model, tokenizer=None):
        self.model = model
        self.tokenizer = tokenizer

    def predict_batch(self, df: pd.DataFrame) -> pd.DataFrame:
        """Dự đoán cho một DataFrame chứa cột review_body."""
        df = df.copy()
        df["predicted_sentiment"] = "positive"
        df["confidence"] = 0.95
        return df
'''

MAIN_PIPELINE_PY = '''"""
pipeline/nlp/pipeline.py

Trục chính điều phối toàn bộ vòng đời NLP (Data -> Train -> Eval -> Export).
"""

import logging
from pathlib import Path

logger = logging.getLogger("nlp_pipeline")

def run_nlp_pipeline(config_path: Path):
    """Chạy toàn bộ NLP Pipeline từ CLI hoặc Airflow."""
    logger.info(f"Bắt đầu NLP Pipeline với cấu hình: {config_path}")
    print("✨ SPEC-010 NLP Pipeline khởi tạo thành công!")

if __name__ == "__main__":
    run_nlp_pipeline(Path("configs/nlp/config.yaml"))
'''

RUN_SCRIPT_PY = '''#!/usr/bin/env python3
"""
scripts/run_nlp_pipeline.py

Script dòng lệnh điều phối NLP Pipeline cho SPEC-010.
"""

import sys
from pathlib import Path

project_root = Path(__file__).resolve().parent.parent
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from pipeline.nlp.pipeline import run_nlp_pipeline

if __name__ == "__main__":
    run_nlp_pipeline(project_root / "configs" / "nlp" / "config.yaml")
'''

TEST_DATA_LOADER_PY = '''"""
tests/nlp/test_data_loader.py

Kiểm thử unit test cho nạp dữ liệu Silver Parquet.
"""

from pipeline.nlp.data.loader import load_silver_category_data
from pathlib import Path

def test_load_silver_category_data_empty():
    df = load_silver_category_data(Path("non_existing_dir"), "Wireless")
    assert df.empty
'''

TEST_EVAL_PY = '''"""
tests/nlp/test_evaluation.py

Kiểm thử các hàm tính toán metric.
"""

from pipeline.nlp.evaluation.metrics import compute_nlp_metrics

def test_compute_nlp_metrics():
    y_true = [1, 2, 0, 1]
    y_pred = [1, 2, 0, 0]
    res = compute_nlp_metrics(y_true, y_pred)
    assert "f1_macro" in res
    assert res["accuracy"] == 0.75
'''

# -----------------------------------------------------------------------------
# DIRECTORY MAP & FILE CREATION MATRIX
# -----------------------------------------------------------------------------

FILES_MANIFEST = {
    # Specs & SDD Docs
    "specs/010-nlp-model-training/spec.md": SPEC_MD_CONTENT,
    "specs/010-nlp-model-training/plan.md": PLAN_MD_CONTENT,
    "specs/010-nlp-model-training/tasks.md": TASKS_MD_CONTENT,
    "specs/010-nlp-model-training/decisions.md": DECISIONS_MD_CONTENT,

    # Configs
    "configs/nlp/config.yaml": CONFIG_YAML,
    "configs/nlp/sampling.yaml": SAMPLING_YAML,
    "configs/nlp/preprocessing.yaml": PREPROCESSING_YAML,
    "configs/nlp/labels.yaml": LABELS_YAML,
    "configs/nlp/models.yaml": MODELS_YAML,

    # Core Pipeline Python Modules
    "pipeline/nlp/__init__.py": INIT_PY,
    "pipeline/nlp/data/__init__.py": INIT_PY,
    "pipeline/nlp/data/loader.py": LOADER_PY,
    "pipeline/nlp/data/sampler.py": SAMPLER_PY,
    "pipeline/nlp/data/splitter.py": SPLITTER_PY,
    "pipeline/nlp/data/dataset.py": DATASET_PY,
    
    "pipeline/nlp/preprocessing/__init__.py": INIT_PY,
    "pipeline/nlp/preprocessing/text_cleaner.py": TEXT_CLEANER_PY,
    "pipeline/nlp/preprocessing/text_normalizer.py": '"""Text Normalizer."""\n',
    "pipeline/nlp/preprocessing/tokenizer.py": '"""Tokenizer Wrapper."""\n',

    "pipeline/nlp/features/__init__.py": INIT_PY,
    "pipeline/nlp/features/tfidf.py": '"""TF-IDF Feature Extractor."""\n',

    "pipeline/nlp/models/__init__.py": INIT_PY,
    "pipeline/nlp/models/baseline.py": '"""Baseline Dummy Classifier."""\n',
    "pipeline/nlp/models/traditional_ml.py": TRADITIONAL_ML_PY,
    "pipeline/nlp/models/transformer.py": '"""Transformer Fine-Tuning Module."""\n',
    "pipeline/nlp/models/model_factory.py": '"""Model Factory."""\n',

    "pipeline/nlp/training/__init__.py": INIT_PY,
    "pipeline/nlp/training/trainer.py": TRAINER_PY,
    "pipeline/nlp/training/checkpoint.py": '"""Checkpoint Manager."""\n',

    "pipeline/nlp/evaluation/__init__.py": INIT_PY,
    "pipeline/nlp/evaluation/metrics.py": METRICS_PY,
    "pipeline/nlp/evaluation/evaluator.py": '"""Evaluator Module."""\n',
    "pipeline/nlp/evaluation/error_analysis.py": '"""Error Analysis Reporter."""\n',

    "pipeline/nlp/inference/__init__.py": INIT_PY,
    "pipeline/nlp/inference/predictor.py": PREDICTOR_PY,

    "pipeline/nlp/absa/__init__.py": INIT_PY,
    "pipeline/nlp/absa/label_schema.py": '"""ABSA Label Schema."""\n',
    "pipeline/nlp/absa/dataset.py": '"""ABSA Dataset Processor."""\n',
    "pipeline/nlp/absa/evaluator.py": '"""ABSA Evaluator."""\n',

    "pipeline/nlp/pipeline.py": MAIN_PIPELINE_PY,

    # Tests
    "tests/nlp/__init__.py": INIT_PY,
    "tests/nlp/test_data_loader.py": TEST_DATA_LOADER_PY,
    "tests/nlp/test_sampling.py": '"""Test Sampling."""\n',
    "tests/nlp/test_preprocessing.py": '"""Test Preprocessing."""\n',
    "tests/nlp/test_labels.py": '"""Test Labels."""\n',
    "tests/nlp/test_splitter.py": '"""Test Splitter."""\n',
    "tests/nlp/test_baseline.py": '"""Test Baseline."""\n',
    "tests/nlp/test_evaluation.py": TEST_EVAL_PY,
    "tests/nlp/test_inference.py": '"""Test Inference."""\n',
    "tests/nlp/test_absa_schema.py": '"""Test ABSA Schema."""\n',

    # Runner Script
    "scripts/run_nlp_pipeline.py": RUN_SCRIPT_PY,
}

DIRS_TO_CREATE = [
    "specs/010-nlp-model-training",
    "configs/nlp",
    "pipeline/nlp/data",
    "pipeline/nlp/preprocessing",
    "pipeline/nlp/features",
    "pipeline/nlp/models",
    "pipeline/nlp/training",
    "pipeline/nlp/evaluation",
    "pipeline/nlp/inference",
    "pipeline/nlp/absa",
    "artifacts/nlp/models",
    "artifacts/nlp/tokenizers",
    "artifacts/nlp/checkpoints",
    "artifacts/nlp/metadata",
    "experiments/nlp/runs",
    "experiments/nlp/reports",
    "experiments/nlp/comparisons",
    "tests/nlp",
    "scripts",
]

def main():
    parser = argparse.ArgumentParser(description="Tạo bộ khung tự động cho SPEC-010 (NLP Model Training)")
    parser.add_argument("--repo-root", type=str, default=".", help="Đường dẫn gốc của repository dự án")
    parser.add_argument("--force", action="store_true", help="Ghi đè nếu tệp đã tồn tại")
    args = parser.parse_args()

    root = Path(args.repo_root).resolve()
    print(f"🚀 Bắt đầu tạo bộ khung SPEC-010 tại: {root}")

    # 1. Tạo các thư mục
    created_dirs = 0
    for d in DIRS_TO_CREATE:
        dir_path = root / d
        if not dir_path.exists():
            dir_path.mkdir(parents=True, exist_ok=True)
            created_dirs += 1
    print(f"📁 Đã tạo {created_dirs} thư mục.")

    # 2. Tạo các tệp
    created_files = 0
    skipped_files = 0
    for rel_path, content in FILES_MANIFEST.items():
        file_path = root / rel_path
        file_path.parent.mkdir(parents=True, exist_ok=True)
        if file_path.exists() and not args.force:
            skipped_files += 1
            continue
        file_path.write_text(content, encoding="utf-8")
        created_files += 1

    print(f"📄 Đã sinh {created_files} tệp mã nguồn/cấu hình (bỏ qua {skipped_files} tệp đã có).")
    print("✅ HOÀN THẤT THIẾT LẬP BỘ KHUNG DỰ ÁN CHO SPEC-010!")

if __name__ == "__main__":
    main()

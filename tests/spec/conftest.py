from pathlib import Path

import pandas as pd
import pytest

from pipeline.bronze.processor import read_tsv_in_chunks


FIXTURE_PATH = (
    Path(__file__).resolve().parents[1]
    / "fixtures"
    / "amazon_reviews_us_Electronics_v1_00.tsv"
)


@pytest.fixture
def bronze_fixture_path() -> Path:
    return FIXTURE_PATH


@pytest.fixture
def bronze_edge_case_df(bronze_fixture_path: Path) -> pd.DataFrame:
    return pd.concat(
        list(read_tsv_in_chunks(str(bronze_fixture_path))),
        ignore_index=True,
    )

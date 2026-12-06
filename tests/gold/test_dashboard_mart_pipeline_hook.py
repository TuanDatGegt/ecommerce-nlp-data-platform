from pathlib import Path
from unittest.mock import Mock

from pipeline.gold import pipeline


def test_full_gold_pipeline_builds_dashboard_marts_from_configured_roots(
    monkeypatch,
) -> None:
    storage = Mock()
    storage.get_full_path.side_effect = lambda path: Path("/scratch/data") / path
    monkeypatch.setattr(pipeline, "validate_environment", lambda: None)
    monkeypatch.setattr(pipeline, "PipelineStorage", lambda: storage)
    monkeypatch.setattr(pipeline, "discover_silver_categories", lambda _storage: ["Tiny"])
    monkeypatch.setattr(
        pipeline,
        "run_category_pipeline",
        lambda *_args, **_kwargs: {"status": "skipped", "category": "Tiny"},
    )
    monkeypatch.setattr(pipeline, "_is_complete", lambda _paths: True)
    monkeypatch.setattr(pipeline, "load_manifest", lambda: {})
    consolidate = Mock()
    build_marts = Mock(return_value=[{"category": "Tiny", "reviews": 2, "products": 1}])
    monkeypatch.setattr(pipeline, "consolidate_global_dashboard_tables", consolidate)
    monkeypatch.setattr(pipeline, "build_dashboard_marts", build_marts)

    pipeline.run_pipeline()

    consolidate.assert_called_once_with(storage)
    build_marts.assert_called_once_with(
        silver_root=Path("/scratch/data/silver"),
        gold_root=Path("/scratch/data/gold"),
        with_review_text_terms=False,
        with_review_detail=False,
    )


def test_consolidate_only_also_rebuilds_dashboard_marts(monkeypatch) -> None:
    storage = Mock()
    storage.get_full_path.side_effect = lambda path: Path("/scratch/data") / path
    monkeypatch.setattr(pipeline, "validate_environment", lambda: None)
    monkeypatch.setattr(pipeline, "PipelineStorage", lambda: storage)
    consolidate = Mock()
    build_marts = Mock(return_value=[{"category": "Tiny", "reviews": 2, "products": 1}])
    monkeypatch.setattr(pipeline, "consolidate_global_dashboard_tables", consolidate)
    monkeypatch.setattr(pipeline, "build_dashboard_marts", build_marts)

    pipeline.run_pipeline(consolidate_only=True)

    consolidate.assert_called_once_with(storage)
    build_marts.assert_called_once_with(
        silver_root=Path("/scratch/data/silver"),
        gold_root=Path("/scratch/data/gold"),
        with_review_text_terms=False,
        with_review_detail=False,
    )

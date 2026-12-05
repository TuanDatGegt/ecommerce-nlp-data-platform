## utils/checkpoint.py
import json
import os
from pathlib import Path
from uuid import uuid4
from configs.settings import MANIFEST_PATH


def load_manifest(manifest_path: str | Path | None = None) -> dict:
    manifest_file = Path(manifest_path or MANIFEST_PATH)
    if not manifest_file.exists():
        return {}

    with open(manifest_file, "r", encoding="utf-8") as f:
        return json.load(f)


def save_manifest(manifest: dict, manifest_path: str | Path | None = None) -> None:
    manifest_file = Path(manifest_path or MANIFEST_PATH)
    manifest_file.parent.mkdir(parents=True, exist_ok=True)

    temp_file = manifest_file.with_name(
        f"{manifest_file.name}.{os.getpid()}.{uuid4().hex}.tmp"
    )
    try:
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=4, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp_file, manifest_file)
    finally:
        temp_file.unlink(missing_ok=True)


def is_processed(file_name):
    manifest = load_manifest()
    return manifest.get(file_name, False)


def mark_processed(file_name):
    manifest = load_manifest()
    manifest[file_name] = True
    save_manifest(manifest)


# Alias tương thích cả load_checkpoint / save_checkpoint lẫn load_manifest / save_manifest
load_checkpoint = load_manifest
save_checkpoint = save_manifest

## utils/checkpoint.py
import json
import os
from pathlib import Path
from configs.settings import MANIFEST_PATH


def load_manifest():
    manifest_file = Path(MANIFEST_PATH)
    if not manifest_file.exists():
        return {}

    try:
        with open(manifest_file, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_manifest(manifest):
    manifest_file = Path(MANIFEST_PATH)
    manifest_file.parent.mkdir(parents=True, exist_ok=True)

    with open(manifest_file, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=4, ensure_ascii=False)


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

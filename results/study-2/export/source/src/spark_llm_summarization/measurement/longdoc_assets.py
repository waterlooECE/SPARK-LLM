"""Pinned, separate model assets for the local LongDocFACTScore pilot."""

import hashlib
import json
from pathlib import Path
import urllib.request
import zipfile

from ..artifacts import file_sha256

UPSTREAM_SOURCE_SHA256 = (
    "6098e025908444732f635b2fb3809535cd8237caab8ac03cf992e155055db625"
)
MODEL_PINS = {
    "embedding": {
        "repository": "sentence-transformers/bert-base-nli-mean-tokens",
        "revision": "160a52b38a51ae87295ec3eabcf11755e5d27a8d",
        "weights": "model.safetensors",
    },
    "bart": {
        "repository": "facebook/bart-large",
        "revision": "cb48c1365bd826bd521f650dc2e0940aee54720c",
        "weights": "pytorch_model.bin",
    },
}
PUNKT_URL = (
    "https://raw.githubusercontent.com/nltk/nltk_data/gh-pages/"
    "packages/tokenizers/punkt_tab.zip"
)
PUNKT_SHA256 = "e57f64187974277726a3417ca6f181ec5403676c717672eef6a748a7b20e0106"


def download_assets(directory: Path) -> dict:
    """Download public pinned weights and tokenizer data into a dedicated cache.

    This is the only evaluator operation that permits network access. It does
    not read experiment inputs or the project's personal server configuration.
    """
    from huggingface_hub import snapshot_download

    directory = directory.resolve()
    if (directory / "assets.json").exists():
        return verify_assets(directory)

    directory.mkdir(parents=True, exist_ok=True)
    for name, pin in MODEL_PINS.items():
        snapshot_download(
            pin["repository"],
            revision=pin["revision"],
            local_dir=directory / name,
            cache_dir=directory / "download-cache",
            allow_patterns=["*.json", "*.txt", pin["weights"]],
            ignore_patterns=["onnx/*", "openvino/*"],
            max_workers=2,
            token=False,
        )

    archive = directory / "punkt_tab.zip"
    if not archive.exists():
        with urllib.request.urlopen(PUNKT_URL, timeout=60) as response:
            archive.write_bytes(response.read())

    if file_sha256(archive) != PUNKT_SHA256:
        raise ValueError("Sentence-tokenizer download differs from the pinned hash")

    tokenizer_root = directory / "nltk_data" / "tokenizers"
    with zipfile.ZipFile(archive) as bundle:
        for member in bundle.infolist():
            target = (tokenizer_root / member.filename).resolve()
            if not target.is_relative_to(tokenizer_root.resolve()):
                raise ValueError("Unsafe path in sentence-tokenizer archive")
        bundle.extractall(tokenizer_root)

    files = {}
    for name in ("embedding", "bart", "nltk_data"):
        for path in sorted((directory / name).rglob("*")):
            if path.is_file() and ".cache" not in path.parts:
                files[path.relative_to(directory).as_posix()] = file_sha256(path)

    manifest = dict(
        format_version=1,
        models=MODEL_PINS,
        punkt_archive_sha256=PUNKT_SHA256,
        files=files,
    )
    (directory / "assets.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return verify_assets(directory)


def verify_assets(directory: Path) -> dict:
    """Verify the saved asset inventory before loading an offline scorer."""
    directory = directory.resolve()
    manifest = json.loads((directory / "assets.json").read_text())
    if (
        manifest.get("format_version") != 1
        or manifest.get("models") != MODEL_PINS
        or manifest.get("punkt_archive_sha256") != PUNKT_SHA256
        or not manifest.get("files")
    ):
        raise ValueError("Evaluator assets do not match the pinned model identities")

    required = {f"{name}/{pin['weights']}" for name, pin in MODEL_PINS.items()}
    required.add("nltk_data/tokenizers/punkt_tab/english/ortho_context.tab")
    if not required <= set(manifest["files"]):
        raise ValueError("Evaluator asset inventory is incomplete")

    for name, expected in manifest["files"].items():
        path = (directory / name).resolve()
        if not path.is_relative_to(directory) or file_sha256(path) != expected:
            raise ValueError(f"Evaluator asset changed: {name}")

    return manifest


def text_sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()

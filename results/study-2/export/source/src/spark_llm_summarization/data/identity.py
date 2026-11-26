"""Pinned dataset and tokenizer metadata shared by CPU preparation commands."""

from importlib import metadata


def dataset_identity(config: dict) -> dict:
    """Return the pinned source corpus identity recorded in workload manifests."""
    return {
        key: config["dataset"][key] for key in ("name", "config", "split", "revision")
    }


def tokenizer_identity(config: dict) -> dict:
    """Bind source token counts to the configured model and installed tokenizer."""
    versions = {name: metadata.version(name) for name in ("transformers", "tokenizers")}
    for name, version in versions.items():
        if version != config["runtime"]["packages"][name]:
            raise ValueError(
                f"Expected {name} {config['runtime']['packages'][name]}, found {version}"
            )

    return {
        "name": config["model"]["name"],
        "revision": config["model"]["revision"],
        "add_special_tokens": False,
        "packages": versions,
    }

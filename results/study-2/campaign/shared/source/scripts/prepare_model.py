"""Fetch the pinned Qwen assets before diagnostic or measured runs."""

import argparse

from huggingface_hub import snapshot_download

from spark_llm_summarization.config import load_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/default.toml")
    args = parser.parse_args()
    config = load_config(args.config)
    print(
        snapshot_download(
            config["model"]["name"],
            revision=config["model"]["revision"],
            cache_dir=config["cache"]["model_dir"] or None,
            allow_patterns=["*.json", "*.safetensors", "*.txt", "*.model", "*.jinja"],
        )
    )


if __name__ == "__main__":
    main()

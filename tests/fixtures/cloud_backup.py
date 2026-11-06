"""Filesystem cloud storage for controller tests, without network access."""

from pathlib import Path
import shutil

from spark_llm_summarization.experiments.result_backup import BackupError


class LocalCloud:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.calls = []

    def __call__(self, operation, source, destination, *flags):
        self.calls.append((operation, str(source), str(destination)))
        if ":" in str(source):
            source = self.directory / str(source).split(":", 1)[1]
            shutil.copytree(source, destination, dirs_exist_ok=True)
            return

        source = Path(source)
        destination = self.directory / destination.split(":", 1)[1]
        for path in source.rglob("*"):
            if not path.is_file():
                continue

            target = destination / path.relative_to(source)
            if operation == "copy":
                if target.exists() and target.read_bytes() != path.read_bytes():
                    raise BackupError("Immutable fixture cloud object changed")

                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, target)
            elif operation == "check":
                if not target.is_file() or target.read_bytes() != path.read_bytes():
                    raise BackupError("Fixture cloud verification failed")
            else:
                raise AssertionError(f"Unexpected cloud operation: {operation}")

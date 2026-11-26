"""Reuse frozen attempt validation only while its complete evidence is unchanged."""

from contextlib import contextmanager
from importlib import metadata
import os
from pathlib import Path
import sys
import tempfile
import time

from spark_llm_summarization.artifacts import (
    file_sha256,
    fingerprint,
    json_bytes,
    read_json,
)
from spark_llm_summarization.experiments.bundles import result_file_signatures


def _write_record(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=".validation-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(json_bytes(record))

        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _evidence_checksums(attempt):
    signatures = result_file_signatures(attempt)
    checksums = {name: file_sha256(attempt / name) for name in signatures}
    if result_file_signatures(attempt) != signatures:
        raise ValueError("Attempt evidence changed while checksumming")

    return signatures, checksums


def _validator_sources():
    """Bind receipts to the package actually imported by this checkpoint process."""
    import spark_llm_summarization

    package = Path(spark_llm_summarization.__file__).resolve().parent
    return {
        path.relative_to(package).as_posix(): file_sha256(path)
        for path in sorted(package.rglob("*.py"))
    }


class AttemptValidationCache:
    """Keep validation receipts outside campaigns, never cached measurement values.

    Every lookup hashes the complete attempt inventory. Receipts also bind the
    frozen plan, condition, cache implementation and validator environment.
    Missing or malformed receipts require the original validator again.
    """

    def __init__(
        self,
        campaign: Path,
        directory: Path,
        implementation_sha256: str,
        *,
        full_audit: bool = False,
    ):
        self.campaign = Path(campaign).resolve()
        self.directory = Path(directory).resolve()
        if self.directory.is_relative_to(self.campaign):
            raise ValueError("Validation receipts must remain outside frozen campaigns")

        self.full_audit = full_audit
        if "RAW_CACHE_SOURCE" in globals():
            namespace = {"__name__": "checkpoint_raw_cache"}
            exec(globals()["RAW_CACHE_SOURCE"], namespace)
            raw_cache_type = namespace["RawResultCache"]
        else:
            from spark_llm_summarization.experiments.raw_cache import RawResultCache

            raw_cache_type = RawResultCache

        self.raw_cache = raw_cache_type(self.campaign.parent, self.campaign.name)
        self.validator_identity = fingerprint(
            dict(
                implementation_sha256=implementation_sha256,
                package_source_sha256=fingerprint(_validator_sources()),
                python=sys.version,
                platform=sys.platform,
                packages=sorted(
                    (distribution.metadata["Name"], distribution.version)
                    for distribution in metadata.distributions()
                    if distribution.metadata["Name"]
                ),
            )
        )
        self.statistics = dict(
            validator_identity=self.validator_identity,
            full_audit=full_audit,
            cache_hits=0,
            full_validations=0,
            hash_seconds=0.0,
            full_validation_seconds=0.0,
            receipt_write_failures=0,
        )

    def store_record(self, path, record):
        """An unavailable optimization must not invalidate fully checked evidence."""
        try:
            _write_record(path, record)
        except OSError:
            self.statistics["receipt_write_failures"] += 1

    def _checksums(self, attempt):
        started = time.monotonic()
        try:
            return _evidence_checksums(attempt)
        finally:
            self.statistics["hash_seconds"] += time.monotonic() - started

    def _validate(self, validator, directory, plan, condition, attempt):
        self.statistics["full_validations"] += 1
        started = time.monotonic()
        try:
            return validator(directory, plan, condition, attempt)
        finally:
            self.statistics["full_validation_seconds"] += time.monotonic() - started

    def validate(self, validator, directory, plan, condition, attempt):
        """Return original metrics after a checksum hit or full frozen validation."""
        attempt = Path(attempt)
        with self.raw_cache.locked():
            record = self.raw_cache.record(attempt.parent.name)
            if record is not None:
                relative = attempt.relative_to(self.campaign).as_posix()
                if (
                    not self.full_audit
                    and record["validators"].get(relative) == self.validator_identity
                ):
                    self.statistics["cache_hits"] += 1
                    return read_json(attempt / "result/metrics.json")

            with self.raw_cache.materialize_run(attempt.parent.name):
                return self._validate_present(
                    validator, directory, plan, condition, attempt
                )

    def _validate_present(self, validator, directory, plan, condition, attempt):
        attempt = Path(attempt)
        if any(
            path.is_symlink()
            for path in (attempt, attempt.parent, attempt.parent.parent)
        ):
            raise ValueError(
                "Attempt validation requires original directories, without links"
            )

        directory, attempt = Path(directory).resolve(), Path(attempt).resolve()
        if directory != self.campaign or not attempt.is_relative_to(
            directory / "attempts"
        ):
            raise ValueError("Attempt validation cache belongs to a different campaign")

        status_path = attempt / "status.json"
        status = read_json(status_path) if status_path.is_file() else {}
        closed = status.get("success") is True and not status.get("interrupted")
        if not closed or (attempt / "exclusion.json").exists():
            return self._validate(validator, directory, plan, condition, attempt)

        signatures, checksums = self._checksums(attempt)
        relative = attempt.relative_to(directory).as_posix()
        expected = dict(
            format_version=1,
            validated=True,
            validator_identity=self.validator_identity,
            campaign_plan_sha256=fingerprint(plan),
            condition_sha256=fingerprint(condition),
            attempt=relative,
            evidence_sha256=fingerprint(checksums),
        )
        receipt = self.directory / (fingerprint(expected) + ".json")
        try:
            previous = read_json(receipt)
        except (OSError, ValueError):
            previous = None

        if not self.full_audit and previous == expected:
            metrics = read_json(attempt / "result/metrics.json")
            if result_file_signatures(attempt) != signatures:
                raise ValueError("Attempt evidence changed while reusing validation")

            self.statistics["cache_hits"] += 1
            return metrics

        metrics = self._validate(validator, directory, plan, condition, attempt)
        _, checked = self._checksums(attempt)
        if checksums != checked:
            raise ValueError("Attempt evidence changed during full validation")

        self.store_record(receipt, expected)
        return metrics


@contextmanager
def cached_validation(
    campaign: Path,
    directory: Path,
    *,
    implementation_sha256: str,
    full_audit: bool = False,
):
    """Memoize the loaded frozen validator without modifying its retained source.

    This context is used only inside isolated checkpoint subprocesses. Offline
    analysis and direct validation retain their uncached behavior.
    """
    from spark_llm_summarization.experiments import analysis, runner

    cache = AttemptValidationCache(
        campaign, directory, implementation_sha256, full_audit=full_audit
    )
    original = runner.validate_attempt
    analysis_validator = analysis.validate_attempt
    original_records = analysis._load_run_records

    def validate(directory, plan, condition, attempt):
        return cache.validate(
            original,
            directory,
            read_json(Path(directory) / "plan.json"),
            condition,
            attempt,
        )

    def load_records(directory, plan, conditions):
        runs, attempts = [], []
        for run in plan["order"]:
            with cache.raw_cache.locked():
                record = cache.raw_cache.record(run["run_id"])
                if (
                    record is not None
                    and not full_audit
                    and record["validators"]
                    and all(
                        identity == cache.validator_identity
                        for identity in record["validators"].values()
                    )
                ):
                    runs.append(record["run_record"])
                    attempts.extend(record["attempt_records"])
                    continue

                with cache.raw_cache.materialize_run(run["run_id"]):
                    rows, history = original_records(
                        directory, {**plan, "order": [run]}, conditions
                    )
                    runs.extend(rows)
                    attempts.extend(history)

        return runs, attempts

    runner.validate_attempt = validate
    analysis.validate_attempt = validate
    analysis._load_run_records = load_records
    try:
        yield cache
    finally:
        runner.validate_attempt = original
        analysis.validate_attempt = analysis_validator
        analysis._load_run_records = original_records
        cache.store_record(cache.directory / "last-operation.json", cache.statistics)

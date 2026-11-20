"""Copy compatible completed 14B evidence without repeating accepted GPU work."""

from pathlib import Path
import shutil

from ..artifacts import file_sha256, read_json, write_new
from .bundles import result_file_signatures
from .calibration import saved_software, software_signature, validate_capacity
from .runner import load_campaign


def reuse_admission_result(
    original: Path,
    directory: Path,
    *,
    campaign: Path,
    config: Path,
    capacity: bool,
) -> Path:
    """Require exact controls/software and a terminal successful original job."""
    original = original.resolve()
    finish = original.parent / "queue/finish.json"
    if not finish.is_file():
        raise ValueError("Reused evidence lacks a terminal queue receipt")

    terminal = read_json(finish)
    if terminal.get("exit_code") != 0 or terminal.get("cleanup_complete") is not True:
        raise ValueError("Reused queue work did not finish successfully and cleanly")

    frozen = load_campaign(campaign)
    expected_config = read_json(config)
    if read_json(original / "resolved-config.json") != expected_config:
        raise ValueError("Reused evidence has different configuration controls")

    if saved_software(original) != software_signature(frozen["files"]):
        raise ValueError("Reused evidence has different retained software")

    if any(
        (original / name).exists() for name in ["failure.json", "analysis-failure.json"]
    ):
        raise ValueError("Reused evidence contains a failure marker")

    if capacity:
        proof = read_json(original / "capacity.json")
        if proof.get("success") is not True:
            raise ValueError("Reused capacity proof was not successful")
        validate_capacity(proof, expected_config)
    else:
        accepted = read_json(original / "accepted.json")
        analyzed = read_json(original / "analysis-complete.json")
        calibration = campaign / frozen["calibration"]["path"]
        if (
            accepted.get("success") is not True
            or accepted.get("mode") != "calibration"
            or analyzed.get("success") is not True
        ):
            raise ValueError("Reused pilot was not completely accepted and analyzed")
        if read_json(original / "input-manifest.json") != read_json(calibration):
            raise ValueError("Reused pilot uses another calibration selection")

    hashes = {
        name: file_sha256(original / name) for name in result_file_signatures(original)
    }
    receipt = dict(
        format_version=1,
        original=str(original),
        capacity=capacity,
        target_config_sha256=file_sha256(config),
        original_queue_finish_sha256=file_sha256(finish),
        result_sha256=hashes,
    )
    status = original.parent / "status.json"
    if status.is_file():
        receipt["original_status_sha256"] = file_sha256(status)

    saved = directory / "reuse.json"
    result = directory / "result"
    if saved.is_file():
        if read_json(saved) != receipt:
            raise ValueError("The saved reuse binding changed")
    else:
        if directory.exists():
            raise ValueError("An incomplete reuse copy needs review before continuing")
        directory.mkdir(parents=True)
        shutil.copytree(original, result)
        if status.is_file():
            shutil.copyfile(status, directory / "status.json")
        write_new(saved, receipt)

    if set(result_file_signatures(result)) != set(hashes):
        raise ValueError("Reused result file inventory changed")
    for name, expected in hashes.items():
        if (
            file_sha256(result / name) != expected
            or file_sha256(original / name) != expected
        ):
            raise ValueError(f"Reused result bytes changed: {name}")

    if status.is_file():
        expected = receipt["original_status_sha256"]
        if file_sha256(directory / "status.json") != expected:
            raise ValueError("The copied original attempt status changed")

    return result

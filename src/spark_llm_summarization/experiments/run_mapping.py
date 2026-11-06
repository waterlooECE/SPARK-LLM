"""Map frozen run identities to declared experiments without copying timings."""

from collections import Counter
from collections.abc import Callable
import csv
import io
import json

from spark_llm_summarization.artifacts import digest


def experiment_run_map(
    plan: dict,
    *,
    experiment_number: int | None = None,
    read: Callable[[str], bytes] | None = None,
) -> bytes:
    """Render all planned memberships, including runs with no accepted evidence.

    Shared campaigns supply their own frozen experiment scopes. A standalone
    campaign may receive a study number from the captured controller request.
    Without either declaration, the number stays empty rather than being guessed.
    """
    if experiment_number is not None and (
        type(experiment_number) is not int or experiment_number < 1
    ):
        raise ValueError("Experiment number must be a positive integer")

    programme = plan.get("run_programme")
    if programme is not None:
        if experiment_number is not None:
            raise ValueError("Shared campaigns already declare their experiment scopes")

        if read is None:
            raise ValueError("Read the experiment scopes from the frozen programme")

        content = read(programme["path"])
        if digest(content) != programme["sha256"]:
            raise ValueError("Frozen experiment scopes changed")

        experiments = json.loads(content)["experiments"]
        mapping_source = "frozen_programme"
    else:
        experiments = [
            dict(
                number=experiment_number if experiment_number is not None else "",
                id=f"study-{experiment_number}"
                if experiment_number is not None
                else "",
                title="",
                conditions=[condition["id"] for condition in plan["conditions"]],
            )
        ]
        mapping_source = (
            "controller_declaration"
            if experiment_number is not None
            else "campaign_only"
        )

    conditions = {condition["id"]: condition for condition in plan["conditions"]}
    memberships = Counter(
        condition
        for experiment in experiments
        for condition in experiment["conditions"]
    )
    columns = (
        "campaign_id",
        "experiment_number",
        "experiment_id",
        "experiment_title",
        "run_id",
        "condition_id",
        "repetition",
        "order_index",
        "shared",
        "mapping_source",
        "document_count",
        "gpu_workers",
        "partitions",
        "manifest_sha256",
        "config_sha256",
        "run_directory",
    )
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for run in plan["order"]:
        condition = conditions[run["condition_id"]]
        if not memberships[condition["id"]]:
            raise ValueError("Frozen run has no declared experiment membership")

        for experiment in experiments:
            if condition["id"] not in experiment["conditions"]:
                continue

            writer.writerow(
                dict(
                    campaign_id=plan["campaign_id"],
                    experiment_number=experiment["number"],
                    experiment_id=experiment["id"],
                    experiment_title=experiment["title"],
                    run_id=run["run_id"],
                    condition_id=condition["id"],
                    repetition=run["repetition"],
                    order_index=run["order_index"],
                    shared=memberships[condition["id"]] > 1,
                    mapping_source=mapping_source,
                    document_count=condition["document_count"],
                    gpu_workers=condition["gpu_workers"],
                    partitions=condition["partitions"],
                    manifest_sha256=condition["manifest_sha256"],
                    config_sha256=condition["config_sha256"],
                    run_directory=f"runs/{run['run_id']}/",
                )
            )

    return stream.getvalue().encode("utf-8")

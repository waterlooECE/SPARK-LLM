"""Small frozen cost evidence for policy integration tests."""

from copy import deepcopy
from importlib.resources import files

from spark_llm_summarization.artifacts import digest, fingerprint
from spark_llm_summarization.data.workloads import workload_statistics
from spark_llm_summarization.partitioning.cost_model import (
    GENERATION_SOURCES,
    inference_controls,
)


def source_manifest(config, lengths=(4, 5, 8, 9, 12, 13)):
    rows = [
        dict(
            document_id=f"evaluation-{i}",
            source="GAO",
            source_token_count=count,
            text_sha256=fingerprint(f"eval-{i}"),
            reference_sha256=fingerprint(f"reference-{i}"),
        )
        for i, count in enumerate(lengths)
    ]

    return dict(
        format_version=1,
        profile="high",
        documents=rows,
        metadata=dict(
            dataset={
                key: config["dataset"][key]
                for key in ("name", "config", "split", "revision")
            },
            tokenizer=dict(
                name=config["model"]["name"],
                revision=config["model"]["revision"],
                packages={},
            ),
        ),
        selection=dict(
            evaluation_document_count=len(rows),
            calibration_document_count=4,
            source_quotas=dict(GAO=len(rows), CRS=0),
        ),
        statistics=workload_statistics(rows),
    )


def cost_evidence(config, manifest):
    resources = files("spark_llm_summarization")
    model = dict(
        format_version=1,
        kind="scalar_chunk_merge_cost",
        controls=inference_controls(config),
        merge_fan_in=2,
        coefficients=dict(
            chunk_seconds_per_call=2.0,
            merge_seconds_per_call=5.0,
            source_seconds_per_token=1.5625,
        ),
        software={
            "src/spark_llm_summarization/"
            + name: digest(resources.joinpath(name).read_bytes())
            for name in GENERATION_SOURCES
        },
        hardware=dict(
            gpu="NVIDIA RTX 3070", driver="fixture-driver", memory_mib="8192"
        ),
        training_examples=[
            dict(document_id="fit-a", text_sha256=fingerprint("fit-a")),
            dict(document_id="fit-b", text_sha256=fingerprint("fit-b")),
        ],
    )
    model["model_sha256"] = fingerprint(model)
    screen = dict(
        format_version=1,
        kind="compute_cost_screen",
        model_sha256=model["model_sha256"],
        held_out_mae_improves=True,
        prediction_errors=dict(
            compute=dict(mean_absolute_seconds=0.0),
            token=dict(mean_absolute_seconds=3.0),
        ),
        partition_count=config["execution"]["partitions"],
        residuals=[dict(document_id="held-a", text_sha256=fingerprint("held-a"))],
        targets=[
            dict(
                manifest_sha256=fingerprint(manifest),
                same_groups_as_token_balanced=False,
            )
        ],
    )

    return deepcopy(dict(model=model, screen=screen))

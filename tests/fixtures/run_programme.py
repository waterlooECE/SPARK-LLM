"""Two CPU experiment definitions that share one measured baseline."""

import tomllib

from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.experiments.preparation import (
    _prepare_specification,
    _write_spec,
)
from tests.fixtures.campaigns import CampaignFixture


class RunProgrammeFixture(CampaignFixture):
    def programme(self):
        protocol = self.root / "analysis.json"
        protocol.write_bytes(
            json_bytes(
                dict(
                    format_version=1,
                    primary_endpoint="complete_job_seconds",
                    timing_unit="complete_job",
                )
            )
        )
        sources = {
            "policies": [("a", "equal_count", 1), ("b", "token_balanced", 1)],
            "scaling": [
                ("baseline", "token_balanced", 1),
                ("two-gpus", "token_balanced", 2),
            ],
        }
        for name, settings in sources.items():
            conditions = [
                dict(
                    id=identifier,
                    manifest=str(self.evaluation),
                    partition_policy=policy,
                    gpu_workers=workers,
                    partitions=3,
                )
                for identifier, policy, workers in settings
            ]
            self.freeze(name=name, purpose="benchmark", conditions=conditions)
            path = self.root / f"{name}.toml"
            specification = tomllib.loads(path.read_text())
            specification["analysis_plan"] = str(protocol)
            _write_spec(path, specification)

        path = self.root / "programme.toml"
        _write_spec(
            path,
            dict(
                format_version=1,
                kind="shared_run_programme",
                repetitions=3,
                run_order_seed=84320,
                sources={name: f"{name}.toml" for name in sources},
                experiments=[
                    dict(
                        id="policies",
                        number=1,
                        title="Placement policies",
                        source="policies",
                        conditions=["a", "b"],
                    ),
                    dict(
                        id="scaling",
                        number=2,
                        title="Strong scaling",
                        source="scaling",
                        conditions=["baseline", "two-gpus"],
                    ),
                ],
            ),
        )
        return path

    def prepare_programme(self, source=None, *, name="shared"):
        return _prepare_specification(
            source or self.root / "programme.toml",
            self.root / name,
            self.root / f"{name}-preparation",
            {"WORKER_PYTHON": self.config["spark"]["worker_python"], "MODEL_CACHE": ""},
        )

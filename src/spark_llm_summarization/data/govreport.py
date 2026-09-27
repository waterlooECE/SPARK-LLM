"""GovReport dataset-loading boundary for issue #8."""

from __future__ import annotations

from spark_llm_summarization.models import Document

DEFAULT_DATASET_NAME = "launch/gov_report"
DEFAULT_DATASET_CONFIG = "plain_text"
DEFAULT_DATASET_SPLIT = "train"
DEFAULT_DATASET_REVISION = "32feeaede49fed993aef070bc4da09263fd0429a"


def load_govreport(
    *,
    dataset_name: str = DEFAULT_DATASET_NAME,
    config_name: str = DEFAULT_DATASET_CONFIG,
    split: str = DEFAULT_DATASET_SPLIT,
    revision: str = DEFAULT_DATASET_REVISION,
) -> list[Document]:
    """Load the pinned GovReport workload pool as canonical ``Document`` records.

    The implementation for #8 must preserve stable document identity, source
    collection, source text, and reference summary. It must fail rather than
    silently falling back to a different dataset revision.
    """
    raise NotImplementedError("Issue #8: implement the pinned GovReport loader")

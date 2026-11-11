"""Screen saved final outputs without assigning factuality or grammar scores."""

from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import re

from ..artifacts import file_sha256
from .quality import saved_quality_inputs
from .traces import read_events

CLOSING_MARKS = "\"'’”)]}*_`"
CONNECTORS = {
    "a",
    "an",
    "and",
    "are",
    "as",
    "be",
    "by",
    "for",
    "in",
    "is",
    "its",
    "of",
    "or",
    "that",
    "the",
    "to",
    "was",
    "were",
    "with",
}


def ending_flags(text: str, statistics: dict, token_limit: int) -> dict:
    """Distinguish recorded cap hits from lexical flags requiring inspection.

    Missing punctuation can be valid in a list. A cap hit can end a complete
    sentence. Neither flag establishes an unfinished output or a factual error.
    """
    generated = statistics["generated_tokens"]
    eos, capped = statistics["eos_reached"], statistics["hit_token_cap"]
    if (
        type(generated) is not int
        or not 0 < generated <= token_limit
        or type(eos) is not bool
        or type(capped) is not bool
        or capped != (not eos and generated == token_limit)
    ):
        raise ValueError("Final-call stopping flags disagree with the output budget")

    visible = text.rstrip(CLOSING_MARKS + " \t\r\n")
    if not visible:
        raise ValueError("Final summary has no visible text")

    terminal = visible.endswith((".", "!", "?"))
    words = re.findall(r"[A-Za-z]+", visible)
    last_word = words[-1].lower() if words else ""
    return dict(
        generated_tokens=generated,
        eos_reached=eos,
        hit_token_cap=capped,
        terminal_punctuation=terminal,
        cap_without_terminal_punctuation=capped and not terminal,
        connector_ending_flag=not terminal and last_word in CONNECTORS,
        last_word=last_word,
    )


def screen_campaign_endings(campaign: Path, output: Path) -> dict:
    """Check accepted text across repetitions and screen one repeat per condition.

    Only saved files are read. Final calls are selected from each document's
    saved merge plan, rather than treating every capped inference as a capped
    final summary. Changed repetition text prevents deduplication.
    """
    campaign = campaign.resolve()
    output = output.resolve()
    if output.is_relative_to(campaign) or output.exists():
        raise ValueError("Use a new output directory outside the original campaign")

    plan = json.loads((campaign / "plan.json").read_text())
    inputs = {"plan.json": file_sha256(campaign / "plan.json")}
    rows, conditions = [], []

    def bind(path: Path) -> None:
        inputs[path.relative_to(campaign).as_posix()] = file_sha256(path)

    for condition in plan["conditions"]:
        ordered = sorted(
            (run for run in plan["order"] if run["condition_id"] == condition["id"]),
            key=lambda run: run["repetition"],
        )
        if [run["repetition"] for run in ordered] != list(
            range(1, plan["repetitions"] + 1)
        ):
            raise ValueError("The frozen plan does not cover every repetition")

        first_text = None
        for index, run in enumerate(ordered):
            results = [
                path.parent
                for path in (campaign / "attempts" / run["run_id"]).glob(
                    "*/result/accepted.json"
                )
                if json.loads(path.read_text()).get("success") is True
            ]
            if len(results) != 1:
                raise ValueError(f"Need one accepted result for {run['run_id']}")

            result = results[0]
            for name in ("corpus", "summaries", "accepted", "input-manifest"):
                bind(result / f"{name}.json")

            documents, summaries = saved_quality_inputs(result)
            text = {row["document_id"]: row["summary"] for row in summaries}
            if index:
                if text != first_text:
                    raise ValueError(
                        "Repetitions differ; screen their outputs separately"
                    )
                continue

            first_text = text
            for name in ("plans", "resolved-config"):
                bind(result / f"{name}.json")

            bind(result / "raw/session.json")
            for path in (result / "raw/traces").glob("*.jsonl"):
                bind(path)

            session = json.loads((result / "raw/session.json").read_text())
            session["directory"] = str(result / "raw")
            calls = [
                event
                for event in read_events(session)
                if event["event"] == "call_completed"
            ]
            indexed = {call["call_id"]: call for call in calls}
            if len(indexed) != len(calls):
                raise ValueError("Duplicate logical call in saved trace")

            plans = json.loads((result / "plans.json").read_text())
            config = json.loads((result / "resolved-config.json").read_text())
            if set(plans) != set(text):
                raise ValueError("Final plans do not match the accepted summaries")

            counts = Counter()
            for document in sorted(documents, key=lambda row: row["document_id"]):
                identifier = document["document_id"]
                node = plans[identifier]["final_node_id"]
                call = indexed[f"{identifier}/{node}"]
                flags = ending_flags(
                    text[identifier],
                    call["statistics"],
                    config["generation"]["max_new_tokens"],
                )
                counts.update(
                    {
                        key: flags[key]
                        for key in (
                            "hit_token_cap",
                            "eos_reached",
                            "cap_without_terminal_punctuation",
                            "connector_ending_flag",
                        )
                    }
                )
                rows.append(
                    dict(
                        condition_id=condition["id"],
                        run_id=run["run_id"],
                        document_id=identifier,
                        final_node_id=node,
                        summary_sha256=hashlib.sha256(
                            text[identifier].encode()
                        ).hexdigest(),
                        **flags,
                    )
                )

            conditions.append(
                dict(
                    condition_id=condition["id"],
                    selected_run=run["run_id"],
                    matched_repetitions=len(ordered),
                    document_count=len(documents),
                    source_tokens=config["chunking"]["max_source_tokens"],
                    requested_width=config["batching"]["chunk_width"],
                    counts=dict(counts),
                )
            )

    if any(file_sha256(campaign / name) != digest for name, digest in inputs.items()):
        raise ValueError("Original evidence changed during the local screen")

    output.mkdir(parents=True)
    records = output / "endings.csv"
    with records.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    report = dict(
        format_version=1,
        campaign_id=plan["campaign_id"],
        conditions=conditions,
        screened_condition_document_pairs=len(rows),
        factual_consistency="not_assessed_by_this_screen",
        interpretation="Cap and lexical flags are screening indicators, not confirmed unfinished-output or factual-error rates. Timing repetitions with identical text are counted once per condition.",
        input_files=inputs,
        source_sha256=file_sha256(Path(__file__)),
        output_files={"endings.csv": file_sha256(records)},
    )
    (output / "screen.json").write_text(json.dumps(report, indent=2) + "\n")
    return report

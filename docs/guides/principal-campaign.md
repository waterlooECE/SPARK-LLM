# Prepare principal and natural-workload studies

Use the settings in the [experiment plan](../proposal/experiment-plan.md).
The `large-principal` preset covers the constructed-profile comparisons and
AF01 batching check. The `af` preset identifies the separate natural-placement
campaign. Their configurations and accepted runs remain separate.

## Prepare and inspect

Complete the setup in the [reproduction guide](reproducing-experiments.md), then:

```bash
./scripts/study doctor large-principal --workflow prepare
./scripts/study prepare large-principal
```

Preparation freezes a new instance and installs its inputs. It does not deploy
code or launch inference. Use the printed instance name for `plan`, `status`
and `resume`; see the [CLI guide](study-cli.md). Check exact-shape GPU capacity
and actual-manifest preparation before execution.

Inspect the frozen conditions, ordered document IDs and declared output pairs.
Do not replace those inputs with example templates or change a frozen plan.

## Reproduce retained results

```bash
./scripts/study reproduce principal
```

This restores and analyzes the earlier principal/natural evidence using its
saved settings. It does not run new inference. Its 48-report workloads and
staged controls remain part of that evidence; they do not supply new
1,000-report measurements. The [evidence record](../../evidence/full-study/)
and [findings](../findings.md) describe those results.

For lower-level staged execution or explicit retries, use the
[runner procedure](experiment-runner.md#execute-and-resume).

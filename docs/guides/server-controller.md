# Run from the server with cloud backups

Use this mode when the laptop must be free to disconnect or sleep. The detached
controller runs on the Spark driver host. By default, it validates and collects
each attempt,
uploads its gzip bundles, verifies the uploaded bytes, then starts the next run.
Uploads are outside the measured job interval. The default synchronous mode
stops on upload errors. Deferred mode below retains pending uploads and keeps
running within the disk reserve. The opt-in background mode allows cloud I/O
to overlap later measured jobs after its resource impact is checked.

## Test locally first

This check uses the actual uploader with synthetic input records and a small
archive. It needs rclone and cloud authentication, but no SSH, model, dataset
download or GPU. Use a dedicated cloud test folder and a new local output path:

```bash
PYTHONPATH=src:. .venv/bin/python tests/integration/check_result_backup.py \
  --remote gdrive:results/_upload-tests/check-01 \
  --rclone-config "$HOME/.config/rclone/rclone.conf" \
  --output results/backup-checks/check-01
```

The check uploads a frozen synthetic campaign and run map, injects an
interruption after an archive upload, retries, then downloads and verifies the
archive and CSV. Read `verification.json` in the local output. Test files remain
in the dedicated cloud folder; they are not experimental evidence. This check
does not establish server connectivity or survival after a client disconnect.
It also removes the verified synthetic archive from the local cache, preserves
its raw input and checksum, then restores the archive byte-for-byte from cloud.

## Prepare the controller host

Finish or stop the existing controller before handing over the study. Confirm
that its Spark application and samplers have stopped. Keep the same frozen
campaigns and run order; this procedure does not prepare new measurements.

Use a tools checkout on the driver with the [local CPU environment](install.md).
Transfer a prepared instance's registration through the
[handoff procedure](prepare-experiment.md#share-a-prepared-instance). Existing
registered names need no new registration. Complete the usual
[booking and session checks](run-experiments.md#validate-before-a-session).

Set the checkout's personal `.env` using the
[settings reference](prepare-experiment.md#1-set-personal-settings).
`REMOTE_STUDIES_ROOT` still addresses the original driver results.
`LOCAL_STUDIES_ROOT` now addresses a separate checkpoint directory on that
server, for example:

```bash
LOCAL_STUDIES_ROOT="$HOME/spark-llm-checkpoints"
RESULTS_REMOTE="gdrive:results"
RCLONE_CONFIG="$HOME/.config/rclone/rclone.conf"
```

Use separate directories for the tools checkout, original driver results and
controller checkpoints. Allow space for the original results, collected copies
and compressed archives. Optional cleanup below removes controller archive
copies only; the original driver results and archives remain.

`SSH_KEY`, when set, must refer to a key available on this server. Worker
authentication must work without a forwarded laptop SSH agent. The controller
uses local operations for the driver and SSH for the other workers.

## Configure cloud access on the controller host

Install [rclone](https://rclone.org/install/) on that host. A working browser
login or laptop configuration does not authenticate a different machine.
Configure the remote privately:

```bash
rclone config
rclone --config "$HOME/.config/rclone/rclone.conf" lsf gdrive:
```

If rclone uses a different configuration location, `rclone config file` prints
the path. Set
`RCLONE_CONFIG` in the personal `.env` to that host's file; leave it empty to use
rclone's normal discovery. The controller captures only this path, never the
file contents. Keep the credential file outside the repository and study
directories, readable only by the account running the controller. Do not store
passwords or recovery keys in `.env`, commands or result bundles.

`RESULTS_REMOTE` names the configured remote and destination folder. Leave it
empty to retain collection-only behavior. Setting it on the laptop enables
laptop uploads; the laptop must still stay connected while hosting the
controller. Server-hosted execution requires configuration on the server.

For Google Drive, create a `gdrive` remote using the
[Drive setup procedure](https://rclone.org/drive/#making-your-own-client-id).
Use your own Desktop app OAuth client with the Google Drive API enabled;
rclone's shared client is being retired and shares its API quota with other
users. Keep its client secret and authorization token in the private rclone
configuration, outside the repository.

For unattended use, publish the OAuth app rather than leaving it in Testing;
Google expires Testing authorizations after seven days. Complete Google's
Branding requirements before publishing.

Set `root_folder_id` to `1xZs7jxTpTjHfzB8Cs7va9jDOSG0MH63H` in the private
`gdrive` configuration to use the [SPARK-LLM project folder](https://drive.google.com/drive/folders/1xZs7jxTpTjHfzB8Cs7va9jDOSG0MH63H?usp=sharing).
The remote root is that project folder, and backups go in its `results/`
subfolder. Then check access:

```bash
rclone about gdrive: --json
rclone lsf gdrive:
```

Set `RESULTS_REMOTE="gdrive:results"` for backups under that project folder's
`results/` directory. Keep the same checksum and download-verification checks.
Configure and test access on the controller host before using it unattended.
Changing the laptop's `.env` does not retarget an already running controller.

The detached controller inherits `PATH` from its launch environment. If rclone
is installed in `$HOME/.local/bin`, include that directory before launching:

```bash
export PATH="$HOME/.local/bin:$PATH"
command -v rclone
rclone version
```

Follow rclone's [headless authorization procedure](https://rclone.org/remote_setup/)
if the server has no browser. Confirm Google Drive authorization and outbound
access before using unattended uploads.

Before handing over real work, repeat the synthetic check on the controller
host with a new test folder. Verify worker access without a forwarded laptop
agent, sufficient server storage and the selected cloud account's free space.

## Launch and check progress

On the driver, [select the study](reproducing-experiments.md#select-a-prepared-or-existing-study),
then launch:

```bash
./scripts/study resume "$study" --on-server --analyze
./scripts/study status "$study" --watch
```

The launcher seeds missing campaign copies and quality declarations from the
driver results. Existing matching copies remain intact. The detached workflow
captures its controller implementation and continues after the SSH session
closes. The server and its worker access must remain available.

Reconnect and run the same status command to inspect progress.
The detached controller uses [automatic pool waiting](run-experiments.md#start-and-watch-the-controller)
when resources are occupied; it stays on the server and resumes when they are idle.
From the laptop checkout, `./scripts/study status "$study" --remote` reads the
mirrored server status when you want to check progress briefly.
Dependency-import failures wait in `waiting_for_worker_runtime` before another
job is submitted. Follow the [runtime checks](runtime.md#validate-hosts-and-the-existing-cluster)
to repair the named worker; the controller resumes when its imports pass.
`last_uploaded_run` and `backup_state=verified` identify a completed backup;
`backup_destination` gives its remote directory. `uploading_backup` is a transfer
phase. Execution acceptance and output-quality decisions remain separate.

## Recover a failed upload

In synchronous mode, an upload failure stops new submissions and retains the
results. After fixing access or storage, resume with the same command. Previously verified uploads
reuse checksum-bound receipts. A completed GPU attempt is collected or uploaded
again as needed, without repeating inference. A failed GPU attempt still needs
the normal reviewed retry.

Uploads use immutable copies rather than synchronization or deletion. A
conflicting destination stops the upload instead of replacing evidence.
Interrupted transfers can retry the same files. Inspect conflicting or corrupt
cloud objects before repairing them.

Acceptance requires `rclone check --download`; matching file sizes alone never
create a successful backup receipt. Verification downloads the uploaded bytes.
A quota or network failure retains the local evidence. Synchronous mode stops
new submissions; deferred mode records the failure and continues while storage
permits.

## Continue during cloud outages

For server-hosted execution, set these values before capturing the next
controller, then use the resume command above:

```bash
RESULTS_UPLOAD_MODE="deferred"
RESULTS_UPLOAD_RESERVE_GIB="10"
```

This does not change a running controller. Keep raw cleanup disabled in this
mode so local validation and later runs can proceed without downloading results.
Each completed attempt is validated and saved as gzip archives with checksums.
Upload failures remain in a durable queue, including startup inputs and stage
reports. Stage reports are copied before later stages can change them.

Uploads retry between GPU jobs, with a 30-second delay after a transfer failure.
There is no upload thread during inference. This mode uses free space on both
results filesystems, rather than the background mode's backlog limit. Choose
the reserve to cover the next job's outputs, collection copies and compression.
If free space falls below it, new jobs wait until space becomes available.

On the controller host, the ordinary status command reads the current queue
record. `upload_queue.pending_operations` counts unverified uploads;
`failed_requests` contains errors and `waiting_for_storage` identifies a disk
pause. Detailed transfer history remains in `control/upload-queue/attempts/`.
Integrity errors still stop admissions. After all GPU jobs finish, the controller
waits for remaining backups to verify. Restarting reuses completed attempts and
pending upload records without repeating inference.

## Upload between sequential experiments in the background

Enable this only on an idle server-hosted controller after checking its resource
impact for a new measurement cohort. Leave the active controller and its
captured settings unchanged. In the server's personal `.env`:

```bash
RESULTS_UPLOAD_MODE="background"
RESULTS_UPLOAD_RESERVE_GIB="2"
RESULTS_UPLOAD_MAX_PENDING_GIB="1"
```

Empty mode or `sync` keeps the original blocking behavior. Background mode
requires `RESULTS_REMOTE` and `--on-server`. The example budgets reserve 2 GiB
of filesystem space and allow up to 1 GiB of pending compressed run archives
before admitting another job. Choose them for the actual storage available.
The reserve must cover the next job's outputs, collection copies and temporary
restoration. The guard checks free space on both the original-results and
controller-checkpoint filesystems. Where NFS quota reporting is unavailable,
set `RESULTS_ACCOUNT_ROOT` and `RESULTS_ACCOUNT_BUDGET_GIB` using the
[personal settings reference](prepare-experiment.md#1-set-personal-settings).
The account budget measures allocated blocks under that root and limits both
new-job admission and temporary restoration. Choose it below the account quota.
An unreadable account measurement blocks admission; it never falls back to the
filesystem's larger free-space figure. Admission also performs a real write probe.
A single new checkpoint can take the backlog above its threshold, so the
threshold is an admission guard rather than a hard filesystem quota.

GPU experiments still run in frozen order, one at a time. Each finishes local
validation, collection and archiving before the next starts. Cloud uploads are
then handled by one background worker:

```text
Sequential jobs:   run → validate and collect → queue upload → next run
Background I/O:    upload → download-verify → record receipt → optional cleanup
```

The worker retains requests under `control/upload-queue/requests/` and verified
acknowledgments under `completed/`. Requests bind the proof hash, run identity
and archive byte count. A queued request is not a verified backup. Restarting
the same controller directory replays pending requests; verified requests reuse
their acknowledgment and do not repeat GPU work. The queue is bound to its
original study path and cloud destination.

Transient transfer failures retry after 30 seconds while locally validated jobs
may continue within the disk and backlog budgets. A detected integrity error
blocks further admissions. If a storage budget is reached, the controller waits
between jobs while the worker continues retrying. It resumes automatically when
the backlog and available-space checks pass. Integrity errors still stop work.
Completed stages wait for all pending uploads before publishing their
final reports. An early stop may leave pending requests, which remain visible.

Read `control/upload-queue/status.json` for the worker's current pending count,
archive bytes, active run and errors. Controller status includes a snapshot at
admission, enqueue and shutdown. The worker writes a separate status file to
avoid racing with the controller's status updates. Transfer attempts retain
start/finish times and errors under `attempts/`; pool-check records retain the
queue state when a run is admitted.

Background rclone calls use one transfer, one checker and an 8 MiB/s bandwidth
limit. They run at lower CPU priority when `nice` is available. These limits
reduce resource use; they do not prove that overlap leaves measured timings
unchanged. CPU, disk and network contention still require a server-side check
before using this mode for measurements. The initial frozen-input and mapping
upload remains synchronous. Shutdown finishes the current transfer before
releasing the worker lock; other pending requests remain recoverable.

To test the queue with three small synthetic checkpoints and real cloud I/O,
without SSH or inference:

```bash
PYTHONPATH=src:. .venv/bin/python tests/integration/check_upload_queue.py \
  --remote gdrive:results/_upload-tests/queue-check-01 \
  --rclone-config "$HOME/.config/rclone/rclone.conf" \
  --output results/backup-checks/queue-check-01
```

These are fake protocol records, not successful experimental measurements. The
check verifies background acknowledgments and cleanup; controller fixture tests
separately verify submission order and recovery after an upload failure.

## Reclaim compressed checkpoint copies

After upload setup and restoration checks pass, enable this mode in the
controller host's personal `.env` before starting its next controller:

```bash
RESULTS_CLEANUP="archives"
```

Leave it empty to disable cleanup. It requires `RESULTS_REMOTE`; other values
are rejected. This does not change an already captured or running controller.

After a successful run upload, the controller downloads its saved checkpoint to
a temporary directory. It checks every file against the upload receipt and
validates the archives' internal bundle manifests. Only then does it record
restoration references and unlink the per-run gzip copies in its own `bundles/`
directory. An interrupted, missing or corrupt cloud copy prevents deletion.
Failed-run archives are retained for review.

| Retained locally | Reason |
|---|---|
| Raw attempts, outputs, traces and metrics | Current validators and later comparisons read them. |
| Frozen source, plans, configurations, input manifests and comparison declarations | They define the experiment and its required partners. |
| Reports, checksums and collection/validation/upload receipts | They preserve identities, outcomes and verification. |
| `control/archive-cache/` references | They distinguish deliberate eviction from unexplained missing evidence. |

This first stage reclaims only the controller's redundant compressed attempt
and report archives. With `--on-server`, those copies occupy server disk, so
cleanup frees server space. With a laptop controller, it frees laptop space.
In `archives` mode, the original driver's archives, expanded raw results,
frozen-input bundle and whole-campaign snapshots are not removed. Raw cleanup
below covers selected raw files and original per-run archives.

Resume validates the retained checksums and references and reuses the same
uploaded checkpoint without downloading it again or rerunning inference.
Final checkpoint checks understand these references; raw analysis still uses
the retained results. An unexplained missing archive remains an error. References
are bound to their original backup destination; changing it requires a reviewed
migration. `ResultBackup.restore_archive(path)` restores an evicted archive to
its original name after checksum and bundle verification, without overwriting
an existing file.

Cleanup records are written before unlinking. If cleanup stops partway through,
keep the records and resume the same study; already evicted files remain backed
by the same verified checkpoint. `last_archive_cleanup` in controller status
reports the files removed and compressed bytes reclaimed by the latest cleanup.
Temporary restoration needs space for one downloaded checkpoint.
Checkpoint restoration downloads only the files listed in its saved receipt.
It checks the restoration budget and free-space reserve before starting the
download. Original per-run archive restoration uses the same storage guards.

In synchronous mode, upload and cleanup finish before the next measured job.
Background mode moves both to its worker. Without raw cleanup, expanded results
can still fill disk with an empty upload queue; the disk-reserve guard then
stops new admissions.

## Reclaim raw results after verified backup

This opt-in mode requires server-hosted control and a configured cloud backup.
Set it before starting the next controller, after the server checks pass:

```bash
RESULTS_CLEANUP="raw"
RESULTS_RAW_RESTORE_MAX_GIB="4"
RESULTS_UPLOAD_RESERVE_GIB="2"
```

`raw` includes the compressed-archive cleanup above. It first restores the
uploaded checkpoint and verifies every file against its receipt. The archived
attempt inventory must match the local files exactly, and full frozen
validation must already have succeeded. It then saves checksum-bound recovery
records in both the controller and original driver directories before deletion.

| Removed after verification | Retained locally |
|---|---|
| Successful attempts' `result/raw/` traces and event logs | Metrics, timings, accepted summary hashes and generated summaries |
| Successful attempts' `result/corpus.json` and duplicated `result/source/` files | Quality results, plans, configurations, manifests and frozen campaign source |
| Successful attempts' driver logs | Status, requests, exclusions and complete attempt history |
| Covered original per-run driver gzip archives and redundant controller gzip copies | Checksums, collection/upload receipts and raw recovery records |

Failed attempts retain their raw files and logs. Historical whole-campaign
snapshots are retained. New raw-mode stage completions upload final reports and
audit receipts without creating another whole-campaign raw archive. Existing
cloud archives keep their original bytes; shared controls retain their run IDs.

If cleanup is later disabled, a full campaign archive first requires temporary
restoration of its compacted evidence on both the driver and controller.
Collection needs cloud access and the campaign restoration budget; insufficient
space stops it without repeating inference or creating an incomplete archive.

Routine progress checks verify the retained file inventory and reuse the saved
run record only with the same frozen validator and environment. A changed
retained file or an unexplained missing file stops acceptance. This reuse is
not a fresh full audit. Full audits restore one run at a time, run the original
validator and comparisons, then remove the unchanged files restored for that
operation. A different validator also requires restoration.

The normal `study analyze` workflow restores the selected campaign for export
and quality comparisons, then releases those restored files. Use this workflow
for compacted results. Direct scripts from an old frozen source do not know how
to restore missing raw files. Analysis requires cloud access and enough space
for the selected campaign; a budget failure leaves the compact evidence intact
and does not repeat inference.

For a campaign too large to restore under the server's account budget, launch
execution without `--analyze`:

```bash
./scripts/study resume "$study" --on-server
```

Execution, per-run backups and the final audit still complete on the server.
Run whole-campaign analysis on a machine with enough restoration space. A
whole-study server collection also requires restoration space; it is not a way
to bypass that budget.

`RESULTS_RAW_RESTORE_MAX_GIB` limits estimated temporary restoration space in
both cleanup modes, with a default of 4 GiB. The free-space reserve defaults to
2 GiB. Estimates allow
space for the archive and extraction copies. Increase the budget only when the
filesystem and account quota permit it. Setting changes are recorded separately
from frozen experiment files. Account quotas still need checking on the server.

Recovery records live under `control/raw-cache/<campaign>/`; their upload
receipts live under `control/raw-receipts/`. Keep both directories, the original
study path and backup destination. A crash during deletion leaves a valid
record for resumption. A failed or corrupt restoration never supplies validated
evidence. Existing files are checked rather than overwritten. The controller's
`last_raw_cleanup` records bytes reclaimed from each results directory.

To combine independent uploads with verified cleanup, use
`RESULTS_UPLOAD_MODE="background"` and `RESULTS_CLEANUP="raw"`. Failed uploads
retain their local files. Successful uploads release the covered raw files and
gzip copies only after the restoration checks pass. Keep compact results and
recovery receipts. Record any change in upload overlap with the run evidence;
earlier measurements retain their original operating conditions.

Raw cleanup is optional. It reduces local storage without deleting cloud
evidence; retained JSON, failed attempts and historical snapshots still consume
space. Server verification and background I/O timing checks remain required
before enabling it for real measurements.

## Controller diagnostics

The workflow status includes its log path. New controllers keep a private log
and supervisor exit record under the host's temporary storage, outside the
results quota. On completion, they also copy these records into the workflow
directory when space permits. The supervisor records child exit codes and
signals; status reports an inactive workflow as failed if no terminal outcome
was published. Temporary diagnostics may be lost after a host reboot. Per-run
experimental logs remain covered by the verified result archives.

### Test raw cleanup with real cloud storage

This local check uses synthetic CPU results and the actual uploader. It stops
after the first verified cleanup, starts a fresh controller process, and checks
that each of the three synthetic jobs executes exactly once. It then restores
raw evidence for a full audit and report analysis, verifies an original driver
archive byte-for-byte, and releases the restored files. It uses no SSH, GPU,
model or dataset download and does not change personal pipeline settings.

Use a new local output directory and a dedicated cloud test folder:

```bash
PYTHONPATH=src:. .venv/bin/python tests/integration/check_raw_cleanup.py \
  --remote gdrive:results/_upload-tests/raw-check-01 \
  --rclone-config "$HOME/.config/rclone/rclone.conf" \
  --output results/backup-checks/raw-check-01
```

Read `verification.json` after success. Phase logs and the execution ledger stay
in the output directory; synthetic cloud files remain in the test folder. These
results check the storage protocol, not scientific measurements or server
behavior.

## Hourly maintenance and recovery

The chat's hourly automation has standing authorization to diagnose and recover
the existing Ecetesla and Nebula pipelines. Resolve their current pointers under
`results/quality-review/` each time. Inspect process identity, locks, the current
attempt, recent inference traces and checkpoint receipts. An old status timestamp
alone does not establish a stall. Respect normal GPU queue waits, long inference
calls and Nebula's intentional 7B pause during the 1.5B cohort.

For Drive, also read `results/quality-review/gdrive-authorization-active.json`
when present. Its renewal date is based on the recorded Testing consent, not
the short-lived access-token expiry, which rclone refreshes automatically.
An estimated authorization deadline does not establish a failed upload. When
the renewal window arrives, report that browser consent is needed and preserve
a notice record so subsequent checks do not repeat the same request.

Renew through a private staging config outside the repository. After browser
consent, test a forced token refresh before installing the credential. Hold the
study's recovery lock, require an empty upload queue and no active account-owned
rclone process, then atomically replace only the `gdrive` token. Preserve all
other remote options and a private copy of the old configuration outside result
bundles. Verify an isolated maintenance upload by downloading it and checking its
bytes, then confirm unchanged controller identity and accepted-result hashes
alongside fresh inference activity. Credential rotation does not require an
experiment restart. Keep Nebula's cloud uploads disabled.

Before a repair, preserve the failure logs, frozen-plan hashes, accepted-result
hashes, backup receipts and failed-attempt history in a new operation directory.
Confirm that no other recovery owns the study. Repairs must preserve scientific
controls, campaign source and accepted measurements. Use a separately captured
controller for orchestration changes; never patch retained campaign source.

For Ecetesla's Java launcher failure, check the configured worker JVM mappings
for replaced or deleted `libjvm.so` files. Refresh only account-owned daemons in
the existing pool, after the master reports no active applications or occupied
cores and all three GPUs are idle. Preserve old daemon logs and reuse the existing
cluster lifecycle scripts, ports, resource settings and explicit configured
`JAVA_HOME`. If a PID file is missing, recover it only from a unique process whose
owner, main class and master address match the recorded pool. Do not infer a PID
from a stale file or stop another user's processes.

After repair, require the CPU dependency/JVM guards and a real three-worker
CUDA/model smoke test to pass. Verify accepted-result hashes, then resume the
saved workflow with only the reviewed failed run selected for a new attempt.
Allow one validated retry per infrastructure incident. A repeated failure,
unknown cause, integrity mismatch or proposed change to scientific controls needs
review rather than a retry loop. Record the runtime transition alongside results
when interpreting timing comparisons.

Spark 4.0.1 also closes idle Python workers after one minute, even when worker
reuse is enabled. Its [worker-factory implementation](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/api/python/PythonWorkerFactory.scala)
sets this timeout internally. In the November 10 independent-chunks failure,
Ecetesla1 and Ecetesla2 finished their chunk tasks about 85 seconds before
Ecetesla4. Their merge tasks then received new processes without the initialized
models. This differs from the earlier Java launcher failure.

The application-scoped worker-retention plugin under
`src/spark_llm_summarization/execution/java/` extends idle retention to 24 hours;
workers still exit with their executor. Build it with
`scripts/build_worker_retention.py`. It checks Spark 4.0.1, Java 21 and the
original timeout before changing the JVM field. This uses a private Spark field
and Java 21 field access, so a runtime upgrade requires fresh validation. It does
not modify installed Spark jars or frozen campaign source.

Keep the plugin, build record, Spark defaults and Python launcher under the new
recovery operation directory. Bind them with checksums and save the launcher as
the workflow's connection interpreter so later resumes retain the repair. Verify
the `SPARK_LLM_WORKER_RETENTION_OK` marker in each executor's startup log. Before
resuming measured work, compare CPU worker identities across an 85-second idle
barrier and run `tests/integration/check_independent_retention.py` separately with
real inference. That check requires the same model process and one model load
through all twelve chunk partitions and the subsequent merges on three GPUs.
Record this application-runtime transition beside the campaign's timing evidence.

For Nebula, keep cloud uploads disabled and use `gpu-submit` for all GPU work.
Never duplicate an accepted queue task or interrupt a running allocation. Resume
an inactive CPU coordinator only after checking its lock, outstanding queue tasks
and saved outcome. The 32B coordinator waits for audited predecessor cohorts;
resource recovery follows the already authorized verified local offload procedure
and retains every checkpoint needed by that gate. The optional 33-run 32B
benchmark requires a separate decision after pilot review.

When present, `results/quality-review/nebula-followup-active.json` identifies
the currently selected model screen. The November 16 user-selected 14B fallback
has its own frozen calibration plan, capacity checks and resource guard.
The original 32B CPU coordinator was intentionally paused before any GPU task
was accepted; its preparation and downloaded assets remain intact. Respect
that pause and its receipt. Do not restart 32B alongside the selected follow-up
or substitute another model into either frozen campaign.

The separately authorized full 14B continuation is recorded by
`results/quality-review/nebula-14b-benchmark-active.json`. Inspect that operation
alongside the three-pilot pointer. It waits for completed pilots and their
analyses, validates reusable evidence, finishes all eleven-condition admission
checks, and then starts the separately frozen 33-run workflow. Follow the
[handoff procedure](nebula-14b-benchmark.md); do not restart the calibration
screen or duplicate an accepted admission/benchmark task. Failed or uncertain
work blocks the handoff and keeps its evidence for reviewed recovery.

A completed analysis can return exit code 3 for inconclusive relative output
preservation. The November 11 Nebula handoff uses a separately captured
`scripts/resume_nebula_benchmarks.py` controller to advance from the completed
1.5B cohort to 7B. It requires all 33 successful checkpoints, the full audit and
all 45 structurally valid comparisons. The analysis and quality verdict retain
their original bytes and classification. Missing, failed or unscored comparisons
still block advancement. The 32B predecessor gate applies the same distinction
between completed processing and a quality claim.

## Find the saved evidence

For the recorded study folders, AF's complete archives and which files to use
for analysis, start with [Find experiment results](find-results.md).

Automatic checkpoint uploads use campaign-ID directories containing:

- `frozen/`: one verified bundle of the campaign's source, configurations and
  manifests, plus available quality declarations.
- `index/<mapping-sha256>/experiment-runs.csv`: a separately downloadable map of
  every planned run to its experiments, with a checksum companion.
- `runs/<run-id>/attempt-NNNN/`: existing attempt/history and report bundles,
  checksum companions, collection receipts and saved pool checks.
- `stages/`: final reports and campaign-audit receipts, without another copy of
  all raw attempts.

Every completed upload has `upload-complete.json`, listing the uploaded paths,
sizes and SHA-256 digests. It is published only after rclone's
[download verification](https://rclone.org/commands/rclone_check/) passes.
Controller backup receipts live under `control/backups/` on the server.

The map is generated from the frozen plan before measured jobs start. Shared
campaigns retain every declared membership; several CSV rows can reference one
physical run. The study registry explicitly labels AF as Study 4 and Nebula
input shape as Study 9, including prepared instances derived from those presets.
For an unlabelled standalone campaign, the study-number column stays empty and
`mapping_source` is `campaign_only`. Direct `run_study.py` callers can supply
`--experiment-number N` for one standalone campaign. Shared frozen scopes cannot
be overridden by this flag.

Use campaign ID, run ID and attempt number to find the evidence. CSV rows
describe planned membership, not successful execution. Run receipts and final
reports provide execution and validation outcomes. The mapping lives separately
from the retained archives, so adding it does not rewrite an earlier bundle.
See the [experiment-to-run map](../experiment-runs.md) for the study overview.

To download a separate copy, using the example remote above:

```bash
rclone --config "$HOME/.config/rclone/rclone.conf" \
  copy gdrive:results results/cloud-copy --immutable --checksum
```

Use the recorded campaign and run IDs to select the needed archives. Verify each
archive with its `.sha256` companion before extraction, following the
[bundle procedure](result-bundles.md#transfer-and-verify). Frozen bundles restore
campaign inputs; attempt bundles restore individual attempts, or the complete
history of a retried run. Final report bundles retain their original measurements.
Model caches, datasets and installed environments are not part of these uploads.

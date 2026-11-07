# Run from the server with cloud backups

Use this mode when the laptop must be free to disconnect or sleep. The detached
controller runs on the Spark driver host. It validates and collects each attempt,
uploads its gzip bundles, verifies the uploaded bytes, then starts the next run.
Uploads are outside the measured job interval.
This is the default synchronous mode. The opt-in background mode below allows
cloud I/O to overlap later measured jobs after its resource impact is checked.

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
From the laptop checkout, `./scripts/study status "$study" --remote` reads the
mirrored server status when you want to check progress briefly.
`last_uploaded_run` and `backup_state=verified` identify a completed backup;
`backup_destination` gives its remote directory. `uploading_backup` is a transfer
phase. Execution acceptance and output-quality decisions remain separate.

## Recover a failed upload

An upload failure stops new submissions and retains the results. After fixing
access or storage, resume with the same command. Previously verified uploads
reuse checksum-bound receipts. A completed GPU attempt is collected or uploaded
again as needed, without repeating inference. A failed GPU attempt still needs
the normal reviewed retry.

Uploads use immutable copies rather than synchronization or deletion. A
conflicting destination stops the upload instead of replacing evidence.
Interrupted transfers can retry the same files. Inspect conflicting or corrupt
cloud objects before repairing them.

Acceptance requires `rclone check --download`; matching file sizes alone never
create a successful backup receipt. Verification downloads the uploaded bytes.
A quota or network failure stops new submissions and keeps the local evidence.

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
controller-checkpoint filesystems; it does not establish an account's quota.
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
for active transfers; if failed uploads prevent progress, it stops between jobs
with pending requests intact. Resume the same study after fixing access or
storage. Completed stages wait for all pending uploads before publishing their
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

Raw cleanup is optional. It reduces local storage without deleting cloud
evidence; retained JSON, failed attempts and historical snapshots still consume
space. Server verification and background I/O timing checks remain required
before enabling it for real measurements.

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

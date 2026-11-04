# Install and verify locally

Run locally with Git, repository access and `make`. Dependency installation
needs network access. These steps prepare the CPU environment.

## Get the repository

Choose the team's published branch and replace `BRANCH_NAME` below with its
name. The SSH clone URL requires configured GitHub SSH access.

```bash
git clone --branch BRANCH_NAME git@github.com:ZifanSi/SPARK-LLM.git
cd SPARK-LLM
git branch --show-current
git rev-parse HEAD
```

Record the commit when coordinating measurements. Ask a maintainer if repository
access fails.

## Install once per checkout

### Install uv

Use uv 0.12.16. If it is absent and `python3` is available, install it separately:

```bash
python3 -m venv /tmp/spark-llm-uv-bootstrap
/tmp/spark-llm-uv-bootstrap/bin/python -m pip install uv==0.12.16
export PATH="/tmp/spark-llm-uv-bootstrap/bin:$PATH"
```

### Create the environment

From the repository root:

```bash
make setup
```

Setup uses Python 3.12.14 and the dependencies in `uv.lock`, installed in `.venv/`.

### Check the environment

Run the local checks and list the registered studies:

```bash
./scripts/study doctor --workflow analysis
make lint
make test
./scripts/study studies
```

Expect `OK` from the doctor and passing lint/tests. `studies` lists the presets.
Repeat setup after dependency changes; use the [development guide](development.md)
for later code checks.

## Update an existing checkout

### Wait for local work to finish

Wait for the full local workflow, including final analysis, to finish.
[Select the study](reproducing-experiments.md#select-a-prepared-or-existing-study),
then check its status:

```bash
./scripts/study status "$study"
```

The controller must be stopped and `workflow.active` must be `false` if present.
No other process may be using this `.venv`.

### Update the branch

Inspect the branch and working tree:

```bash
git status --short
git branch --show-current
```

Preserve any local changes and switch to the agreed branch before updating.
For a clean checkout on that branch, use:

```bash
git pull --ff-only origin BRANCH_NAME
make setup
```

If Git cannot fast-forward, review the branch history before continuing. Deploy
updated [server tools](prepare-experiment.md#set-up-server-tools-once) only when
their environment is idle. Prepared studies keep their frozen source; changed
code or scientific settings require a new instance.

## Continue with your task

Choose a task from the [README](../../README.md#start-here), or follow the
[experiment workflow](reproducing-experiments.md#experiment-workflow).
Spark execution needs the separate [Java/GPU runtime setup](runtime.md).

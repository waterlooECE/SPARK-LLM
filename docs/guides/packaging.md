# Package the project

From a Git checkout, after `make setup` and with the report's TeX prerequisites
installed:

```bash
make package
```

The command checks the maintained presentation and publication evidence, builds
the report PDF and creates a new archive under `results/submission-packages/`.
It uses the current working files, including uncommitted changes. It does not
commit, push, access servers or run inference.

To choose the output directory:

```bash
make package OUTPUT=results/submission-package
```

The directory must be new. It contains `submission.tar.gz`, its SHA-256 companion
and `submission-manifest.json`. The separate report build is retained beside it
with a `-report` suffix. The archive also contains its file manifest under the
`spark-llm/` root. Each record gives the payload hash, size and file mode.
Unchanged inputs produce the same archive bytes.

## Contents

The package includes maintained implementation and tests, shared configuration,
documentation and the retained evidence selected by Git's tracked/nonignored
file inventory. It includes the editable PowerPoint and its sources. The freshly
built report PDF replaces the versioned PDF in the package, and its build receipt
is added explicitly. The working copy's PDF is left unchanged.

Local settings, private-key files and installed environments are excluded.
Working results, dataset/model caches, temporary reviews and personal notes are
also excluded. Raw evidence archives under `evidence/` retain their exact bytes.
Their frozen experimental source remains separate from the current implementation.
Completed new studies enter this package only after their selected evidence is
retained under the maintained project directories.

## Verify and extract

```bash
.venv/bin/python scripts/package_submission.py verify \
  results/submission-package/submission.tar.gz
extraction=$(mktemp -d)
tar -xzf results/submission-package/submission.tar.gz \
  -C "$extraction"
cd "$extraction/spark-llm"
```

Verification checks the archive inventory and payload hashes without extraction.
Use the included README to configure and test the extracted project. The
[reproduction guide](reproducing-experiments.md) covers local figures and server
execution; [report reproduction](../report/how-to.md) covers the PDF build.
Presentation generation has its separate authoring runtime. Viewing the saved
PowerPoint and checking its evidence do not need that runtime.

## Check the extracted package

With uv and the documented TeX tools installed, run inside the extracted project:

```bash
make setup
make lint
make test
make check-publication
make report-data OUTPUT=results/reproduced-inputs
make publication-assets OUTPUT=results/reproduced-assets
make report OUTPUT=results/reproduced-report
```

The extraction has its own environment. These commands need only packaged
project inputs and installed tools; they do not use personal settings or GPU
servers. Compare the regenerated inputs and assets with `docs/report/data/`,
`docs/report/figures/` and `docs/report/tables/`. The rebuilt PDF is under
`results/reproduced-report/build/`; the package's original build receipt is
`docs/report/build-manifest.json`.

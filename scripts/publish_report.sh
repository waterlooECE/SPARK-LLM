#!/usr/bin/env bash
set -euo pipefail

: "${GITHUB_SHA:?Set GITHUB_SHA to the successfully built main revision}"

git fetch origin main
if [[ "$(git rev-parse FETCH_HEAD)" != "$GITHUB_SHA" ]]; then
    printf 'Skipping PDF publication because main has advanced.\n'
    exit 0
fi

cp results/report-ci/build/report.pdf docs/report/report.pdf
git add -- docs/report/report.pdf
if git diff --cached --quiet -- docs/report/report.pdf; then
    printf 'The checked report PDF is unchanged.\n'
    exit 0
fi

git -c 'user.name=github-actions[bot]' \
    -c 'user.email=41898282+github-actions[bot]@users.noreply.github.com' \
    commit --only -m "Update report PDF for ${GITHUB_SHA:0:7}" -- docs/report/report.pdf

if git push origin HEAD:main; then
    exit 0
fi

git fetch origin main
if [[ "$(git rev-parse FETCH_HEAD)" != "$GITHUB_SHA" ]]; then
    printf 'Skipping PDF publication because main advanced during the push.\n'
    exit 0
fi

printf 'Could not publish the checked report PDF.\n' >&2
exit 1

#!/usr/bin/env bash
set -euo pipefail

: "${GITHUB_SHA:?Set GITHUB_SHA to the successfully built main revision}"

git fetch origin main
if [[ "$(git rev-parse FETCH_HEAD)" != "$GITHUB_SHA" ]]; then
    printf 'Skipping PDF publication because main has advanced.\n'
    exit 0
fi

if (( $# == 0 )); then
    set -- report
fi

built_pdfs=()
published_pdfs=()
for report_name in "$@"; do
    case "$report_name" in
        report|report-human) ;;
        *)
            printf 'Unknown report name: %s\n' "$report_name" >&2
            exit 1
            ;;
    esac

    source_pdf="results/${report_name}-ci/build/${report_name}.pdf"
    if [[ ! -f "$source_pdf" ]]; then
        printf 'Missing checked report PDF: %s\n' "$source_pdf" >&2
        exit 1
    fi

    built_pdfs+=("$source_pdf")
    published_pdfs+=("docs/report/${report_name}.pdf")
done

for index in "${!built_pdfs[@]}"; do
    cp "${built_pdfs[$index]}" "${published_pdfs[$index]}"
done
git add -- "${published_pdfs[@]}"

if git diff --cached --quiet -- "${published_pdfs[@]}"; then
    printf 'The selected report PDFs are unchanged.\n'
    exit 0
fi

git -c 'user.name=github-actions[bot]' \
    -c 'user.email=41898282+github-actions[bot]@users.noreply.github.com' \
    commit --only -m "Update report PDFs for ${GITHUB_SHA:0:7}" -- "${published_pdfs[@]}"

if git push origin HEAD:main; then
    exit 0
fi

git fetch origin main
if [[ "$(git rev-parse FETCH_HEAD)" != "$GITHUB_SHA" ]]; then
    printf 'Skipping PDF publication because main advanced during the push.\n'
    exit 0
fi

printf 'Could not publish the checked report PDFs.\n' >&2
exit 1

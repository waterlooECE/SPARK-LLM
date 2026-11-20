# Experiment 9 paper collection

The four works selected in the [screening](screening.md) were downloaded and
verified on November 17, 2026, in America/Toronto. They support the unchanged
[Nebula GPU batching and input-shape comparison scope](scope.md).

The original PDFs are in the local
[collection folder](../../research_review/experiment9-nebula/README.md).
They remain outside Git, consistent with the repository's research storage.

| Work | Local PDF | Retained version | PDF pages |
|---|---|---|---|
| Lin et al., Parrot | [Open PDF](../../research_review/experiment9-nebula/papers/2024-lin-parrot-osdi24.pdf) | [OSDI 2024 proceedings](https://www.usenix.org/conference/osdi24/presentation/lin-chaofan), including USENIX cover | 18 |
| Fernandez et al., Energy Considerations of Large Language Model Inference and Efficiency Optimizations | [Open PDF](../../research_review/experiment9-nebula/papers/2025-fernandez-energy-considerations-acl.pdf) | [ACL 2025 proceedings](https://aclanthology.org/2025.acl-long.1563/), printed pages 32556-32569 | 14 |
| Zheng et al., BatchLLM | [Open PDF](../../research_review/experiment9-nebula/papers/2026-zheng-batchllm-mlsys.pdf) | [MLSys 2026 Industry Track proceedings](https://proceedings.mlsys.org/paper_files/paper/2026/hash/5b7ae1758452854dee4e962207d38304-Abstract-Conference.html) | 15 |
| Ifath and Haque, Characterizing Performance-Energy Trade-offs of Large Language Models in Multi-Request Workflows | [Open PDF](../../research_review/experiment9-nebula/papers/2026-ifath-multi-request-workflows-arxiv-v1.pdf) | Full [arXiv:2604.09611v1](https://arxiv.org/abs/2604.09611v1) preprint | 25 |

The Ifath/Haque copy is not asserted identical to the published ACM article or
the three-page conference abstract. The BatchLLM copy is the published
proceedings version. Download times do not establish publication dates.

## Verification and organization

All four files passed PDF signature, strict parsing, page-count, title and
author checks. All pages yielded text; title pages and selected experimental
pages were rendered and visually inspected, covering thirteen pages in total.
SHA-256 hashes still match the original download receipts after extraction and
rendering. The PDFs retain their downloaded bytes.

The [paper register](../../research_review/experiment9-nebula/paper-register.json)
records source URLs, selected versions, download dates, file sizes, hashes,
receipts and verification evidence. The local folder also contains
[PDF checksums](../../research_review/experiment9-nebula/SHA256SUMS),
[BibTeX citations](../../research_review/experiment9-nebula/citations.bib),
[searchable text extracts](../../research_review/experiment9-nebula/text/) and
[rendered inspection pages](../../research_review/experiment9-nebula/checks/).
Text extracts are derived search aids; use the original PDFs for figures,
tables and equations.

The frozen selection and screening records remain unchanged. Their historical
pending-download fields describe the earlier selection step; the current
register records completed collection.

## Reading locations

| Work | Experimental sections and figures |
|---|---|
| Parrot | Section 8.2, Figures 11 and 14; PDF pages 11-12 when counting the cover. |
| Energy Considerations | Section 2, Sections 3.1/3.3 and Appendix E; PDF pages 2-5 and 13-14. |
| BatchLLM | Sections 4.1-4.3; Figure 6, Section 4.2.3/Table 2 and Section 4.3.2/Figure 10; PDF pages 7-11. |
| Multi-Request Workflows | Sections 4-5 and Figures 4-5; setup on PDF pages 8-9 and the chain-summarization sweeps in Figure 5 on page 19. |

Collection does not establish a matched performance ranking. Parameter/result
extraction and comparison remain separate work in root [TODO](../../TODO.md).
This step changed no experiment settings, accepted results, report,
presentation or remote pipeline.

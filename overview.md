# ECE 750 T39: Scalable Computer System Design

Fall 2026 course notes, readings, schedules, and project resources for ECE 750 Topic 39 at the University of Waterloo.

> Dates and requirements in this repository are a planning summary. Check **LEARN** for the latest announcements and official deadlines.

## Course at a glance

| Item                 | Details                                                                       |
| -------------------- | ----------------------------------------------------------------------------- |
| Instructor           | Dr. Tahsin Reza ([tahsin.reza@uwaterloo.ca](mailto:tahsin.reza@uwaterloo.ca)) |
| Lectures             | Tuesdays and Thursdays, 2:30-3:50 p.m., EIT 3151                              |
| Student hours        | Thursdays, 1:00-2:00 p.m., DC 2536                                            |
| Course outline       | [UWaterloo outline](https://outline.uwaterloo.ca/viewer/view/np6am9)          |
| Course communication | LEARN for announcements and submissions; Piazza for course-material questions |

The course studies how to design, implement, and evaluate scalable computer systems. Topics include parallel and distributed systems, storage, caching, high-performance computing, big-data analytics, machine-learning systems, cloud and data-center computing, and hardware-software co-design.

## How the course works

The course combines lectures and research-paper discussions with individual tests and reviews, a group programming assignment, and a term-long group project.

- Join both an **Assignment** group and a **Project** group on LEARN.
- Submit every deliverable to the appropriate individual or group dropbox on LEARN.
- Give every uploaded item a unique filename.
- Programming work should use the ECE Linux environment unless the instructor says otherwise.
- The course instructions say not to use generative AI for deliverables.

## Grades

| Component                                          |   Weight | Format                                   |
| -------------------------------------------------- | -------: | ---------------------------------------- |
| Programming assignment                             |       7% | Group                                    |
| Two paper reviews                                  |       8% | Individual; one page each                |
| Two in-class tests                                 |      30% | Individual; closed book; 45 minutes each |
| Leading a paper discussion and class participation |      10% | Individual                               |
| Project proposal                                   |       5% | Group                                    |
| Project presentation                               |      20% | Group                                    |
| Project report                                     |      20% | Group                                    |
| **Total**                                          | **100%** |                                          |

Minimum passing grades:

- Master's students: **65%**
- PhD students: **75%**

### Paper reviews

The two paper reviews are separate from the in-class paper discussion. Each review is an individual submission of at most one page. It should summarize the paper, identify its key contributions, and critically assess gaps in the proposed solution or evaluation methodology.

## Important dates

All dates below are tentative until confirmed on LEARN.

| Date             | Item                                                                             |
| ---------------- | -------------------------------------------------------------------------------- |
| October 6        | Test 1                                                                           |
| October 9        | Project proposal due                                                             |
| October 19       | Paper review 1 due                                                               |
| October 23       | Deadline to arrange the programming-assignment demonstration with the instructor |
| October 27-30    | Programming assignment demonstrations/due window                                 |
| November 17      | Test 2                                                                           |
| November 19      | Paper review 2 due                                                               |
| November 20      | Add the project title and group information to the project schedule              |
| December 3 and 8 | Project presentations                                                            |
| December 11      | Project report, code, and remaining project deliverables due                     |

## How paper discussion works

Research papers serve as case studies of scalability problems and system designs. The current roster asks each student to lead **one** paper during the term.

### Sign up

1. Open the [paper-discussion roster](overview/Paper_discussion_roster.xlsx).
2. Choose a paper and enter your first and last name in a discussion-leader column.
3. Help distribute leaders across the readings: do not become the third, fourth, or fifth leader for a paper while another paper still has fewer than two leaders.
4. Recheck the roster and LEARN before your date in case the schedule changes.

### Prepare

- Read the required paper closely enough to explain its problem, scalability requirements, main design, and evaluation.
- Prepare a short summary of about **10 minutes**. High-level comprehension is sufficient; the goal is to start a useful class discussion, not reproduce every technical detail.
- Identify the paper's main contribution and evidence.
- Bring discussion prompts: assumptions to question, design trade-offs, evaluation gaps, limitations, or possible extensions.
- Use any linked paper slide deck only as a reference. Prepare to explain the material in your own words.

### Lead and participate

The leader briefly introduces the paper, then suggests discussion items or poses questions to the class. Other students are expected to have engaged with the reading and to participate. Both leading and general class participation contribute to the **10% paper-discussion/participation grade**.

### Discussion schedule

| Date         | Topic                                             | Required paper                                                                                            |
| ------------ | ------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| September 22 | Data stores                                       | _Dynamo: Amazon's Highly Available Key-value Store_ (instructor-led)                                      |
| September 24 | Machine learning and edge computing               | _Totoro: A Scalable Federated Learning Engine for the Edge_                                               |
| September 29 | Distributed cache                                 | _An Analysis of Facebook Photo Caching_                                                                   |
| October 1    | Parallel file systems                             | _Facebook's Tectonic Filesystem: Efficiency from Exascale_                                                |
| October 8    | HPC and middleware                                | _Spark Meets MPI: Towards High-Performance Communication Framework for Spark using MPI_                   |
| October 20   | Machine learning                                  | _PipeDream: Generalized Pipeline Parallelism for DNN Training_                                            |
| October 22   | Machine learning and HPC                          | _Efficient Large-Scale Language Model Training on GPU Clusters Using Megatron-LM_                         |
| October 27   | Machine learning                                  | _System Optimizations for Enabling Training of Extreme Long Sequence Transformer Models_                  |
| October 29   | Machine learning                                  | _BitNet: Scaling 1-bit Transformers for Large Language Models_                                            |
| November 3   | Big-data analytics                                | _Dremel: Interactive Analysis of Web-Scale Datasets_                                                      |
| November 5   | Big-data analytics                                | _Pyramid: A General Framework for Distributed Similarity Search_                                          |
| November 10  | Bioinformatics and HPC                            | _HipMer: An Extreme-Scale De Novo Genome Assembler_                                                       |
| November 12  | Cloud and data-center computing                   | _Serverless in the Wild: Characterizing and Optimizing the Serverless Workload at a Large Cloud Provider_ |
| November 19  | Data-center computing                             | _Optimizing Resource Allocation in Hyperscale Datacenters: Scalability, Usability, and Experiences_       |
| November 24  | Analytical models and hardware-software co-design | _A Theoretical Framework for Algorithm-Architecture Co-design_                                            |
| November 26  | HPC and computer networks                         | _Slim Fly: A Cost Effective Low-Diameter Network Topology_                                                |
| December 1   | Neuromorphic computing                            | Paper TBD                                                                                                 |

There are no regular paper discussions during reading week, the two test sessions, or the project-presentation sessions. The roster is the authoritative working list for assigned leaders and linked readings.

## Course project

The group project is worth **45%** and runs through the term. Groups choose a scalable computing problem, a hardware platform, and an implementation framework. The result may be software, hardware, or a co-design, but the design must be technically sound and the experimental methodology must be reproducible.

Deliverables:

1. **Proposal (5%)**: problem, scalability requirements, anticipated design, research methodology, work plan, related work, and all group-member names.
2. **Presentation (20%)**: a 20-minute group presentation followed by about three minutes of questions. Every group member must participate.
3. **Report (20%)**: at least four pages excluding references, in IEEE double-column format. Cover the problem and context, contribution, design choices, implementation, datasets, evaluation methodology, results, comparison with related work, and future work.
4. **Implementation**: submit the code as a `.zip` or tarball with a short how-to document that explains how to run the system and reproduce the experiments. Link to datasets instead of uploading large datasets or output files. Keep the source code in a private repository.

See [Project deliverables](overview/Project_deliverables.txt) for the full requirements.

## Repository guide

- [`overview/`](overview/) - course overview, evaluation, dates, discussion roster, project requirements, and ECE server instructions
- [`reading-materials/`](reading-materials/) - lecture slides, reading notes, and optional material
- [`ssh.md`](ssh.md) - SSH setup notes for course computing resources

Useful source files:

- [Evaluation structure and important dates](overview/Evaluation_structure_and_important_dates.txt)
- [Paper-discussion roster](overview/Paper_discussion_roster.xlsx)
- [Course overview slides](overview/uw_ece_750_t39_lecture_000.pdf)
- [ECE server guide](overview/ece_servers_how-to.pdf)

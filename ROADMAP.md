# Roadmap

Month 0 is January 2027. The project is developed on personal time, about 15 hours a week. Quality gates are fixed;
if work runs slower than planned, the order of the sector adapters gives way, not the tests.

## Phases

| Phase | Months | Main output |
| --- | --- | --- |
| 1. Design | 0–3 | Reference architecture and specification |
| 2. Build | 3–9 | Five working components and the failure-injection suite |
| 3. Validate | 6–12 | Benchmark, reliability and security test results |
| 4. Apply | 9–24 | Three sector adapters; external evaluations and pilots |
| 5. Share | 6–24 | Documentation, articles, talks and workshops |

## Milestones

| Milestone | Target date | What will be in place | How it can be checked |
| --- | --- | --- | --- |
| **M1** | March 2027 | Specification v0.9 and reference architecture; repository with license, contribution and security rules; draft threat model; review requests sent to evaluators | This repository and its history |
| **M2** | September 2027 | Release v0.1: all five components working; twelve-scenario failure-injection suite; reference deployment and documentation | Tagged release; results in `results/` |
| **M3** | December 2027 | Release v1.0; benchmark and reliability report; independent security review | Benchmark report; evaluator findings as issues |
| **M4** | June 2028 | Healthcare and financial-services adapters; at least two written external evaluations | Adapter releases; evaluation reports |
| **M5** | December 2028 | Public-administration adapter; at least one documented pilot with a U.S. organization; v1.x stable | Pilot letter or published case study |
| **M6** | December 2031 | Version 2; co-maintainers from at least two other organizations | `GOVERNANCE.md`; annual report |

## Progress log

| Date | Update |
| --- | --- |
| December 2026 | Repository opened. Specification v0.9, failure-injection plan and draft threat model published (M1 content, ahead of the March 2027 target). Pre-alpha reference core 0.1.0a1 released: all five components in Python, twelve failure-injection scenarios passing in-process. |

A short progress report will be published here every year, including any target that is missed.

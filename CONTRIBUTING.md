# Contributing

Thank you for your interest in OIF. The project is at the specification stage, so the most useful contributions
right now are **reviews of the specification and the failure-injection plan**.

## How to give feedback

1. Read [docs/SPECIFICATION.md](docs/SPECIFICATION.md) and [docs/FAILURE_INJECTION.md](docs/FAILURE_INJECTION.md).
2. Open an issue with the **Specification feedback** template. Please name the section number you are commenting on.
3. For a proposed change to the text, open a pull request that edits the Markdown file directly.

## Ground rules

- Use only synthetic data in examples and tests. Never include real personal, health or financial data.
- Do not contribute code or documents that belong to an employer or client, or that you do not have the right to
  share under the Apache License 2.0.
- Security issues go through [SECURITY.md](SECURITY.md), not public issues.
- Be respectful. This project follows the Contributor Covenant Code of Conduct (see `CODE_OF_CONDUCT.md`).

## After v0.1 (code contributions)

Once code is released, every pull request must:

- pass the existing acceptance and failure-injection tests;
- add tests for new behavior;
- keep the specification and code consistent (update the specification in the same pull request if behavior changes).

## Decisions

Design decisions are recorded as issues labeled `decision`, so the reasoning stays visible in the project history.

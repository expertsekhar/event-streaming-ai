# Contributing

Thank you for helping improve the Event Streaming & AI companion repository.

## Before contributing

- Open an issue for substantial changes or new modules.
- Keep examples aligned with the book's architecture and terminology.
- Do not commit credentials, tokens, private keys, production data, or proprietary datasets.
- Avoid presenting illustrative snippets as production-ready implementations.

## Lab structure

Each runnable lab should include:

1. **Objective** — what the reader will build or learn.
2. **Architecture** — a diagram or clear component/data-flow description.
3. **Prerequisites** — tested language, framework, and service versions.
4. **Setup** — reproducible commands and configuration.
5. **Implementation** — focused, commented source code.
6. **Run** — exact commands to execute the lab.
7. **Expected output** — representative output or observable results.
8. **Validation** — tests or checks proving the intended behavior.
9. **Failure scenarios** — retries, duplicates, unavailable dependencies, and recovery where relevant.
10. **Cleanup** — commands to stop and remove local resources.

## Code quality

- Prefer small, composable modules and explicit configuration.
- Include type hints in Python where useful.
- Handle errors and resource cleanup.
- Document delivery guarantees and idempotency assumptions.
- Use structured logging; never log secrets or sensitive payloads.
- Include automated tests for non-trivial logic.
- Pin or constrain dependencies and explain compatibility.
- Make destructive operations opt-in and clearly labelled.

## Architecture and diagrams

Diagrams should be technically accurate, readable, and kept close to the implementation they describe. Use Mermaid for diagrams that benefit from being version-controlled as text. Add an explanatory caption and describe important trust boundaries and failure paths.

## Pull requests

- Keep pull requests focused.
- Describe the problem, design, test evidence, and any compatibility impact.
- Update the relevant README and book-alignment notes.
- State clearly when code has not been run or integration-tested.

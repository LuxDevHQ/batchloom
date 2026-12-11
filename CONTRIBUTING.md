# Contributing to Tidestream

Thanks for helping. Bug reports, docs fixes and pull requests are all welcome.

## Development setup

You need:

- Go 1.26 or newer, with cgo enabled and a C compiler
  (Xcode Command Line Tools on macOS, `gcc` on Linux, MinGW-w64 on Windows)
- [uv](https://docs.astral.sh/uv/)

```bash
git clone https://github.com/LuxDevHQ/tidestream
cd tidestream
uv sync            # creates .venv, builds the Go core, installs tidestream in editable mode
uv run tidestream version
```

`uv sync` rebuilds the core whenever a file under `core/` changes.

## Checks

Run all of these before opening a pull request. CI runs the same ones on Linux, macOS
and Windows.

```bash
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest
(cd core && go vet ./... && go test -race ./...)
```

## Building a wheel

```bash
uv build --wheel
```

The wheel contains the compiled core for your platform and is tagged
`py3-none-<platform>`, so one wheel serves every supported Python version.

## Project layout

| Path | What it holds |
|---|---|
| `core/` | Go core, built as a C shared library |
| `src/tidestream/` | Python package; `_bindings.py` declares every core export |
| `hatch_build.py` | Build hook that compiles `core/` into the wheel |
| `tests/` | Python tests (Go tests live next to the Go code) |
| `docs/` | Documentation site |
| `examples/` | Runnable examples, executed in CI |

## Pull requests

- Keep each pull request to one change, with tests.
- Add an entry under `[Unreleased]` in `CHANGELOG.md`.
- Design decisions are recorded in `DECISIONS.md`; changes to them are discussed in an issue first.

By contributing, you agree that your contributions are licensed under the Apache License 2.0.

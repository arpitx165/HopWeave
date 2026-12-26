# Working with the Hopweave Git repository

The default branch is `main`. This project starts as a local repository. No remote is required to develop, build or test it.

## Open the project

Run these commands in Terminal on the original machine.

```sh
cd ~/hopweave
git status --short --branch
git log -1 --oneline
git remote -v
source .venv/bin/activate
python -m pytest -q
```

The local checkout has a Python environment. To create one in a fresh checkout, run the following commands from its root using Python 3.9 or newer.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
```

## Find the right files

| Path | Responsibility |
| --- | --- |
| [README.md](README.md) | Installation, usage, privacy settings and limits |
| [PLAN.md](PLAN.md) | Original problem, design decisions and next milestones |
| [TRACE.md](TRACE.md) | JSON contract and timing semantics |
| [src/hopweave/connections.py](src/hopweave/connections.py) | Connection identity, reuse and diagnostic hints |
| [src/hopweave/monitor.py](src/hopweave/monitor.py) | Public client factories, sampling, run context and metrics |
| [src/hopweave/transport.py](src/hopweave/transport.py) | HTTPX adapters, phase capture and response streams |
| [src/hopweave/report.py](src/hopweave/report.py) | Findings, HTML rendering and Prometheus output |
| [src/hopweave/viewer.html](src/hopweave/viewer.html) | Offline inspector template |
| [src/hopweave/compare.py](src/hopweave/compare.py) | Snapshot comparisons and regression checks |
| [src/hopweave/comparison.html](src/hopweave/comparison.html) | Offline side-by-side comparison |
| [examples/compare_runs.py](examples/compare_runs.py) | A complete HTTP 200 compared with a truncated 200 |
| [examples/demo.py](examples/demo.py) | Local HTTPS scenarios |
| [tests/](tests/) | API, privacy, lifecycle and socket tests |
| [benchmarks/local.py](benchmarks/local.py) | In-memory overhead benchmark |
| [pyproject.toml](pyproject.toml) | Package version, dependencies and test configuration |

## Work on a change

Start from a clean working tree. Pick one item from the plan and create a branch. For example, a change to detect stalled streams could start with these commands.

```sh
git switch main
git switch -c fix/stalled-stream
```

Reproduce the issue in a test, change the relevant code, then check behavior and review the diff.

```sh
python -m pytest -q
python examples/demo.py reports/support
python examples/demo.py --timeout reports/stalled
python examples/compare_runs.py
python examples/connections.py
git status --short
git diff --check
git diff
```

The full suite needs a loopback socket. In a restricted environment, run `python -m pytest -q tests/test_monitor.py tests/test_streams.py tests/test_comparison.py tests/test_connections.py` and run the loopback tests separately before release. For transport changes, compare `python benchmarks/local.py` on the same machine before and after the change.

For an example change limited to stream handling and its tests, stage those paths explicitly.

```sh
git add src/hopweave/transport.py tests/test_streams.py
git diff --cached --check
git diff --cached
git commit -m "Record read timeouts after successful response headers"
```

Use the actual paths and a message that describes your change. When a trace field changes, update TRACE.md, the viewer and tests together. Check generated HTML for readable errors and correct JSON downloads. Update PLAN.md when a milestone is verified.

## Keep local data private

The environment, caches, build artifacts and generated reports are ignored. Keep new reports under `reports/` or `artifacts/`. Review staged files for credentials, raw URLs, provider request IDs, private labels and payloads before sharing. Use synthetic fixtures in automated tests.

## Build locally

```sh
python -m pip wheel --no-deps --wheel-dir dist .
```

The wheel includes the offline viewer. A public repository, remote URL, version tag and package release are separate decisions. Check the [release checklist](PLAN.md#before-a-public-release) first.

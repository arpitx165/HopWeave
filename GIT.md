# Contributing to Hopweave

## Set up a checkout

Use Python 3.9 or newer. From an existing checkout, start at the virtual environment step.

~~~sh
git clone https://github.com/arpitx165/HopeWeave.git
cd HopeWeave
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest -q
~~~

The default branch is `main`. The editable install points at `src/`, so you can test changes without publishing a package.

## Find the right files

| Area | Implementation |
| --- | --- |
| Client factories, context and snapshots | [monitor.py](src/hopweave/monitor.py) |
| Request phases, stream completion and reuse | [transport.py](src/hopweave/transport.py) and [connections.py](src/hopweave/connections.py) |
| Service counters, per-path histograms and trace retention | [metrics.py](src/hopweave/metrics.py), [latency.py](src/hopweave/latency.py) and [sampling.py](src/hopweave/sampling.py) |
| Findings, Prometheus, file output and comparisons | [report.py](src/hopweave/report.py) and [compare.py](src/hopweave/compare.py) |
| Offline views | [Timeline](src/hopweave/viewer.html), [aggregate](src/hopweave/summary.html) and [comparison](src/hopweave/comparison.html) |
| Documentation | [README](README.md), [PyPI description](PYPI.md), [trace contract](TRACE.md) and [project plan](PLAN.md) |

## Verify a change

Use the [local HTTPS check](examples/e2e.py) for the complete client and reporting workflow. Run it from the repository root.

~~~sh
python examples/e2e.py
~~~

Expect `PASS` and open `reports/e2e.html`. It contains the All, Slow and Failed tabs, connection table and trace samples. Select the **2** beside `/policy` to see the 429 and retry. Export JSON and compare its contents with `reports/e2e.json`. Both files are replaced on each run.

| Check | Command |
| --- | --- |
| Local HTTPS regression using a temporary directory | `python -m pytest -q tests/test_e2e.py` |
| Percentiles, retention and path rules | `python -m pytest -q tests/test_latency.py tests/test_path_sampling.py` |
| Tests without loopback sockets | `python -m pytest -q --ignore=tests/test_loopback.py --ignore=tests/test_e2e.py` |
| 100,000 in-memory calls with zero traces | `python benchmarks/aggregate.py` |
| Same workload with up to 100 traces | `python benchmarks/aggregate.py --sampled` |
| In-memory client overhead | `python benchmarks/local.py` |

Run the full suite before committing. The in-memory benchmarks use synthetic responses. Use `python examples/connections.py` to inspect actual HTTPS connection reuse.

## Review the change

Keep [field definitions](TRACE.md), tests and affected views together. For changes to aggregate views, capture the three tabs and the selected `/policy` samples from one local HTTPS run. Update captions in both the README and PyPI description. Recheck the other screenshots using `python examples/demo.py reports/support`, `python examples/connections.py` and `python examples/compare_runs.py` when those views change.

Keep generated reports, credentials, virtual environments and build artifacts out of Git. Only reviewed documentation screenshots belong in [docs/images](docs/images/). Inspect visible labels and request metadata before sharing.

~~~sh
git status --short --branch
git diff --check
git diff
~~~

Stage the files relevant to the change. Review `git diff --cached --check` and `git diff --cached --stat` before committing.

## Build locally

~~~sh
python -m pip install build twine
python -m build
python -m twine check --strict dist/hopweave-1.1.0-py3-none-any.whl dist/hopweave-1.1.0.tar.gz
~~~

The wheel contains the Python package and all three offline HTML templates. The source archive also includes examples, tests, benchmarks, Markdown guides and screenshots. See the [release checklist](PLAN.md#before-the-next-release) before preparing a new version.

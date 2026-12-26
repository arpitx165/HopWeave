"""Run python -m hopweave compare BASELINE CURRENT -o STEM."""

import argparse
from pathlib import Path

from .compare import compare


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m hopweave")
    cmd = parser.add_subparsers(dest="command", required=True).add_parser(
        "compare", help="Compare two saved JSON traces without network access"
    )
    cmd.add_argument("baseline", type=Path)
    cmd.add_argument("current", type=Path)
    cmd.add_argument("-o", "--output", required=True, help="Output path without extension")
    cmd.add_argument(
        "--max-slowdown-ms", type=float, help="Maximum allowed increase in median milliseconds"
    )
    cmd.add_argument(
        "--check", action="store_true", help="Fail on regressions or incomplete coverage"
    )
    args = parser.parse_args(argv)
    if {Path(args.output + suffix).resolve() for suffix in (".json", ".html")} & {
        args.baseline.resolve(),
        args.current.resolve(),
    }:
        parser.error("Choose an output stem different from the input traces")
    try:
        diff = compare(args.baseline, args.current, max_slowdown_ms=args.max_slowdown_ms)
        paths = diff.save(args.output)
    except (ValueError, OSError, KeyError, TypeError) as exc:
        parser.error(str(exc))
    print(diff.verdict, *paths, sep="\n")
    return (
        {"no_regression": 0, "regression": 1, "inconclusive": 2}[diff.verdict]
        if args.check
        else 0
    )


if __name__ == "__main__":
    raise SystemExit(main())

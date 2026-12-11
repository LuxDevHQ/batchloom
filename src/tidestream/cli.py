"""The ``tidestream`` command line."""

from __future__ import annotations

import argparse
import json
import platform
import sys
from typing import Optional, Sequence

import tidestream
from tidestream.errors import TidestreamError


def _cmd_version(args: argparse.Namespace) -> int:
    info = {
        "tidestream": tidestream.__version__,
        "core": tidestream.core_version(),
        "python": platform.python_version(),
        "platform": f"{sys.platform}-{platform.machine()}",
    }
    if args.json:
        print(json.dumps(info))
    else:
        width = max(len(k) for k in info)
        for key, value in info.items():
            print(f"{key:<{width}}  {value}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tidestream",
        description="Tidestream: streams and schedules in one import.",
    )
    parser.add_argument(
        "-V", "--version", action="version", version=f"tidestream {tidestream.__version__}"
    )
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    p_version = sub.add_parser("version", help="show Tidestream, core and Python versions")
    p_version.add_argument("--json", action="store_true", help="print JSON")
    p_version.set_defaults(func=_cmd_version)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        parser.print_help()
        return 2
    try:
        result: int = args.func(args)
    except TidestreamError as exc:
        print(f"tidestream: error: {exc}", file=sys.stderr)
        return 1
    return result


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

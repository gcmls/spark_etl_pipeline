from __future__ import annotations

import argparse
import json

from .spark import build_spark
from .pipeline import load_config, run


def cmd_run(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    spark = build_spark()
    try:
        result = run(spark, cfg)
    finally:
        spark.stop()
    print(json.dumps(result, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="spark_etl")
    sub = p.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run")
    r.add_argument("--config", required=True)
    r.set_defaults(func=cmd_run)

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())

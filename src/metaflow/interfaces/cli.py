"""MetaFlow CLI: metaflow demo | run | status | init-db | generate-sources."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from metaflow.application.orchestrator import MetaFlow
from metaflow.pipeline.extraction.simulator import generate_sources


def _print_summary(summary: dict[str, Any]) -> None:
    print(json.dumps({k: v for k, v in summary.items() if k != "gold_rows"}, indent=2))
    rows = summary.get("gold_rows") or []
    if rows:
        print("\nGold companies (by ML score, rule score kept for comparison):")
        for row in rows:
            print(f"  {row['explanation']}")
            if row.get("ml_explanation"):
                print(f"    {row['ml_explanation']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="metaflow", description="MetaFlow GTM data framework")
    parser.add_argument("--root", default=".", help="project root (default: current directory)")
    parser.add_argument("--config", default=None, help="config directory")
    parser.add_argument("--database-url", default=None,
                        help="SQLAlchemy URL; default SQLite, or DATABASE_URL env")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("demo", help="generate synthetic sources and run the full pipeline")
    run_parser = sub.add_parser("run", help="run pipeline layers")
    run_parser.add_argument("--layer", action="append",
                            choices=["extraction", "bronze", "silver", "gold"],
                            help="run only this layer (repeatable)")
    sub.add_parser("status", help="show control-plane counts")
    sub.add_parser("init-db", help="create database schemas/tables")
    sub.add_parser("generate-sources", help="write synthetic Salesforce/HubSpot files")
    sub.add_parser("train-ml", help="train ML lead scorer on synthetic labelled data")
    args = parser.parse_args(argv)
    command = args.command or "demo"

    if command == "generate-sources":
        flow = MetaFlow(root=args.root, config_dir=args.config, database_url=args.database_url)
        paths = generate_sources(flow.simulator_root)
        for source, path in paths.items():
            print(f"{source}: {path}")
        return 0

    flow = MetaFlow(root=args.root, config_dir=args.config, database_url=args.database_url)
    if command == "train-ml":
        print(json.dumps(flow.train_ml(), indent=2))
    elif command == "init-db":
        print(json.dumps(flow.status(), indent=2))
    elif command == "status":
        print(json.dumps(flow.status(), indent=2))
    elif command == "run":
        _print_summary(flow.run(layers=args.layer))
    else:
        _print_summary(flow.demo())
    return 0


if __name__ == "__main__":
    sys.exit(main())

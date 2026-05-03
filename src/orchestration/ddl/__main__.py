import argparse
import runpy

from . import evolution

parser = argparse.ArgumentParser(prog="ddl")
group = parser.add_mutually_exclusive_group()
group.add_argument(
    "--evolution", action="store_true",
    help="Run schema evolution script (ALTER TABLE, never drops columns)",
)
parser.add_argument(
    "--dry-run",
    action="store_true",
    help="With --evolution, show planned ALTER operations without executing",
)
group.add_argument(
    "--reset", action="store_true",
    help="Drop all tables in silver and gold, keep the databases",
)
args = parser.parse_args()

if args.evolution:
    evolution.run(dry_run=args.dry_run)
elif args.reset:
    if args.dry_run:
        parser.error("--dry-run is only valid with --evolution")
    runpy.run_module("src.orchestration.ddl.reset")
else:
    if args.dry_run:
        parser.error("--dry-run is only valid with --evolution")
    runpy.run_module("src.orchestration.ddl.silver")
    runpy.run_module("src.orchestration.ddl.gold")

import argparse
import runpy

parser = argparse.ArgumentParser(prog="ddl")
group = parser.add_mutually_exclusive_group()
group.add_argument(
    "--evolution", action="store_true",
    help="Run schema evolution script (ALTER TABLE, never drops columns)",
)
group.add_argument(
    "--reset", action="store_true",
    help="Drop all tables in silver and gold, keep the databases",
)
args = parser.parse_args()

if args.evolution:
    runpy.run_module("src.orchestration.ddl.evolution")
elif args.reset:
    runpy.run_module("src.orchestration.ddl.reset")
else:
    runpy.run_module("src.orchestration.ddl.silver")
    runpy.run_module("src.orchestration.ddl.gold")

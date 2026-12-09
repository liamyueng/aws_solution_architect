import argparse
import json
import os

import psycopg

from .demo import SCENARIOS, run_scenario
from .store import install_schema


def main():
    parser = argparse.ArgumentParser(description="Replay synthetic AV fault events into PostgreSQL.")
    parser.add_argument("--scenario", choices=(*SCENARIOS, "all"), default="all")
    args = parser.parse_args()
    if "DATABASE_URL" not in os.environ:
        parser.error("Set DATABASE_URL to a dedicated local lab database or use Docker Compose.")
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        install_schema(db)
        scenarios = SCENARIOS if args.scenario == "all" else (args.scenario,)
        for scenario in scenarios:
            print(json.dumps(run_scenario(db, scenario), indent=2))


if __name__ == "__main__":
    main()

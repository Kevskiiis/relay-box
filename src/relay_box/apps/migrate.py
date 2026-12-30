"""Pure psycopg SQL migration CLI: relay-migrate --help."""

import argparse
import json

from relay_box.config.settings import MigrationSettings
from relay_box.migrations.runner import (
    MigrationError,
    downgrade,
    open_migration_connection,
    status,
    upgrade,
)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        description="Apply, roll back, or inspect PostgreSQL SQL migrations"
    )
    commands = result.add_subparsers(dest="command", required=True)
    up = commands.add_parser("upgrade", help="Apply pending migrations")
    up.add_argument("--target", default=None, help="Stop after applying this version")
    down = commands.add_parser("downgrade", help="Roll back applied migrations")
    group = down.add_mutually_exclusive_group()
    group.add_argument("--steps", type=int, default=1)
    group.add_argument("--target", default=None, help="Roll back down to this version")
    commands.add_parser(
        "status", help="Show applied/pending migrations and check hashes"
    )
    return result


def main() -> None:
    args = parser().parse_args()
    settings = MigrationSettings()
    try:
        with open_migration_connection(settings) as connection:
            if args.command == "upgrade":
                applied = upgrade(connection, target=args.target)
                print(json.dumps({"applied": applied}))
            elif args.command == "downgrade":
                rolled_back = downgrade(
                    connection, steps=args.steps, target=args.target
                )
                print(json.dumps({"rolled_back": rolled_back}))
            else:
                result = status(connection)
                print(
                    json.dumps({"applied": result.applied, "pending": result.pending})
                )
    except MigrationError as exc:
        parser().exit(1, f"error: {exc}\n")


if __name__ == "__main__":
    main()

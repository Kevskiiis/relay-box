"""Operator CLI entrypoint: relay-cli --help."""

import argparse
import asyncio
import json
from datetime import datetime
from uuid import UUID

from relay_box.config.settings import MigrationSettings
from relay_box.infrastructure.database import Database
from relay_box.modules.endpoints import revoke_previous_secret
from relay_box.modules.tenants import SCOPES, TenantOperator


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Manage tenants and credentials")
    result.add_argument("--operator", required=True, help="operator identity for audit")
    commands = result.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create-tenant")
    create.add_argument("name")
    issue = commands.add_parser("issue-key")
    issue.add_argument("tenant_id", type=UUID)
    issue.add_argument(
        "--scope", action="append", choices=sorted(SCOPES), required=True
    )
    issue.add_argument("--expires-at", type=datetime.fromisoformat)
    revoke = commands.add_parser("revoke-key")
    revoke.add_argument("tenant_id", type=UUID)
    revoke.add_argument("credential_id", type=UUID)
    revoke_secret = commands.add_parser(
        "revoke-previous-secret",
        help="Immediately clear an endpoint's previous signing secret slot",
    )
    revoke_secret.add_argument("tenant_id", type=UUID)
    revoke_secret.add_argument("endpoint_id", type=UUID)
    return result


async def run(args: argparse.Namespace) -> None:
    database = Database(MigrationSettings().database)
    await database.open()
    try:
        service = TenantOperator(database)
        result: dict[str, str | bool]
        if args.command == "create-tenant":
            tenant_id = await service.create_tenant(args.name, args.operator)
            result = {"tenant_id": str(tenant_id)}
        elif args.command == "issue-key":
            issued = await service.issue(
                args.tenant_id, args.scope, args.operator, args.expires_at
            )
            result = {
                "tenant_id": str(issued.tenant_id),
                "credential_id": str(issued.credential_id),
                "key": issued.key,
            }
        elif args.command == "revoke-previous-secret":
            cleared = await revoke_previous_secret(
                database,
                str(args.tenant_id),
                str(args.endpoint_id),
                args.operator,
            )
            if not cleared:
                raise ValueError("endpoint not found")
            result = {
                "tenant_id": str(args.tenant_id),
                "endpoint_id": str(args.endpoint_id),
                "previous_secret_revoked": True,
            }
        else:
            await service.revoke(args.tenant_id, args.credential_id, args.operator)
            result = {"credential_id": str(args.credential_id), "revoked": True}
        print(json.dumps(result))
    finally:
        await database.close()


def main() -> None:
    args = parser().parse_args()
    try:
        asyncio.run(run(args))
    except ValueError as exc:
        parser().exit(1, f"error: {exc}\n")


if __name__ == "__main__":
    main()

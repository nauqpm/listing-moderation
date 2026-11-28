"""Internal retry operations against the configured session database."""

import argparse
import json
import sys
from uuid import UUID

from listing_moderation.adapters.inbound.worker import create_worker_engine
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationUnitOfWork,
)
from listing_moderation.application.errors import (
    DatabaseInternalError,
    DatabaseUnavailableError,
    RequeueError,
)
from listing_moderation.config import load_settings


def _listing_id(value: str) -> UUID:
    try:
        parsed = UUID(value)
        if str(parsed) != value.lower():
            raise ValueError
        return parsed
    except ValueError:
        raise argparse.ArgumentTypeError("listing-id must be a hyphenated UUID") from None


def _limit(value: str) -> int:
    try:
        parsed = int(value)
        if not 1 <= parsed <= 100:
            raise ValueError
        return parsed
    except ValueError:
        raise argparse.ArgumentTypeError("limit must be an integer between 1 and 100") from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    inspect = commands.add_parser("inspect-blocked", help="List blocked work (JSON lines)")
    inspect.add_argument("--limit", type=_limit, default=20)
    requeue = commands.add_parser("requeue", help="Reset one blocked processing generation")
    requeue.add_argument("--listing-id", type=_listing_id, required=True)
    args = parser.parse_args(argv)
    engine = None
    try:
        engine = create_worker_engine(load_settings())
        store = PostgresAutomatedModerationUnitOfWork(engine)
        if args.command == "inspect-blocked":
            for row in store.inspect_blocked(limit=args.limit):
                print(json.dumps(row, default=str, sort_keys=True))
        else:
            generation = store.requeue_blocked(args.listing_id)
            print(json.dumps({"listing_id": str(args.listing_id), "retry_generation": generation}))
        return 0
    except RequeueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (DatabaseUnavailableError, DatabaseInternalError):
        print(
            "error: database operation failed; inspect persisted state before retrying",
            file=sys.stderr,
        )
        return 1
    except Exception:
        print("error: operator command failed", file=sys.stderr)
        return 1
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    sys.exit(main())

"""CLI: run the worker, or inspect processed events and the DLQ.

Usage:
    python -m streamline.cli worker            # start the consumer worker
    python -m streamline.cli status <event_id>  # show a processed event
    python -m streamline.cli order <order_id>   # show an order projection
    python -m streamline.cli dlq                # list dead-lettered events
"""

from __future__ import annotations

import json
import sys
from uuid import UUID

from . import store


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print(__doc__)
        return 2
    cmd, rest = args[0], args[1:]
    if cmd == "worker":
        from .consumer import main as worker_main

        worker_main()
        return 0
    if cmd == "status" and rest:
        with store.connect() as conn:
            row = store.get_event_status(conn, UUID(rest[0]))
        print(json.dumps(row, indent=2, default=str) if row else "not processed yet")
        return 0 if row else 1
    if cmd == "order" and rest:
        with store.connect() as conn:
            row = store.get_order(conn, rest[0])
        print(json.dumps(row, indent=2, default=str) if row else "order not found")
        return 0 if row else 1
    if cmd == "dlq":
        with store.connect() as conn:
            rows = store.list_dead_letters(conn)
        print(json.dumps(rows, indent=2, default=str))
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

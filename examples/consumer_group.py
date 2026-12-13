"""A consumer group: start this program several times to share the work.

    python examples/consumer_group.py ./data          # consume until Ctrl-C
    python examples/consumer_group.py ./data --once   # publish a few orders, drain, exit (CI)

Each running copy joins the group "billing"; the topic's 4 partitions are split
between them, and if one copy stops, the others take over its partitions.
"""

from __future__ import annotations

import sys

import batchloom

app = batchloom.open(sys.argv[1] if len(sys.argv) > 1 else "./data")
orders = app.topic("orders", partitions=4)
billed: list[int] = []


@orders.consume(group="billing", batch_size=50)
def bill(batch: list[batchloom.Message]) -> None:
    # Offsets are committed after this returns. If it raises, or the process dies,
    # the batch is delivered again: keep this idempotent (e.g. upsert by order id).
    for msg in batch:
        billed.append(msg.value["id"])


if __name__ == "__main__":
    if "--once" in sys.argv:
        orders.publish_many(
            batchloom.Record({"id": i, "total": 10.0 * i}, key=f"customer-{i % 5}")
            for i in range(200)
        )
        app.run_once()
        info = orders.group_info("billing")
        print(f"billed {len(set(billed))} orders; lag {info.total_lag}")
    else:
        app.run()

"""An hourly extract -> transform -> load pipeline.

Run it as a service (the pipeline runs at the top of every hour)::

    python examples/hourly_pipeline.py ./data

or run it once now and print the result (this is what CI does)::

    python examples/hourly_pipeline.py ./data --once
"""

from __future__ import annotations

import sys

import batchloom

app = batchloom.open(sys.argv[1] if len(sys.argv) > 1 else "./data")


@app.task(retries=3, retry_delay=10, timeout=300)
def extract() -> list[dict[str, float]]:
    # Fetch from an API or a database here. Retried up to 3 times if it raises.
    return [{"amount": 120.0}, {"amount": 80.5}, {"amount": -20.0}]


@app.task
def transform(rows: list[dict[str, float]], min_amount: float) -> list[float]:
    return [r["amount"] for r in rows if r["amount"] >= min_amount]


@app.task(timeout=300)
def load(amounts: list[float]) -> dict[str, object]:
    run = batchloom.current_run()
    # Write to your warehouse here; make it idempotent (it may be retried).
    return {"hour": run.logical_time.isoformat(), "count": len(amounts), "total": sum(amounts)}


@app.pipeline(schedule="0 * * * *", timezone="UTC")
def hourly_sales() -> None:
    load(transform(extract(), min_amount=0))


if __name__ == "__main__":
    if "--once" in sys.argv:
        run_id = app.trigger("hourly_sales")
        app.run_once()
        print(app.run_info(run_id).status, app.result(run_id, "load"))
    else:
        app.run()  # until Ctrl-C / SIGTERM

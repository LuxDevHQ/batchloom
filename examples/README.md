Runnable examples. CI runs each one with `--once` against a temporary store.

| Script | Shows |
|---|---|
| [`hourly_pipeline.py`](hourly_pipeline.py) | Tasks with retries and timeouts, an hourly pipeline, `trigger`, `run_once`, `current_run()` |
| [`consumer_group.py`](consumer_group.py) | A consumer group shared by several processes, `@topic.consume`, `run_once`, lag |

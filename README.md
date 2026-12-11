# Tidestream

**Streams and schedules in one import.**

Tidestream is an embedded, file-backed event log with consumer groups, plus a cron and
event-triggered pipeline scheduler, in one Python package. It needs no server: the
storage engine is a Go library shipped inside the wheel, and your code stays in Python.

> **Status: pre-alpha (v0.1 in development).** The API below is the v0.1 target and is not
> implemented yet. Track progress in [CHANGELOG.md](CHANGELOG.md).

```python
import tidestream

app = tidestream.open("./data")
orders = app.topic("orders", partitions=4)

orders.publish({"id": 1, "total": 42.0})


@orders.consume(group="billing", batch_size=100)
def bill(batch): ...


@app.pipeline(schedule="0 * * * *")
def hourly():
    load(transform(extract()))


app.run()
```

## Install

```bash
pip install tidestream
```

Wheels are published for Linux (x86_64, aarch64), macOS 13+ (x86_64, arm64) and Windows (x86_64),
for Python 3.9 and newer. You do not need Go to install a wheel.
Alpine and other musl-based Linux are not supported yet (use a glibc-based image such as
`python:3.13-slim`).

```bash
tidestream version
```

## Building from source

Needs Go 1.26+ and a C compiler (cgo), plus [uv](https://docs.astral.sh/uv/).
See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

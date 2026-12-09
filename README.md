# Event sourcing helpers
[![CI](https://github.com/fyndiq/eventsourcing_helpers/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/fyndiq/eventsourcing_helpers/actions/workflows/ci.yml)
[![coverage](https://codecov.io/gh/fyndiq/eventsourcing_helpers/branch/master/graph/badge.svg)](https://codecov.io/gh/fyndiq/eventsourcing_helpers)
[![version](https://img.shields.io/pypi/v/eventsourcing-helpers.svg)](https://pypi.org/project/eventsourcing-helpers/)
[![downloads](https://img.shields.io/pypi/dm/eventsourcing-helpers.svg)](https://pypi.org/project/eventsourcing-helpers/)
[![license](https://img.shields.io/pypi/l/eventsourcing-helpers.svg)](https://pypi.org/project/eventsourcing-helpers/)

A Python library for practicing the event sourcing pattern using DDD.

## Installation

Python 3.11 or newer is required. Create or activate a virtual environment before installing. From public PyPI:

```sh
uv venv
uv pip install --index https://pypi.org/simple eventsourcing-helpers
```

For qlty, configure Google Application Default Credentials with access to its Artifact Registry repository, then install the Google keyring helper and package:

```sh
uv tool install --with keyrings.google-artifactregistry-auth==1.1.2 keyring==25.7.0
uv pip install --index https://oauth2accesstoken@europe-north1-python.pkg.dev/fyndiq/qlty/simple/ --keyring-provider subprocess eventsourcing-helpers
```

For a specific version, use `eventsourcing-helpers==<version>` in either install command.

### uv projects using qlty

The `uv pip install --index` command above gives qlty priority but permits fallback to public PyPI when a package is absent. For a uv project that must resolve both `eventsourcing-helpers` and its transitive dependency `confluent-kafka-helpers` only from qlty, merge this configuration into the consuming project's root `pyproject.toml`. Preserve its other dependencies and uv settings. If `qlty` is already defined, reuse it without changing its `explicit` or `default` settings; other private dependencies may rely on them:

```toml
[project]
dependencies = ["eventsourcing-helpers>=2.5.0,<3"]

[tool.uv]
keyring-provider = "subprocess"
constraint-dependencies = ["confluent-kafka-helpers>=1.8.0"]

[[tool.uv.index]]
name = "qlty"
url = "https://oauth2accesstoken@europe-north1-python.pkg.dev/fyndiq/qlty/simple/"
explicit = true

[tool.uv.sources]
eventsourcing-helpers = { index = "qlty" }
confluent-kafka-helpers = { index = "qlty" }
```

Use the same Google Application Default Credentials and keyring helper described above. In this example, the explicit index serves only packages assigned to it; other dependencies can still resolve from public PyPI.

A library's published dependency metadata names its dependencies without carrying its uv source configuration into consuming projects. Configure both source mappings in the consumer. With uv 0.13.5, the versioned root constraint also activates the source mapping for the transitive Kafka helper; the mapping alone or a constraint without a version specifier does not. The `>=1.8.0` constraint matches the requirement published by `eventsourcing-helpers` 2.5.0. It keeps the Kafka helper transitive without adding another version restriction. See uv's [dependency sources](https://docs.astral.sh/uv/concepts/projects/dependencies/#dependency-sources) and [constraints](https://docs.astral.sh/uv/reference/settings/#constraint-dependencies).

Update the lockfile, upgrading the two helpers if they are already locked:

```sh
uv lock --upgrade-package eventsourcing-helpers --upgrade-package confluent-kafka-helpers
```

Before installing, inspect both helpers' entries in `uv.lock`. Each `source.registry` must be `https://europe-north1-python.pkg.dev/fyndiq/qlty/simple/`, and its wheel and sdist URLs, where present, must point to that Artifact Registry repository. Check the selected versions and review other lockfile changes before committing it. Then verify installation from the lockfile with a fresh cache:

```sh
uv sync --frozen --no-cache
```

## Development

Use Python 3.11 and uv 0.13.1 for development. Run `just setup` to install the
locked development and optional dependencies, then `just test`. Run `just build` to build a wheel
and source distribution. `just fix` formats library code and tests;
`just pip-update` updates the lockfile and environment.

Use Conventional Commit messages. Package changes need `fix:`, `feat:`, or a
breaking-change marker so Commitizen can calculate the next version. CI validates
all introduced commit messages, builds distributions, and previews the release.
Merges to `master` publish through the release workflow. See [Releases](docs/releases.md) for service verification, pre-releases, and recovery.
Direct uploads through `just publish` are disabled.

## Kafka batch processing

Choose one consumer mode per worker. Use
`MessageBus.consume_batch(handler, batch_size=100, timeout=0.1, delivery_timeout=30.0)`
with a callable that takes a list of messages, or use
`Consumer.consume_batch(batch_size=100, timeout=0.1, delivery_timeout=30.0)`
with an existing handler. By default, `Handler.handle_batch(messages)` calls
`handle(message)` in order with each message's own headers and trace context.
Override it for bulk processing. The batch size is a maximum and timeouts are
in seconds.

Publish with `MessageBus.produce_many(records)` and set each record's `source` to
the input that caused it. This gives each output its own source headers and
trace context. Use `message.process()` when calling existing handlers
that publish without an explicit source.

The managed Kafka loop waits for output delivery before committing input
offsets for the batch. A failed batch can replay earlier records that already
ran. Process records in the supplied order to preserve order within each
partition. Kafka provides no global ordering across partitions. Delivery is
at least once, so applications own replay safety for business writes and
emitted events.

See the [migration guide](MIGRATION.md#opt-in-to-kafka-batches) for an example
and the manual offset API.

## Single-message Kafka offset commits

The Kafka backend marks a message as consumed only after its handler returns. How depends on
`enable.auto.commit` in the consumer config:

- `False` (default): the offset is committed synchronously after each handled message.
- `True`: the offset is stored with `store_offsets()` after each handled message, and librdkafka
  commits stored offsets in the background. **You must also set
  `"enable.auto.offset.store": False`.** Otherwise librdkafka stores each offset as soon as the
  message is polled, before the handler runs, so a crash or shutdown can commit messages that
  were never handled.

If the handler produces Kafka events, also set the producer `flush` option to `True`. In the
auto-commit case above, the offset is stored after the handler and committed in the background.
Without a flush, output events may still be in the producer's memory when that offset is stored. If
the process hard-crashes then, the input message counts as done but its output events are lost.
Flushing first makes the broker acknowledge the output events before the offset is stored, so a crash
can only replay the input message.

```python
"backend_config": {
    "producer": {
        "flush": True,
    },
    "consumer": {
        "enable.auto.commit": True,
        "enable.auto.offset.store": False,
    },
}
```

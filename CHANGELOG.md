## v2.5.0 (2026-12-09)

### Feat

- expose event dispatch results to batch handlers ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- integrate producer-wide batch delivery and record processing spans ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- confirm Kafka delivery before acknowledging batches ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))

### Fix

- propagate mock batch headers from current context ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- Apply suggestion from @viktormelker ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- reuse sequential handling and producer delivery in batches ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- delegate batch delivery and model mock partition offsets ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- declare minimum Kafka batch dependency ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- pin published Kafka batch release candidate ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- pin batch Kafka helpers for CI ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))
- defer batch mock shutdown helper import ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))

### Refactor

- align batch fixture name and Kafka imports ([#140](https://github.com/fyndiq/eventsourcing_helpers/pull/140))

## v2.4.6 (2026-12-03)

### Fix

- mask URL passwords with urlsplit instead of a regex ([#134](https://github.com/fyndiq/eventsourcing_helpers/pull/134))
- redact credentials in snapshot and offset watchdog backend logs ([#134](https://github.com/fyndiq/eventsourcing_helpers/pull/134))
- redact credentials in message bus backend log ([#134](https://github.com/fyndiq/eventsourcing_helpers/pull/134))

## v2.4.5 (2026-11-24)

### Fix

- **docs**: use just recipes in README ([#120](https://github.com/fyndiq/eventsourcing_helpers/pull/120))

## v2.4.4 (2026-11-24)

### Fix

- use setup recipe for commit hooks ([#136](https://github.com/fyndiq/eventsourcing_helpers/pull/136))
- install commitizen commit-msg hook ([6fd730a](https://github.com/fyndiq/eventsourcing_helpers/commit/6fd730a1fd48b411038aaf4d058a8a403be2df0f))

## v2.4.3 (2026-11-23)

### Fix

- **PLA-625**: grant facilitator checks read permission ([#133](https://github.com/fyndiq/eventsourcing_helpers/pull/133))

## v2.4.2 (2026-11-06)

### Fix

- **ci**: allow historical merges during release preparation ([#127](https://github.com/fyndiq/eventsourcing_helpers/pull/127))
- **ci**: verify baseline tags against retained release commits ([#126](https://github.com/fyndiq/eventsourcing_helpers/pull/126))
- **ci**: automate dual PyPI and qlty releases ([#126](https://github.com/fyndiq/eventsourcing_helpers/pull/126))

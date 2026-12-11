# AGENTS.md

This is the only instruction file. CLAUDE.md just imports it.

Guidance for coding agents when working in this repository.

## What this repo is

Complete, runnable examples for [Flechtwerk](https://github.com/bsure-analytics/flechtwerk)
(PyPI `flechtwerk`). It **complements** the framework's own docs: the main repo
keeps minimal quickstart snippets (CI-tested via testcontainers); this repo
carries full scenarios with real infrastructure, **pinned to a released PyPI
version and upgraded deliberately**, and doubles as an integration test of the
published package the way a consumer uses it.

Examples must read as if the framework's authors wrote them: study the pinned
framework source (`github.com/bsure-analytics/flechtwerk` at the pinned tag —
especially `flechtwerk.testing` and `tests/integration/`) and reuse its idioms
rather than inventing parallel ones.

## Commands

Task runner: poe. `uv run poe --help` lists every target with its help text.

## The shared stack

One `docker-compose.yaml` at the repo root — six long-running services plus two
one-shots (`kafka-init` and the ELR-downgrading `kafka-features`), no profiles,
no override files. Ports: Kafka `9092` (host) / `kafka:19092` (in-network),
Kafbat UI `8080`, Mosquitto `1883`, ClickHouse `8123` HTTP + `9000` native,
Prometheus `9090`, Grafana `3000` (anonymous). ClickHouse holds all example
output in the **one** `flechtwerk` database (created by
`clickhouse/init/01-init.sql`) — deliberately not the built-in `default`, and
deliberately not one database per example. `default` is the unqualified-
resolution target every client lands in without asking, so app tables there mix
with ad-hoc scratch and can't be dropped as a unit; a named DB is the "this
stack's data" boundary and matches how a real deployment looks. One DB (not
per-app) because the demo presents a **single output surface** — one Grafana
datasource, one `SHOW TABLES FROM flechtwerk` — and because the `<pipeline>_`
table prefix already tracks *the pipeline the data belongs to, not the process
that wrote it*: the `clickhouse_sink` example writes `adsb_positions`, so
per-app DBs would force it to either reach into another app's DB (`adsb.*`) or
mislabel the data's pipeline (`sink.*`). The per-app-teardown upside never pays
off here anyway — `setup-<key>` is `CREATE TABLE IF NOT EXISTS` and the only
reset is `poe clean` dropping the whole volume. Every SQL reference is
**fully-qualified** (`flechtwerk.<table>`) rather than relying on a session
default: `setup.py` applies `clickhouse.sql` one statement per HTTP request (a
`USE` wouldn't carry across requests), and materialized views / polygon
dictionaries bind their DB at creation time — qualification keeps the schema
file self-contained and re-runnable. Kafka persists across restarts (the
`kafka-init` one-shot `chown`s the volume to the Kafka broker's uid). Prometheus
scrapes host-run stages via `host.docker.internal:<port>`. Grafana provisions
datasources + dashboards under `grafana/`: a per-example dashboard for the
examples that ship one (adsb ships two — `adsb-flight-tracker` and
`adsb-aviation-events` — and f1 ships three — `f1-live-timing`, `f1-strategy`
and `f1-season` — plus fermentation), and the shared `observability`
and `stream-data`.

FRET Studio reads the `flechtwerk` database as the read-only user `studio`
(`clickhouse/users.d/studio.xml`: `readonly = 2`, `max_execution_time` 60 CONST,
`SELECT`/`dictGet` on `flechtwerk.*` and `SELECT` on three system tables, nothing
more). It charts only a table or view with a column named exactly `__time` and reads
every other one whole, as a lookup. So every table meant for charts gets one, from
the time its rows are about, in its `clickhouse.sql`: an append-only `MergeTree` an
`ALTER TABLE … ADD COLUMN IF NOT EXISTS __time DateTime64(3, 'UTC') ALIAS <column>`
(a `Date` column cast plainly, `ALIAS changed_on`: a `toDateTime64(…, 'UTC')` with a
time-zone argument stops ClickHouse pruning by it), a `ReplacingMergeTree` a view
`<table>_v` reading it `FINAL` with `<column> AS __time` and no `__time` on the
table, so its unmerged duplicates are never charted. Dimension tables (`f1_sessions`,
`f1_drivers`, the boundaries) and tables without a time stay lookups. The README's
"Reading it from FRET Studio" lists every table's choice.

Stages run **on the host** (`uv run poe run-<example>`) and connect to
`localhost` ports; the stack is only the infrastructure.

## Pinning rule (deliberate, not automatic)

- `flechtwerk` is pinned to an **exact** version in `pyproject.toml`
  (`flechtwerk[mqtt]==X.Y.Z`), never a path/git dependency, with the full
  resolution in `uv.lock`. `requires-python = "==3.15.*"` — one version, not a
  range (the framework supports 3.12+; the examples pin the current release).
- Docker images are pinned to **specific** tags (no `:latest`).
- To upgrade: bump the pin, `uv lock`, bump image tags, then re-verify — the
  tests and a live end-to-end pass are the proof.

## The three test tiers

Every example ships tests in three tiers mirroring the framework's own suite.
Unit tiers (1 + 2) must run **Docker-free**.

1. **Pure logic** — no framework, no mocks. A stage's core is a plain async
   generator; build a `State`, drive it, collect the yielded `Message`/`State`,
   assert. Factor the pure logic out of any I/O (HTTP/DB) so this tier can drive
   it directly — it is the two-yield contract's biggest payoff. File:
   `tests/logic_test.py`.
2. **Runner tier** — the shipped `flechtwerk.testing` doubles only
   (`FakeKafkaConsumer`/`FakeKafkaProducer`, `InMemoryStateStore`,
   `FakeMqttConnection`/`make_mqtt_message`, `make_record`, `RecordingObserver`).
   Wire the real `ExtractorRunner`/`TransformerRunner` (or `_FlechtwerkModule`)
   over those fakes and drive `poll_one` / `process_batch`, asserting on
   `producer.sent` and the state store. Stub any external client (HTTP via
   `httpx.MockTransport`; a DB client via a small app-level fake — that is not
   "parallel scaffolding", which means reinventing the framework's own fakes).
   File: `tests/runner_test.py`.
3. **Integration** — testcontainers (ephemeral Kafka / Mosquitto / ClickHouse),
   marked `pytest.mark.integration`, run with `-m integration`. Session-scoped
   container fixtures live in the repo-root `conftest.py` (`kafka_bootstrap`,
   `clickhouse`, `mosquitto`, `unique_*`). Files under `tests/integration/`.

## Example layout

Each example is a package under `examples/<name>/` — self-contained, with one
deliberate exception: `clickhouse_sink` consumes example 1's output topic and
imports its typed attributes (`examples.adsb_flight_tracker.attributes`) rather
than redeclaring the wire schema, so the two can't drift.

Each `<stage>.py` exports a module-level `stage` (an `Extractor`/`Transformer`);
`__main__.py` is a thin dispatcher that maps a stage name to
`examples._runner.run(stage, ...)` with that stage's demo constants, run via
`python -m examples.<name> <stage>` (a single-stage example may omit the name).
`examples/_runner.py` is the one copy of the logging + `Flechtwerk.of(...).run()`
boilerplate — don't reinvent it per example. `chaos_harness` is the deliberate
exception: its `__main__` reads env vars (the harness spawns fenced copies) and
runs metrics-off, but still calls `_runner.run(...)`. `examples/_setup.py` is the
setup-time twin: shared ops helpers each `setup.py` imports (e.g.
`quiet_fresh_topic_produce_race`, which silences aiokafka's guaranteed-transient
`NotLeaderForPartitionError` when seeding a just-created topic — the controller
names a leader before the Kafka broker finishes becoming one, so the first produce
retries once; metadata-level waiting can't close that window).

**Naming**: every example has one **key** — its Kafka prefix (`adsb`, `gdelt`,
`gtfs`, `smard`, `fermentation`, `chaos`, `odds`, `wildfire`, `f1`, `tmdb`; the sink's ops key is `sink`) — and one
**display title** (`ADS-B Flight Tracker`, `GTFS German Rail Delays`, …). The two are
**not independent**: the key is the *first token of the folder*, i.e. of
snake_case(title) — `odds_arbitrage_radar` → `odds`, `wildfire_watch` → `wildfire`. Every
example obeys this but two: the sink (ops key `sink`) and `TMDB - The Movie Database`,
whose folder `the_movie_database` spells out the acronym and drops it, so its key `tmdb` is
the title's first token rather than the folder's — still no invented key, since
`tmdb` appears in the title. Don't invent a key
that doesn't appear in the title: a synonym (`fires` for `wildfire_watch`) leaves the repo
with two competing prefixes for one example and every derived name has to pick a side.
Everything else derives from those two: topics and consumer groups are
`<key>-*`; ClickHouse tables are `<key>_*`, prefixed by the pipeline the data
belongs to (which is why the sink writes `adsb_positions`); the folder is
snake_case(title) (TMDB's excepted, above); the Grafana dashboard file is kebab-case(title) under
`grafana/dashboards/`, its title `Flechtwerk — <Title>`, its uid
`flechtwerk-<key>` (a secondary dashboard suffixes it: `flechtwerk-adsb-events`);
poe targets are `setup-<key>` / `run-<key>[-<stage>]` / quickstart `<key>`; the
Prometheus `example` label is the folder name. A README H1 is the display
title, optionally followed by an em-dash tagline (`Chaos Harness — an
Exactly-Once Proof`). An example's host metrics port follows the allocation in
`prometheus/prometheus.yml`; the chaos harness runs metrics-off, because its rapid
SIGKILL restarts would race to rebind a scrape port.

An extractor
takes one config record per poll target, keyed on a compacted config topic (any producer,
Kafbat included, works too); a transformer consumes a partitioned input topic instead.

The five examples with load-bearing design rationale carry it in their own
`examples/<name>/AGENTS.md`, which loads only when you work under that directory:
`adsb_flight_tracker` (staged polygon-dictionary reverse geocoding),
`odds_arbitrage_radar` (N-source fan-in), `wildfire_watch` (spatiotemporal
sessionization, the first example needing an API key), `f1_live_timing`
(the append-only-file cursor) and `the_movie_database` (reference data as a change
stream, the credential encrypted on the config topic).

## Conventions carried from the framework (keep these)

- **No environment-variable magic inside stages.** All configuration is injected
  by the caller (`Flechtwerk.of(...)`, or a config topic record). `setup.py` /
  `__main__.py` are the ops callers and may hold demo constants. Three `__main__.py`s
  deliberately read the environment *as the ops caller* and inject what they find:
  `chaos_harness` (an env-driven `application_id`, to prove transactional fencing), and
  `wildfire_watch` and `the_movie_database` (the keyring *path*, `FLECHTWERK_KEYRING`, read by
  `examples/_setup.load_keyring` and injected as `_runner.run(keyring=…)`). The rule holds
  where it matters — no stage touches `os.environ`, and since no credential is a constructor
  argument any more, every stage module has its module-level `stage` singleton.
- **A credential on a config topic goes through `ENCRYPTED`** (`flechtwerk[secrets]`,
  0.17.0) — written from stdin by the example's `request-*` tool, ciphertext `flenc:jwe:…` on
  the wire, decrypted on read by stages started with the keyring, which the ops caller injects
  through `_runner.run(keyring=…)`. Key material never enters a stage module or a topic in the
  clear. The config store is one namespace that the extractor polls entirely, which leaves two
  shapes, and the repo shows both: **on every target record** (`the_movie_database` — the token is an
  attribute of each of three feed records, so there is nothing to skip) or **one record on a
  topic of its own** (`wildfire_watch` — the MAP_KEY on `wildfire-credentials`, read with
  `self.configs.get("firms")`; the extractor's `poll`/`enrich_config` skip that entry, `firms`
  is a reserved region slug, and requesting one of ~350 world-watch regions never touches the
  secret). Pick the second when targets are many or written often. A secret that is part of a
  URL (FIRMS' is) also means quieting httpx's INFO request log in the ops caller. The secret counters (`flechtwerk_secret_decrypts_total`,
  `flechtwerk_keyring_keys_loaded`) on the metrics endpoint are the proof it is in use. Host
  metrics ports `9124`/`9125`/`9126` are the TMDB stages' (changes, split, catalog).
- **`metrics_labels` must be non-empty** when `metrics_port > 0`: the framework's
  `PrometheusObserver` calls `.labels(**metrics_labels)` on every metric, so `{}`
  crashes at startup. Pass at least one label (e.g. `{"client_id": client_id}`).
  Metrics are named `flechtwerk_*`; the `example` and `stage`
  (`extractor`/`transformer`) labels the dashboards filter on are added by the
  Prometheus scrape config, so don't also set them in the app.
- **`client_id`** is the process identity — unique per instance, stable across
  restarts; it anchors transactional-producer fencing and the MQTT session.
- Typed attributes at the JSON edge (`Config`/`Event`/`State` + `Attribute`);
  codecs are exact-type (`INT` rejects `bool`, `FLOAT` rejects `int` — wrap with
  `float()`). Required attributes reject `None`; use `optional=True` or omit the
  key. Yielding a falsy `State()` tombstones the key. `Record.wrap(raw)` for
  wire JSON, `Record({ATTR: v})` for typed literals.
- **Codec imports: short by default, qualified on a clash** (0.11.0+) — every codec
  (atoms, constructors, `Codec`, `record_codec`) lives in `flechtwerk.attribute.codec`,
  and the package keeps re-exporting all of them, so `from flechtwerk.attribute import
  Attribute, DATETIME, STR` remains the house style. Only when a module's own constant
  wants a codec's name (an attribute called `DATE`, say) does that module write
  `from flechtwerk.attribute import codec` and `codec.DATE`, or alias it on import
  (`DATE as DATE_CODEC`). Never rename the attribute to dodge the codec. No example
  needs the qualified form today, because nothing collides. The old
  `flechtwerk.attribute.codecs` module is gone, and nothing here imported it.
- **A time zone in a record goes through `ZONE_INFO`** (0.12.0+) — a `ZoneInfo`
  on the wire as its IANA key, decoded strictly (an unknown or wrong-case key raises
  `ValueError`). `gtfs_german_rail_delays` is the user: the loader reads the feed's
  `agency_timezone` into each profile's `TIMEZONE`, and `delays` anchors schedule
  clock-times in that zone instead of a hard-coded `Europe/Berlin`. A zone is data
  when the source states it; take it from there rather than pinning a constant.
- **Binary in a record goes through `BYTES`** (0.9.3+) — strict canonical base64,
  the one atom whose Python type isn't JSON-native. No example needs it today, and
  that is a decision, not an omission: binary is decoded *at the edge* here (GTFS
  turns protobuf into dicts inside the extractor, F1 inflates `.z` payloads at
  ingest), so nothing binary-shaped ever reaches the wire. If a new edge does need
  a binary field, declare `Attribute(name, BYTES)` — never hand-roll base64 into a
  `STR` (that loses the injective round-trip) and never reach for `ANY`, which
  refuses `bytes` on purpose. For a message that *is* a blob, send `bytes` as the
  `Payload` and skip the field framing; weigh base64's 4/3 inflation against
  Kafka's ~1 MiB record ceiling either way. A digest or a short id stays hex —
  it's an identifier, and hex reads in Kafbat and ClickHouse.
- **Exact fractions in a record go through `DECIMAL`** (0.20.0+) — a `Decimal` on
  the wire as a canonical fixed-point string, never a JSON number; scale is kept and
  nothing is rounded. `odds_arbitrage_radar` is the user: both venues send prices and
  sizes as decimal strings, so every price, size, rate and edge is `DECIMAL` and the
  arb math runs on `Decimal` (the `LEGS` state stores them `DECIMAL.encode`d, since
  `ANY` refuses a `Decimal`). Measurements a source sends as JSON numbers (SMARD's
  MWh, sensor readings) stay `FLOAT` — `json.loads` has already made them floats.
- **A duration in a record goes through `TIMEDELTA`** (0.21.0+) — a `timedelta` on the
  wire as an ISO 8601 duration (`"PT15M"`, `"PT0.231874S"`), never a number whose unit
  lives in the key name. `adsb_flight_tracker` is the user: `fetch_duration` in the
  `adsb-raw` metadata, which a hand-rolled seconds-as-a-JSON-number `Codec` carried before
  0.21.0 — nothing downstream reads it numerically (ClickHouse never sees `adsb-raw`), so
  the switch changed no table. Durations that ClickHouse *does* compute with stay numbers
  (`f1`'s `*_ms` lap and sector times, cast to `UInt32` columns the dashboards chart).
- **An expensive source is gated on a persisted poll time** (0.21.0's extractor guide) —
  the runner keeps no memory across restarts, so a `poll_interval` restarts its count with
  the process and every restart polls every config at once. Where that costs a quota,
  keep the start of the last *completed* poll in `State`, written only in the final yield,
  and return before any request while it is younger than the interval; `poll_interval`
  then only sets how late a due poll may start. `wildfire_watch` is the user (`POLLED_AT`
  beside `SEEN`, `ingest.POLL_EVERY` 15 min, runner checks every minute — one restart
  within ten minutes of a world round used to exhaust NASA's 5000/10 min key), and
  `adsb_flight_tracker`'s boundary loader already had the shape (`CHECKED_AT`). Sources
  that are cheap to re-ask don't need it: GTFS's static loader sends `If-None-Match` (a
  restart costs one 304), TMDB's hourly re-list of the open day is a few pages, and the
  rest poll free APIs every few seconds to minutes.
- **A config topic has a sanctioned write direction** (0.9.4+) — a stage may declare
  a config topic *and* yield a `Message` naming it; the write rides the task
  transaction like any other output, and the group-less config consumer's
  `read_committed` keeps an aborted row out of every instance's store. `f1_live_timing`
  is the repo's one instance (`follow` appends discovered sessions to `f1-sessions`),
  and it is a **request** table, not the release's headline use case — a durable memo
  of an *external observation*, so a replay reads the answer as it was instead of
  re-asking a service that has moved on. No example needs that memo: the one
  transformer that asks a third party (`adsb_flight_tracker`'s `enrich`) already
  memoizes into ClickHouse, which is also its serving surface, so moving it onto a
  config topic would buy replay fidelity it does not claim and cost the join.
  The caveats bind either way — no read-your-writes (f1 dedupes from its own
  partitioned state, which is durable, rather than from a lossy cache), unserialized
  last-write-wins rows, the whole table in RAM per instance and re-read on every boot,
  and a topic nothing can recompute must never be reset. `ConfigStore` has **no public
  write surface** — `put`/`delete` became `_put`/`_delete` in 0.9.4; the topic is the
  write path. `ConfigStore()` / `ConfigStore.of({...})` stay public and are what the
  runner tier seeds with.
- **The config store's size is observable** (0.9.5+) — `config_store_bytes` beside
  `config_store_entries`, and `ConfigStore.nbytes` in code: the wire size of the store
  (UTF-8 keys plus encoded values), because RAM is the contract the store lives under
  and an entry count says nothing about row size. `f1-sessions` is bounded by the
  calendar, so the number is flat here by construction; it earns watching when a
  table's key space tracks the *data* instead, and the framework's answer at that
  point is a repartition hop — an intermediate topic keyed by the lookup, the memo in
  the next hop's task state — not a bigger config topic. The **Observability**
  dashboard's Config Store row carries the panel.
- **Several stages may share one process** (0.10.0+) — one `Flechtwerk` handle per
  stage, run as sibling tasks under an `asyncio.TaskGroup`, each with its own
  `application_id` and `client_id`; stages naming the same `metrics_port` share ONE
  scrape endpoint and are told apart by their `metrics_labels` values (identical
  labels, differing label names or a differing `max_poll_records` fail at startup),
  and the secret observer is bound per stage rather than first-wins per process.
  The examples deliberately keep **one process per stage**: `_runner.run` runs one
  stage, every `run-<example>-<stage>` target is one process, the multi-stage
  `run-<example>` supervisors spawn one process per stage, and Prometheus scrapes
  each on its own `host.docker.internal:<port>` — so a reader sees the process
  boundary the production deployment has (a replica count is per process). Reach
  for co-hosting only in an example whose point is the pipeline shape, not the
  stages.
- All framework consumers run `read_committed`; downstream consumers of any EOS
  output must too.
- **"Let it crash":** no in-process retry for transient errors — let a timeout /
  5xx propagate; the orchestrator restarts and state restores from the changelog.
  Only catch what you can actually remedy.

## Explicitly rejected (hard constraints — do not reintroduce without asking)

- **TimescaleDB** — bad experience at scale.
- **Druid in the default stack** — too heavy for a demo (may return later as an
  optional profile).
- **Postgres as a second store** — ClickHouse covers it; YAGNI.
- **DuckDB as a live sink** — in-process, single-writer, wrong shape (fine for a
  historical/analytical angle only). Same verdict for **chDB** (embedded
  ClickHouse).
- **StarRocks / Apache Doris** — the closest real competitors (MySQL protocol,
  StarRocks even ships an `allin1` image), but no equivalent of ClickHouse's
  polygon dictionaries, which the ADS-B reverse-geocoding path is built on;
  Doris also wants separate FE/BE processes.
- **QuestDB and time-series engines (InfluxDB 3, VictoriaMetrics, GreptimeDB,
  TDengine)** — time-series-shaped, not general OLAP: weak JSON, no polygon
  support, weaker joins. Fine for fermentation/smard-style data, fails
  adsb/gdelt.
- **Apache Pinot** — Druid's sibling, rejected for the same reason: multi-
  component + Zookeeper, far too heavy for a demo stack.
- **Streaming databases (RisingWave, Materialize, Timeplus/Proton, Feldera)** —
  they do the stream transformation themselves, competing with the thing the
  examples exist to showcase. Flechtwerk is the streaming layer; the store
  should just store.
- **Elasticsearch / OpenSearch** — JVM-heavy document store, query DSL instead
  of first-class SQL; wrong idiom for the analytics-store role.
- **CrateDB** — decent geo + Postgres protocol, but fading ecosystem and a
  Lucene-based engine that's slower for OLAP scans.
- **Rockset / Tinybird** — SaaS-only (Rockset shut down after the OpenAI
  acquisition); not self-hostable infrastructure.
- **Examples living in the main repo** — weight, issue-tracker noise, silent rot
  vs. this repo's deliberate version pinning.

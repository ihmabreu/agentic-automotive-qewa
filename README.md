# Agentic Automotive QEWA — Quality Early Warning & Act for connected vehicles

Agentic Automotive QEWA (Quality Early Warning & Act) is a demo pipeline for connected vehicles. It finds a field quality problem in the
first minutes after it starts, and then it acts on it. A Streaming Agent opens a quality case and proposes a
containment action. A quality engineer approves or rejects it. A second Streaming Agent plans the containment: pause an
over-the-air (OTA) software rollout, advise owners to limit charging, or start a workshop campaign with reserved spare
parts. QEWA uses Confluent Cloud for Apache Kafka, Flink, Streaming Agents, Lightning Tables with the Real-Time Context
Engine (RTCE), Tableflow, and the HTTP Sink V2 connector. QEWA extends PartsCast, my earlier spare-parts forecaster: a
containment plan that reserves spare parts starts the PartsCast reorder agent.

All data is synthetic, and every name of a vehicle model, fault code, and part is invented. QEWA proposes and plans
containment actions. It does not message real owners, pause real software campaigns, or place orders. The euro values
in the dashboard are illustrative assumptions, not measured savings. [DEMO.md](DEMO.md) gives the steps of the demo
and the expected results.

![QEWA architecture](docs/images/architecture.png)

## Architecture

1. **Connected fleet.** A Python simulator (`uv run qewa-simulator`) writes fault codes from six vehicle cohorts to
   `vehicle_fault_events`. A cohort is a group of vehicles that share a powertrain, a component, and one software
   version, battery cell batch, or supplier lot. Four cohorts get an incident: their fault rate jumps. Two cohorts stay
   healthy as a control group. The simulator also writes the current state that the agents need: `fleet_cohorts`,
   `ota_campaigns`, `workshop_capacity`, `inventory`, `suppliers`, and the daily workshop repairs in `parts_usage`.
2. **Detect.** Flink counts the faults of each cohort per minute. `ML_DETECT_ANOMALIES` (ARIMA, built into Flink)
   learns the baseline of each cohort and flags a minute that is far above it. The result goes to `cohort_health`.
3. **Triage.** The first anomaly of a cohort starts the `quality_investigator_agent`. The agent reads the cohort, its
   fault trend, the latest fault events, and the over-the-air (OTA) software campaigns through RTCE. It opens a
   quality case in `quality_cases` with a severity, a suspected root cause, and one proposed containment action.
4. **Human in the loop.** A quality engineer sees the case in the Streamlit UI and approves or rejects it. The engineer
   can also choose another action from the allowed list. The FastAPI backend writes the decision to `case_decisions`.
5. **Contain.** An approval starts the `containment_planner_agent`. The agent reads the spare-part stock, the supplier
   terms, the workshop capacity, and the fault events through RTCE. It plans the parts reservation, the workshop
   markets and slots, and the message to vehicle owners. The plan goes to `containment_actions`.
6. **Act.** The HTTP Sink V2 connector sends every plan to a downstream webhook, a stand-in for the OTA backend and the
   dealer network. A plan that reserves parts adds demand to `parts_usage` and starts the `parts_reorder_agent` from
   PartsCast. The simulator reads the plans too (the closed loop): an OTA hold pauses the rollout, a reservation lowers
   the stock, and the fault rate of the contained cohort decays.

Lightning Tables make 12 of the 13 topics available to SQL queries. The agents query them through the Real-Time Context
Engine. RTCE is an MCP server (MCP, the Model Context Protocol, is a standard way for an AI agent to call tools). The
agents may use only the read tools `getMetadata` and `queryData`. The FastAPI backend reads the same tables through the
Lightning Tables SQL API. All agents run on Claude Sonnet 4.6, hosted in Confluent (Managed Model Inference), so no
model provider account or key is needed.

Tableflow writes `quality_cases`, `containment_actions`, and `cohort_health` as Apache Iceberg tables in Confluent
Managed Storage. The History tab of the UI runs Flink snapshot queries on them. On a Tableflow-enabled topic, a snapshot
query reads the history that Tableflow materialized, unioned with the newest Kafka messages.

| Topic | Written by | Kind |
|---|---|---|
| `vehicle_fault_events` | simulator | append-only: each fault is a new record |
| `fleet_cohorts`, `ota_campaigns`, `workshop_capacity`, `inventory`, `suppliers` | simulator | upsert: the newest record per key is the current state |
| `parts_usage` | simulator and Flink | append-only: workshop repairs and reservations of quality cases |
| `cohort_health` | Flink (`ML_DETECT_ANOMALIES`) | append-only: one record per cohort and minute |
| `quality_cases` | Flink (agent 1) | append-only: one quality case per cohort |
| `case_decisions` | FastAPI (engineer) | append-only: approvals and rejections |
| `containment_actions` | Flink (agent 2) | append-only: one containment plan per approved case |
| `demand_forecast` | Flink (`ML_FORECAST`) | upsert: spare-part demand forecast per minute |
| `reorder_decisions` | Flink (agent 3) | append-only: one reorder recommendation per reservation |

The agent topics are append-only on purpose. `AI_RUN_AGENT` accepts only append-only input, and every record is an
audit record of one decision with the full answer of the agent.

## The four incident scenarios

The scenarios follow the problems that lead the recalls of each powertrain:

| Powertrain | Cohort | Injected incident | Proposed containment | Context |
|---|---|---|---|---|
| Battery electric (BEV) | Battery management software 24.3.1, OTA wave 3 | cell-balancing and state-of-charge faults after the update | `OTA_HOLD`: pause the rollout | Electrical and software faults lead battery-electric recalls. Battery recalls are rarer but the most serious. ([PlainVIN](https://plainvin.com/guides/electric-vehicle-recalls/)) |
| Plug-in hybrid (PHEV) | Battery cell batch B-2207 | cell temperature above the limit while charging | `CHARGE_LIMIT_ADVISORY`: owners limit charging, battery modules are reserved | 20 of 32 plug-in hybrid high-voltage recalls name a fire. ([PlainVIN](https://plainvin.com/guides/hybrid-high-voltage-battery-recalls/)) |
| Full hybrid (HEV) | Inverter coolant pump, supplier lot CP-118 | low coolant flow, inverter over-temperature | `WORKSHOP_CAMPAIGN`: reserve pumps, book workshop slots | Hybrids fail mostly in inverters, coolant pumps, and software. ([PlainVIN](https://plainvin.com/guides/hybrid-high-voltage-battery-recalls/)) |
| Combustion engine (ICE) | Body wiring harness, lot HL-0925 | intermittent CAN bus loss, open lamp circuit | `WORKSHOP_CAMPAIGN`: reserve repair kits, book workshop slots | "Electrical System: Wiring" was the component in most NHTSA recall campaigns in 2025 (41). ([American Factbook](https://americanfactbook.org/vehicle-safety/rankings/components-by-recalls)) |

For scale: the global car makers paid $57.9 billion in warranty claims in 2024, 18% more than in 2023
([Warranty Week](https://warrantyweek.com/archive/ww20251030.html)).

## Requirements

- A Confluent Cloud organization with a payment method, and a user who may create environments (OrganizationAdmin)
- The [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html), signed in with `confluent login`
- [Terraform](https://developer.hashicorp.com/terraform/install) 1.0 or later
- [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 and the dependencies)
- An AWS region that has Flink, Managed Model Inference, Tableflow, Lightning Tables, and RTCE. The default is
  `eu-central-1` (Frankfurt). `eu-west-1` (Ireland) and `eu-west-2` (London) also have all five
  ([regions](https://docs.confluent.io/cloud/current/get-started/regions.html)).

## Setup

Run all commands from the repository root.

1. Install the dependencies:

   ```bash
   uv sync
   ```

2. Deploy everything with one command. The deploy is idempotent: if a step fails, fix the cause and run it again.

   ```bash
   uv run qewa-deploy
   ```

   The deploy creates a Cloud API key for Terraform and saves it in `credentials.env`. Then it applies
   `terraform/core` (environment, Kafka cluster, Flink compute pool, service accounts, API keys, and the Global API key
   of RTCE) and writes `.env`. Then it creates the Flink MCP connection `rtce-connection`, runs the Flink SQL in
   [`flink/`](flink/), enables Lightning Tables and RTCE on 12 topics, creates the HTTP Sink V2 connector and a
   [webhook.site](https://webhook.site) inbox, and enables Tableflow. The first run takes about 20 minutes. If
   the Confluent CLI session expires during the deploy, run `confluent login`, then `uv run qewa-deploy --skip-core`.
   `credentials.env` and `.env` contain secrets, and `.gitignore` excludes them. All these resources have
   charges. To deploy to another region, set `TF_VAR_cloud_region` in `credentials.env` before the first deploy.

3. Start the three local processes, each in its own terminal:

   ```bash
   uv run qewa-simulator     # synthetic fleet: 30 minutes of history, then live data and four incidents
   uv run qewa-api           # FastAPI backend on http://127.0.0.1:8000 (OpenAPI docs on /docs)
   uv run qewa-dashboard     # Streamlit UI on http://localhost:8501
   ```

   The simulator starts the first incident (BEV) after 2 minutes and the next ones every 4 minutes. Use
   `--incidents`, `--first-incident-after`, `--incident-gap`, and `--seed` to change the plan.

## How it works

### Detection

Flink counts the faults per cohort in one-minute windows (`flink/10-detect-cohort-anomalies.sql`).
`ML_DETECT_ANOMALIES` needs 12 windows of history per cohort, so the simulator first writes 30 minutes of baseline
faults (3 to 5 per minute). A minute is an anomaly when the count is above the upper bound of the 99.9% prediction
interval and has at least 12 faults. The second condition is a materiality guardrail: a quiet cohort that moves from
2 to 6 faults does not open a quality case. In the test runs, no minute of the healthy cohorts was an anomaly.

### The three Streaming Agents

| Agent | Starts on | Reads through RTCE | Writes |
|---|---|---|---|
| `quality_investigator_agent` | the first anomaly of a cohort | `fleet_cohorts`, `cohort_health`, `vehicle_fault_events`, `ota_campaigns` | `quality_cases` |
| `containment_planner_agent` | an approval of an engineer | `inventory`, `suppliers`, `workshop_capacity`, `vehicle_fault_events` | `containment_actions` |
| `parts_reorder_agent` (PartsCast) | a plan that reserves parts | `demand_forecast`, `suppliers` | `reorder_decisions` |

The Flink job gives each agent the exact Lightning queries to run, for example
`SELECT * FROM fleet_cohorts WHERE cohort_id = '...' ORDER BY as_of DESC LIMIT 3`. Each agent answers in one line of
`KEY=VALUE` pairs, which Flink parses with `REGEXP_EXTRACT`. The prompts are in `flink/04-agents.sql`.

One case per cohort: `TO_CHANGELOG` forwards only the first version of a per-cohort aggregate, so the investigator runs
once per cohort however long the anomaly lasts. The same pattern lets only the first decision on a case start the
planner, so a second click cannot start a second plan.

### Guardrails and the deterministic fallback

- **Allowlists.** Severity must be `CRITICAL`, `HIGH`, `MEDIUM`, or `LOW`. A containment action must be `OTA_HOLD`,
  `CHARGE_LIMIT_ADVISORY`, `WORKSHOP_CAMPAIGN`, or `MONITOR`. The regular expressions accept nothing else.
- **The engineer decides the action.** The planner plans only the action that the engineer approved. For an OTA hold,
  the campaign is the one that the engineer saw.
- **Limits.** Reserved parts are never more than the stock that the engineer saw, nor more than 500. Workshop slots are
  never more than 2000. An order quantity is never more than 5000.
- **Fallback.** When an agent run fails (`status` is not `SUCCESS`) or its answer does not parse, a deterministic rule
  decides, and `decided_by` is `RULE_FALLBACK` instead of `AGENT`. Examples: the investigator rule maps the component
  to an action (battery management software → `OTA_HOLD`). The planner rule reserves parts for 2% of the affected
  vehicles, within stock.
- **No silent actions.** No containment plan exists without an approval. The agents only plan, and every record keeps
  the full agent answer for the audit.
- **Resilience.** `handle_exception = continue` turns a failed run into a `FAILURE` record instead of stopping the job,
  and `max_consecutive_failures = 3` retries a failed tool or model step.

### The engineer decision (human in the loop)

`POST /api/cases/{case_id}/decision` writes the decision to `case_decisions` with what the engineer saw: the OTA
campaign, the repair part, its stock, and the affected vehicles. This record is the audit trail of the approval, and
the guardrails of the planner use its values as limits. The API rejects a second decision on the same case (HTTP 409)
and an action outside the allowlist (HTTP 422).

### PartsCast continuity

A plan that reserves parts becomes demand in `parts_usage` (`flink/13-reserve-parts-for-cases.sql`), next to the daily
workshop repairs. `ML_FORECAST` (ARIMA) forecasts the demand of each part per minute, and one minute stands for one
day, as in PartsCast (`flink/14-forecast-parts-demand.sql`). The `parts_reorder_agent` then reads the forecast and the
supplier terms and decides `REORDER` or `MONITOR` (`flink/15-recommend-parts-reorder.sql`). Its rule: reorder when the
free stock after the reservation is lower than the lead-time demand plus one minimum order quantity.

## Business impact panel

The UI computes these KPIs from the Lightning Tables (`qewa/kpi.py`):

- **Time to open a case:** from the start of the first abnormal minute to the quality case with a proposal.
- **Time to containment plan:** from the start of the first abnormal minute to the plan, including the engineer's
  decision time.
- **Vehicles protected:** for an OTA hold, the vehicles that did not get the faulty update yet. For an advisory or a
  workshop campaign, the vehicles in the affected cohort.
- **Illustrative cost avoided:** vehicles protected × failure rate without action × cost per failure. The cost per
  failure is the OTA recovery cost for an OTA hold, the high-voltage battery incident cost for a charging advisory, and
  the roadside recovery plus an unplanned workshop repair for a workshop campaign.

The assumptions are placeholders in `.env`. Change them to your own values:

| Setting | Placeholder | Meaning |
|---|---|---|
| `KPI_BASELINE_DETECTION_DAYS` | 30 | Days until a field issue is usually confirmed without streaming detection |
| `KPI_FAILURE_RATE_WITHOUT_ACTION_PCT` | 2 | Percent of exposed vehicles that fail in the field before that |
| `KPI_EUR_PER_WORKSHOP_REPAIR` | 500 | One unplanned workshop repair after a breakdown |
| `KPI_EUR_PER_ROADSIDE_RECOVERY` | 300 | Towing and replacement mobility for one breakdown |
| `KPI_EUR_PER_OTA_RECOVERY` | 600 | Recovering one vehicle after a faulty software update |
| `KPI_EUR_PER_HV_BATTERY_INCIDENT` | 15000 | One high-voltage battery thermal incident |

## Stop or reset the demo

Stop the simulator, the API, and the dashboard with Ctrl-C. The Flink jobs, the connector, Lightning Tables, and
Tableflow keep running and have charges.

To start a new demo run in the same environment, reset the pipeline and deploy it again. A reset deletes the Flink
statements, the connector, Tableflow, Lightning Tables, the agents, and all topics, and keeps the environment:

```bash
uv run qewa-destroy --keep-core
uv run qewa-deploy --skip-core
```

To delete everything, including the environment and the Terraform deploy key:

```bash
uv run qewa-destroy
```

## Configuration

`.env.example` lists the names of all settings. `uv run qewa-deploy` writes `.env` from the Terraform outputs, and
keeps the values that you changed: the KPI assumptions and `WEBHOOK_URL`. Leave `WEBHOOK_URL` empty to get a new
webhook.site inbox on the next deploy. `credentials.env` holds the Terraform deploy key and the optional
`TF_VAR_cloud_region`. Do not commit `.env` or `credentials.env`, and do not send their values in chat.

## Repository layout

| Path | Content |
|---|---|
| [`flink/`](flink/) | Flink SQL: `0*` tables, model, tool, and agents; `1*` the continuous jobs |
| [`schemas/`](schemas/) | Avro value schemas that Flink registered for the topics |
| [`qewa/`](qewa/) | Python: simulator, FastAPI backend, Streamlit UI, KPIs, Lightning client, deploy and destroy |
| [`terraform/core/`](terraform/core/) | Environment, cluster, compute pool, service accounts, and keys |
| [`tests/`](tests/) | pytest suites |
| [`docs/`](docs/) | Architecture diagram source (`architecture.dot`) and images |

## Tests

```bash
uv run pytest
uv run ruff check qewa tests
```

The tests cover the simulator (same seed gives the same fleet, incidents, the closed loop, and the records match the
Avro schemas), the KPI formulas, the decision endpoint (snapshot, double decision, allowlist), the SQL file splitting,
and the README sections that copy the SQL and the schemas.

## License and attribution

QEWA is licensed under the GNU General Public License v3.0, like PartsCast. `terraform/core/` and
`qewa/flink_sql.py` are adapted from [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse)
under the Apache License 2.0. See [NOTICE](NOTICE).

## Submission answers

### What business problem does your app solve, who is affected, and what is the measurable benefit?

> _Written by the author. This form field is marked "[do not use AI]"._

### Please link to a screenshot of your app or your Stream Lineage

> _Added by the author: a public link to the Stream Lineage screenshot from the Confluent Cloud UI. This form field is
> marked "[do not use AI]"._

### Which does your app use?

- [x] Streaming Agents: three agents chained through Kafka topics, with an engineer approval between the first two.
  `quality_investigator_agent` opens a quality case on the first anomaly of a cohort. `containment_planner_agent`
  plans the containment after an approval. `parts_reorder_agent` (from PartsCast) decides on a reorder after a parts
  reservation. All three run with `AI_RUN_AGENT` in continuous Flink jobs, on Claude Sonnet 4.6 hosted in Confluent.
- [x] Lightning Tables: 12 topics are Lightning Tables. The agents query them through the Real-Time Context Engine
  (MCP tools `getMetadata` and `queryData`). The FastAPI backend reads the current state for the UI through the
  Lightning Tables SQL API.

### Which Confluent connector(s) are you using?

- **HTTP Sink V2** (fully managed): sends every record of `containment_actions` as JSON to a downstream webhook, a
  stand-in for the OTA backend and the dealer network. The deploy creates it with the Confluent CLI.
- Flink reads and writes the Kafka topics through the built-in Flink connector of Confluent Cloud. The simulator and
  the FastAPI backend use the Confluent Kafka Python client with the Avro serializers of Schema Registry.

### Paste here your Flink stream processing query

All Flink SQL is in [`flink/`](flink/). `uv run qewa-deploy` runs the files in numerical order, with the Lightning
Tables step between the `0*` and the `1*` files.

#### `flink/01-source-tables.sql`

```sql
-- Source tables. The fleet simulator (qewa/fleet_simulator.py) writes these topics with the Avro schemas that
-- these statements register, and Lightning Tables serve them to the agents (through RTCE) and the app.
-- Upsert tables keep one row per key in Kafka, but Lightning Tables return every version of a row, so each one
-- carries an as-of time that readers order by to take the newest row per key.

CREATE TABLE IF NOT EXISTS vehicle_fault_events (
  event_id STRING NOT NULL,
  vin STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING NOT NULL,
  vehicle_model STRING NOT NULL,
  component STRING NOT NULL,
  fault_code STRING NOT NULL,
  fault_description STRING NOT NULL,
  software_version STRING,
  battery_batch STRING,
  supplier_lot STRING,
  market STRING NOT NULL,
  odometer_km INT NOT NULL,
  event_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS fleet_cohorts (
  `key` STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING NOT NULL,
  vehicle_model STRING NOT NULL,
  component STRING NOT NULL,
  cohort_attribute STRING NOT NULL,
  vehicles_in_field INT NOT NULL,
  markets STRING NOT NULL,
  repair_part_id STRING,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS ota_campaigns (
  `key` STRING NOT NULL,
  campaign_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  software_version STRING NOT NULL,
  wave INT NOT NULL,
  campaign_status STRING NOT NULL,
  vehicles_targeted INT NOT NULL,
  vehicles_updated INT NOT NULL,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS workshop_capacity (
  `key` STRING NOT NULL,
  market STRING NOT NULL,
  market_name STRING NOT NULL,
  workshops INT NOT NULL,
  free_slots_next_7_days INT NOT NULL,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS inventory (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  part_name STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  on_hand INT NOT NULL,
  updated_at TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS suppliers (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  supplier_id STRING NOT NULL,
  lead_time_days INT NOT NULL,
  min_order_qty INT NOT NULL,
  unit_price_eur DOUBLE NOT NULL,
  updated_at TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Workshop repairs come from the simulator. Spare-part reservations of approved quality cases come from
-- flink/13-reserve-parts-for-cases.sql, so the demand forecast sees both.
CREATE TABLE IF NOT EXISTS parts_usage (
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  quantity INT NOT NULL,
  usage_type STRING NOT NULL,
  case_id STRING,
  event_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');
```

#### `flink/02-derived-tables.sql`

```sql
-- Tables that the Flink jobs, the agents, and the quality engineers (through the app) write.
-- The agent tables are append-only: AI_RUN_AGENT reads only append-only input, and every row is an audit
-- record of one decision. Tables that another job reads use read-uncommitted, so the next step does not wait
-- for the once-a-minute transaction commit.

CREATE TABLE IF NOT EXISTS cohort_health (
  cohort_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  fault_count INT NOT NULL,
  vehicles_reporting INT NOT NULL,
  expected_faults DOUBLE,
  expected_upper_bound DOUBLE,
  is_anomaly BOOLEAN NOT NULL
) DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'value.format' = 'avro-registry',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);

CREATE TABLE IF NOT EXISTS quality_cases (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING,
  anomaly_window_start TIMESTAMP_LTZ(3),
  anomaly_window_end TIMESTAMP_LTZ(3),
  fault_count INT,
  expected_upper_bound DOUBLE,
  severity STRING,
  proposed_action STRING,
  affected_vehicles INT,
  suspected_root_cause STRING,
  rationale STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  opened_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Written by the app (qewa/api.py) when a quality engineer approves or rejects a case. The row keeps what the
-- engineer saw (campaign, spare part, stock), so the approval is an audit record and the guardrails have limits.
CREATE TABLE IF NOT EXISTS case_decisions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  decision STRING NOT NULL,
  approved_action STRING NOT NULL,
  engineer STRING NOT NULL,
  engineer_note STRING,
  ota_campaign_id STRING,
  repair_part_id STRING,
  stock_on_hand INT,
  affected_vehicles INT,
  decided_at TIMESTAMP_LTZ(3) NOT NULL
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS containment_actions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  containment_action STRING,
  ota_campaign_id STRING,
  repair_part_id STRING,
  parts_reserved INT,
  stock_on_hand INT,
  workshop_markets STRING,
  workshop_slots INT,
  owner_message STRING,
  rationale STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  approved_by STRING,
  approved_at TIMESTAMP_LTZ(3),
  planned_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'raw',
  'value.format' = 'avro-registry',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);

CREATE TABLE IF NOT EXISTS demand_forecast (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  demand_quantity INT,
  forecast_mean DOUBLE,
  forecast_lower DOUBLE,
  forecast_upper DOUBLE,
  forecast_ts TIMESTAMP_LTZ(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS reorder_decisions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  part_id STRING NOT NULL,
  parts_reserved INT,
  stock_after_reservation INT,
  decision STRING,
  order_quantity INT,
  rationale STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  decided_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
```

#### `flink/03-model-and-tool.sql`

```sql
-- Claude hosted in Confluent (Managed Model Inference): no provider account, key, or connection to manage.
-- 2048 output tokens: an agent that counts vehicles in 60 fault rows reasons at length before it answers.
CREATE MODEL IF NOT EXISTS qewa_reasoning_model
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.input_format' = 'confluent-chat',
  'confluent.params.max_tokens' = '2048'
);

-- The live context of every agent: the Real-Time Context Engine MCP server, which queries Lightning Tables.
-- `uv run qewa-deploy` creates `rtce-connection` with the Confluent CLI (streamable HTTP and the Global API key),
-- so no secret appears in SQL. The agents may only read: getMetadata and queryData.
CREATE TOOL IF NOT EXISTS fleet_live_context
USING CONNECTION `rtce-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'getMetadata,queryData',
  'request_timeout' = '30'
);
```

#### `flink/04-agents.sql`

```sql
-- The three Streaming Agents. Each one reads live context through the Real-Time Context Engine (Lightning Tables)
-- and answers in one KEY=VALUE line that the Flink job parses. The Flink jobs check every value against an
-- allowlist and limits, and use a deterministic rule when the answer is missing or invalid.
-- handle_exception = continue: a failed run returns status FAILURE instead of stopping the job.
-- max_consecutive_failures = 3: a single failed tool or model step is retried instead of ending the run.
-- IF NOT EXISTS keeps an existing agent as it is: DROP AGENT before you apply an edited prompt, then restart
-- the jobs that run the agent. A running job keeps the agent definition it started with.

-- 1. Triage: a fleet cohort shows an anomaly. Open a quality case and propose one containment action.
CREATE AGENT IF NOT EXISTS quality_investigator_agent
USING MODEL qewa_reasoning_model
USING PROMPT 'You are the field quality investigator of a car maker. Connected vehicles report fault codes.
A fleet cohort (vehicles that share a powertrain, a component, and one software version, battery cell batch,
or supplier lot) now reports far more faults than its own baseline. Find the most likely cause and propose one
containment action. A quality engineer approves or rejects your proposal.

Use the queryData tool (arguments: topic_name, query, max_result_rows) to run the four queries in the task
exactly as given. Do not call getMetadata. Use only facts from the task and the query results. Never invent values.
1. cohort_query returns the cohort: powertrain, component, cohort_attribute, vehicles_in_field, markets, and
   repair_part_id. Use the newest row.
2. trend_query returns the latest one-minute fault counts of the cohort with the expected upper bound.
3. faults_query returns the latest fault events: fault codes, markets, software versions, battery batches,
   supplier lots, and mileage.
4. campaigns_query returns the over-the-air (OTA) software campaigns, newest first. Use the newest row per campaign_id.

Choose CONTAINMENT from this list only:
- OTA_HOLD when the faults come from a software version that an OTA campaign with campaign_status ROLLING_OUT
  still installs. Pausing the rollout protects the vehicles that do not have the update yet.
- CHARGE_LIMIT_ADVISORY for a high-voltage battery thermal or cell fault with a possible fire risk. Owners limit
  charging and replacement modules are reserved.
- WORKSHOP_CAMPAIGN for a hardware fault, for example a pump, an inverter, or wiring, that a workshop must repair.
- MONITOR when the evidence is weak.
SEVERITY is CRITICAL for a possible fire or a loss of drive power, HIGH for a fault that strands customers or
stops charging, and MEDIUM or LOW otherwise.
AFFECTED_VEHICLES is vehicles_in_field of the cohort.

Reply with exactly one line and nothing else. Do not use semicolons inside the values.
SEVERITY=<CRITICAL|HIGH|MEDIUM|LOW>;CONTAINMENT=<OTA_HOLD|CHARGE_LIMIT_ADVISORY|WORKSHOP_CAMPAIGN|MONITOR>;AFFECTED_VEHICLES=<integer>;ROOT_CAUSE=<one short sentence>;RATIONALE=<one or two sentences that cite the numbers you used>'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '12',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);

-- 2. Execution plan: a quality engineer approved a case. Size the parts reservation, pick the workshop markets,
--    and write the message to vehicle owners.
CREATE AGENT IF NOT EXISTS containment_planner_agent
USING MODEL qewa_reasoning_model
USING PROMPT 'You are the containment planner of a car maker. A quality engineer approved the containment action in
the task for a fleet cohort with a field quality problem. Plan how to carry it out. You only plan: never claim
that anything was done, sent, reserved, or booked.

Use the queryData tool (arguments: topic_name, query, max_result_rows) to run the queries in the task exactly as
given. Do not call getMetadata. Use only facts from the task and the query results. Never invent values.
- inventory_query returns stock updates of the repair part, newest first. on_hand of the newest row is the stock.
- supplier_query returns lead_time_days and min_order_qty of the repair part.
- workshops_query returns the free workshop slots for the next 7 days per market, newest first. Use the newest
  row per market.
- faults_query returns the latest fault events of the cohort with the VIN and the market of each vehicle.
  Count the distinct VINs and the faults per market, but do not list the VINs in your answer.

Rules for the approved action:
- OTA_HOLD: PARTS=0, SLOTS=0, MARKETS=NONE. MESSAGE tells owners that the software update is paused and that
  they do not need to do anything.
- CHARGE_LIMIT_ADVISORY: PARTS is the number of distinct VINs in faults_query plus 20 percent, rounded up, and
  never more than on_hand. MARKETS lists the market codes of those VINs, most faults first. SLOTS is equal to
  PARTS but never more than the sum of the free slots in those markets. MESSAGE asks owners to limit charging to
  80 percent and to book a free battery check.
- WORKSHOP_CAMPAIGN: PARTS, MARKETS, and SLOTS follow the same rules. MESSAGE invites owners to book a free repair.
- MONITOR: PARTS=0, SLOTS=0, MARKETS=NONE, MESSAGE=NONE.

Reply with exactly one line and nothing else. Do not use semicolons inside the values.
PARTS=<integer>;SLOTS=<integer>;MARKETS=<comma separated market codes or NONE>;MESSAGE=<one sentence for vehicle owners>;RATIONALE=<one or two sentences that cite the numbers you used>'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '12',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);

-- 3. PartsCast continuity: a reservation lowered the free stock of a spare part. Reorder from the supplier?
CREATE AGENT IF NOT EXISTS parts_reorder_agent
USING MODEL qewa_reasoning_model
USING PROMPT 'You are the spare-parts planner of a car maker. A quality case just reserved spare parts for a field
fix, so the free stock of the part dropped. Decide whether to reorder from the supplier.

Use the queryData tool (arguments: topic_name, query, max_result_rows) to run the queries in the task exactly as
given. Do not call getMetadata. Use only facts from the task and the query results. Never invent values.
- forecast_query returns the newest demand forecasts of the part, newest first. forecast_mean is the expected
  workshop demand per one-minute window and forecast_upper is its upper bound. In this demo, one window stands
  for one day of demand.
- supplier_query returns lead_time_days, min_order_qty, and unit_price_eur.

stock_after_reservation in the task is the free stock after the reservation. The lead-time demand is
lead_time_days multiplied by forecast_upper of the newest forecast, or 0 when there is no forecast. Recommend
REORDER when stock_after_reservation is lower than the lead-time demand plus one min_order_qty. Otherwise
recommend MONITOR. ORDER_QTY is the smallest multiple of min_order_qty that lifts stock_after_reservation above
that level, and 0 for MONITOR.

Reply with exactly one line and nothing else. Do not use semicolons inside the values.
DECISION=<REORDER|MONITOR>;ORDER_QTY=<integer>;RATIONALE=<one or two sentences that cite the numbers you used>'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '8',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);
```

#### `flink/10-detect-cohort-anomalies.sql`

```sql
-- Fleet health: count the fault events of every cohort per minute, then let ML_DETECT_ANOMALIES (ARIMA, built into
-- Flink) learn each cohort's own baseline and flag a minute that is far above it.
-- is_anomaly also needs at least 12 faults in the minute: a materiality guardrail, so a quiet cohort that moves
-- from 2 to 6 faults does not open a quality case.
INSERT INTO cohort_health
WITH per_minute AS (
  SELECT
    cohort_id,
    window_start,
    window_end,
    window_time,
    CAST(COUNT(*) AS INT) AS fault_count,
    CAST(COUNT(DISTINCT vin) AS INT) AS vehicles_reporting
  FROM TABLE(TUMBLE(TABLE vehicle_fault_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY cohort_id, window_start, window_end, window_time
),
scored AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      CAST(fault_count AS DOUBLE),
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 60,
        'confidencePercentage' VALUE 99.9,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY cohort_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS detection
  FROM per_minute
)
SELECT
  cohort_id,
  window_start,
  window_end,
  fault_count,
  vehicles_reporting,
  detection.forecast_value AS expected_faults,
  detection.upper_bound AS expected_upper_bound,
  COALESCE(detection.is_anomaly AND detection.actual_value > detection.upper_bound AND fault_count >= 12, FALSE)
    AS is_anomaly
FROM scored;
```

#### `flink/11-open-quality-cases.sql`

```sql
-- Triage: the first anomaly of a cohort opens one quality case. The quality investigator agent reads the cohort,
-- its fault trend, the latest fault events, and the OTA campaigns through the Real-Time Context Engine, and
-- proposes one containment action.
--
-- first_anomaly keeps one row per cohort and TO_CHANGELOG forwards only its first version (the INSERT), so the
-- agent runs once per cohort however long the anomaly lasts. AI_RUN_AGENT needs this append-only input.
-- Guardrails: SEVERITY and CONTAINMENT must match their allowlists, AFFECTED_VEHICLES must be a number, and the
-- run must succeed. Otherwise a deterministic rule decides, and decided_by says RULE_FALLBACK.
INSERT INTO quality_cases
WITH first_anomaly AS (
  SELECT
    cohort_id,
    MIN(window_start) AS anomaly_window_start,
    MIN(window_end) AS anomaly_window_end,
    MAX(fault_count) AS fault_count,
    MAX(expected_upper_bound) AS expected_upper_bound
  FROM cohort_health
  WHERE is_anomaly
  GROUP BY cohort_id
),
new_cases AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE first_anomaly PARTITION BY cohort_id,
    op_mapping => MAP['INSERT', 'NEW_CASE']
  )
),
investigated AS (
  SELECT n.cohort_id, n.anomaly_window_start, n.anomaly_window_end, n.fault_count, n.expected_upper_bound,
         r.agent_status, r.response
  FROM new_cases n,
  LATERAL TABLE(AI_RUN_AGENT(
    'quality_investigator_agent',
    CONCAT(
      'case_id=QC-', n.cohort_id,
      '; cohort_id=', n.cohort_id,
      '; anomaly_minute_start_utc=', DATE_FORMAT(CAST(n.anomaly_window_start AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm:ss'),
      '; faults_in_that_minute=', CAST(n.fault_count AS STRING),
      '; expected_upper_bound=', COALESCE(CAST(ROUND(n.expected_upper_bound, 1) AS STRING), 'unknown'),
      '; cohort_query=SELECT * FROM `fleet_cohorts` WHERE cohort_id = ''', n.cohort_id, ''' ORDER BY as_of DESC LIMIT 3',
      '; trend_query=SELECT window_start, fault_count, vehicles_reporting, expected_upper_bound, is_anomaly FROM `cohort_health` WHERE cohort_id = ''', n.cohort_id, ''' ORDER BY window_start DESC LIMIT 20',
      '; faults_query=SELECT fault_code, fault_description, market, software_version, battery_batch, supplier_lot, odometer_km, event_time FROM `vehicle_fault_events` WHERE cohort_id = ''', n.cohort_id, ''' ORDER BY event_time DESC LIMIT 40',
      '; campaigns_query=SELECT * FROM `ota_campaigns` ORDER BY as_of DESC LIMIT 10'
    ),
    CONCAT('QC-', n.cohort_id)
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    REGEXP_EXTRACT(response, 'SEVERITY=(CRITICAL|HIGH|MEDIUM|LOW)', 1) AS agent_severity,
    REGEXP_EXTRACT(response, 'CONTAINMENT=(OTA_HOLD|CHARGE_LIMIT_ADVISORY|WORKSHOP_CAMPAIGN|MONITOR)', 1) AS agent_action,
    TRY_CAST(REGEXP_EXTRACT(response, 'AFFECTED_VEHICLES=([0-9]{1,7})', 1) AS INT) AS agent_affected,
    TRIM(REGEXP_EXTRACT(response, 'ROOT_CAUSE=([^;]{1,300})', 1)) AS agent_root_cause,
    TRIM(REGEXP_EXTRACT(response, 'RATIONALE=([^;]{1,700})', 1)) AS agent_rationale
  FROM investigated
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_severity IS NOT NULL AND agent_action IS NOT NULL
             AND agent_affected IS NOT NULL AND agent_rationale IS NOT NULL, FALSE) AS agent_ok,
    SPLIT_INDEX(cohort_id, '-', 1) AS component_code
  FROM parsed
)
SELECT
  CONCAT('QC-', cohort_id) AS `key`,
  CONCAT('QC-', cohort_id) AS case_id,
  cohort_id,
  SPLIT_INDEX(cohort_id, '-', 0) AS powertrain,
  anomaly_window_start,
  anomaly_window_end,
  fault_count,
  expected_upper_bound,
  CASE WHEN agent_ok THEN agent_severity
       WHEN component_code = 'HVB' THEN 'CRITICAL'
       ELSE 'HIGH' END AS severity,
  CASE WHEN agent_ok THEN agent_action
       WHEN component_code = 'BMS' THEN 'OTA_HOLD'
       WHEN component_code = 'HVB' THEN 'CHARGE_LIMIT_ADVISORY'
       ELSE 'WORKSHOP_CAMPAIGN' END AS proposed_action,
  CASE WHEN agent_ok THEN agent_affected END AS affected_vehicles,
  COALESCE(CASE WHEN agent_ok THEN agent_root_cause END,
           CONCAT('Rule-based triage: fault anomaly in cohort ', cohort_id)) AS suspected_root_cause,
  CASE WHEN agent_ok THEN agent_rationale
       ELSE CONCAT('The investigator agent gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the containment rule for component ', component_code, ' applies.') END AS rationale,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  CURRENT_TIMESTAMP AS opened_at
FROM checked;
```

#### `flink/12-plan-containment.sql`

```sql
-- Execution plan: a quality engineer approved a case in the app (case_decisions). The containment planner agent
-- reads stock, supplier, workshop capacity, and fault events through the Real-Time Context Engine, and plans the
-- parts reservation, the workshop markets and slots, and the message to vehicle owners.
--
-- The first decision per case counts (a second click cannot start a second plan) and only approvals run the agent.
-- Guardrails: the action is the one the engineer approved, never the agent's. The OTA campaign is the one the
-- engineer saw. Parts are never more than the stock the engineer saw nor 500. Slots are never more than 2000.
-- A failed or unreadable answer falls back to a rule: reserve parts for 2% of the affected vehicles.
INSERT INTO containment_actions
WITH first_decision AS (
  SELECT
    case_id,
    MIN(decided_at) AS decided_at,
    MAX(cohort_id) AS cohort_id,
    MAX(decision) AS decision,
    MAX(approved_action) AS approved_action,
    MAX(engineer) AS engineer,
    MAX(ota_campaign_id) AS ota_campaign_id,
    MAX(repair_part_id) AS repair_part_id,
    MAX(stock_on_hand) AS stock_on_hand,
    MAX(affected_vehicles) AS affected_vehicles
  FROM case_decisions
  GROUP BY case_id
),
new_decisions AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE first_decision PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_DECISION']
  )
),
approved AS (
  SELECT case_id, decided_at, cohort_id, approved_action, engineer, ota_campaign_id, repair_part_id,
         stock_on_hand, affected_vehicles
  FROM new_decisions
  WHERE decision = 'APPROVED'
),
planned AS (
  SELECT a.*, r.agent_status, r.response
  FROM approved a,
  LATERAL TABLE(AI_RUN_AGENT(
    'containment_planner_agent',
    CONCAT(
      'case_id=', a.case_id,
      '; cohort_id=', a.cohort_id,
      '; approved_action=', a.approved_action,
      '; affected_vehicles=', COALESCE(CAST(a.affected_vehicles AS STRING), 'unknown'),
      '; repair_part_id=', COALESCE(a.repair_part_id, 'NONE'),
      '; inventory_query=SELECT part_id, part_name, on_hand, updated_at FROM `inventory` WHERE part_id = ''', COALESCE(a.repair_part_id, 'NONE'), ''' ORDER BY updated_at DESC LIMIT 3',
      '; supplier_query=SELECT part_id, lead_time_days, min_order_qty, unit_price_eur FROM `suppliers` WHERE part_id = ''', COALESCE(a.repair_part_id, 'NONE'), ''' LIMIT 3',
      '; workshops_query=SELECT market, market_name, free_slots_next_7_days, as_of FROM `workshop_capacity` ORDER BY as_of DESC LIMIT 15',
      '; faults_query=SELECT vin, market, fault_code, event_time FROM `vehicle_fault_events` WHERE cohort_id = ''', a.cohort_id, ''' ORDER BY event_time DESC LIMIT 60'
    ),
    CONCAT('CA-', a.case_id)
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    TRY_CAST(REGEXP_EXTRACT(response, 'PARTS=([0-9]{1,6})', 1) AS INT) AS agent_parts,
    TRY_CAST(REGEXP_EXTRACT(response, 'SLOTS=([0-9]{1,6})', 1) AS INT) AS agent_slots,
    NULLIF(TRIM(REGEXP_EXTRACT(response, 'MARKETS=([A-Z, ]{2,60})', 1)), 'NONE') AS agent_markets,
    NULLIF(TRIM(REGEXP_EXTRACT(response, 'MESSAGE=([^;]{1,400})', 1)), 'NONE') AS agent_message,
    TRIM(REGEXP_EXTRACT(response, 'RATIONALE=([^;]{1,700})', 1)) AS agent_rationale,
    CAST(CEIL(COALESCE(affected_vehicles, 0) * 0.02) AS INT) AS rule_parts,
    approved_action IN ('CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN') AS needs_workshop
  FROM planned
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_parts IS NOT NULL AND agent_slots IS NOT NULL
             AND agent_rationale IS NOT NULL, FALSE) AS agent_ok
  FROM parsed
)
SELECT
  CONCAT('CA-', case_id) AS `key`,
  case_id,
  COALESCE(cohort_id, 'unknown') AS cohort_id,
  approved_action AS containment_action,
  CASE WHEN approved_action = 'OTA_HOLD' THEN ota_campaign_id END AS ota_campaign_id,
  repair_part_id,
  CASE WHEN needs_workshop AND repair_part_id IS NOT NULL
       THEN GREATEST(0, LEAST(CASE WHEN agent_ok THEN agent_parts ELSE rule_parts END,
                              COALESCE(stock_on_hand, 0), 500))
       ELSE 0 END AS parts_reserved,
  stock_on_hand,
  CASE WHEN needs_workshop THEN COALESCE(CASE WHEN agent_ok THEN agent_markets END, 'ALL') END AS workshop_markets,
  CASE WHEN needs_workshop
       THEN GREATEST(0, LEAST(CASE WHEN agent_ok THEN agent_slots ELSE rule_parts END, 2000))
       ELSE 0 END AS workshop_slots,
  COALESCE(
    CASE WHEN agent_ok THEN agent_message END,
    CASE approved_action
      WHEN 'OTA_HOLD' THEN 'The latest software update for your vehicle is paused while we check it. You do not need to do anything.'
      WHEN 'CHARGE_LIMIT_ADVISORY' THEN 'Please limit charging to 80 percent and book a free battery check at your workshop.'
      WHEN 'WORKSHOP_CAMPAIGN' THEN 'Please book a free repair at your workshop. The parts for your vehicle are reserved.'
      ELSE 'No action is needed.'
    END
  ) AS owner_message,
  CASE WHEN agent_ok THEN agent_rationale
       ELSE CONCAT('The planner agent gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the rule applies: reserve parts for 2 percent of the affected vehicles, within stock.') END
    AS rationale,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  engineer AS approved_by,
  decided_at AS approved_at,
  CURRENT_TIMESTAMP AS planned_at
FROM checked;
```

#### `flink/13-reserve-parts-for-cases.sql`

```sql
-- PartsCast continuity, step 1: a containment plan that reserves spare parts is demand for those parts. Write it to
-- parts_usage, next to the daily workshop repairs, so the demand forecast includes quality campaigns.
INSERT INTO parts_usage
SELECT
  COALESCE(repair_part_id, 'unknown') AS part_id,
  'central-parts-warehouse' AS warehouse_id,
  COALESCE(parts_reserved, 0) AS quantity,
  'QUALITY_CASE_RESERVATION' AS usage_type,
  case_id,
  COALESCE(planned_at, CURRENT_TIMESTAMP) AS event_time
FROM containment_actions
WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL;
```

#### `flink/14-forecast-parts-demand.sql`

```sql
-- PartsCast continuity, step 2: forecast the demand of every spare part per one-minute window (one window stands
-- for one day) with ML_FORECAST (ARIMA, built into Flink). It needs 10 windows of history per part.
-- ML_FORECAST returns ARRAY<ROW<timestamp, forecast_value, lower_bound, upper_bound, rmse, aic>>, one row per
-- horizon step: [1][2] is the forecast of the next window, [1][3] and [1][4] its bounds.
INSERT INTO demand_forecast
WITH per_minute AS (
  SELECT
    part_id,
    warehouse_id,
    window_start,
    window_time,
    CAST(SUM(quantity) AS INT) AS demand_quantity
  FROM TABLE(TUMBLE(TABLE parts_usage, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY part_id, warehouse_id, window_start, window_end, window_time
),
forecasted AS (
  SELECT
    *,
    ML_FORECAST(
      CAST(demand_quantity AS DOUBLE),
      window_time,
      JSON_OBJECT('minTrainingSize' VALUE 10, 'maxTrainingSize' VALUE 40, 'enableStl' VALUE FALSE)
    ) OVER (
      PARTITION BY part_id, warehouse_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS prediction
  FROM per_minute
)
SELECT
  CONCAT(part_id, '|', DATE_FORMAT(CAST(window_start AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm')) AS `key`,
  part_id,
  warehouse_id,
  window_start,
  demand_quantity,
  GREATEST(prediction[1][2], 0.0) AS forecast_mean,
  GREATEST(prediction[1][3], 0.0) AS forecast_lower,
  GREATEST(prediction[1][4], 0.0) AS forecast_upper,
  CAST(prediction[1][1] AS TIMESTAMP_LTZ(3)) AS forecast_ts
FROM forecasted
WHERE prediction IS NOT NULL AND prediction[1][2] IS NOT NULL;
```

#### `flink/15-recommend-parts-reorder.sql`

```sql
-- PartsCast continuity, step 3: every parts reservation runs the parts reorder agent (the PartsCast reorder agent),
-- which reads the demand forecast and the supplier terms through the Real-Time Context Engine.
-- Guardrails: DECISION must be REORDER or MONITOR and ORDER_QTY a number up to 5000. Otherwise a rule decides:
-- reorder the reserved quantity when the free stock fell below the reservation itself.
INSERT INTO reorder_decisions
WITH reservations AS (
  SELECT
    case_id,
    repair_part_id AS part_id,
    parts_reserved,
    GREATEST(COALESCE(stock_on_hand, 0) - parts_reserved, 0) AS stock_after_reservation
  FROM containment_actions
  WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL
),
recommended AS (
  SELECT s.*, r.agent_status, r.response
  FROM reservations s,
  LATERAL TABLE(AI_RUN_AGENT(
    'parts_reorder_agent',
    CONCAT(
      'case_id=', s.case_id,
      '; part_id=', s.part_id,
      '; parts_reserved=', CAST(s.parts_reserved AS STRING),
      '; stock_after_reservation=', CAST(s.stock_after_reservation AS STRING),
      '; forecast_query=SELECT part_id, window_start, demand_quantity, forecast_mean, forecast_upper FROM `demand_forecast` WHERE part_id = ''', s.part_id, ''' ORDER BY window_start DESC LIMIT 5',
      '; supplier_query=SELECT part_id, lead_time_days, min_order_qty, unit_price_eur FROM `suppliers` WHERE part_id = ''', s.part_id, ''' LIMIT 3'
    ),
    CONCAT('RO-', s.case_id)
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    REGEXP_EXTRACT(response, 'DECISION=(REORDER|MONITOR)', 1) AS agent_decision,
    TRY_CAST(REGEXP_EXTRACT(response, 'ORDER_QTY=([0-9]{1,6})', 1) AS INT) AS agent_quantity,
    TRIM(REGEXP_EXTRACT(response, 'RATIONALE=([^;]{1,700})', 1)) AS agent_rationale
  FROM recommended
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_decision IS NOT NULL AND agent_quantity IS NOT NULL
             AND agent_quantity <= 5000 AND agent_rationale IS NOT NULL, FALSE) AS agent_ok
  FROM parsed
)
SELECT
  CONCAT('RO-', case_id) AS `key`,
  case_id,
  COALESCE(part_id, 'unknown') AS part_id,
  parts_reserved,
  stock_after_reservation,
  CASE WHEN agent_ok THEN agent_decision
       WHEN stock_after_reservation < parts_reserved THEN 'REORDER'
       ELSE 'MONITOR' END AS decision,
  CASE WHEN agent_ok THEN agent_quantity
       WHEN stock_after_reservation < parts_reserved THEN parts_reserved
       ELSE 0 END AS order_quantity,
  CASE WHEN agent_ok THEN agent_rationale
       ELSE CONCAT('The reorder agent gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the rule applies: replace the reserved parts when free stock is below the reservation.') END
    AS rationale,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  CURRENT_TIMESTAMP AS decided_at
FROM checked;
```

### Paste here your schema

The Avro value schemas are below. They are copies of the files in [`schemas/`](schemas/), which Flink registered when it
created the tables. The upsert topics and the agent topics use raw string Kafka keys, which are not part of the value
schemas.

#### `schemas/vehicle-fault-events.avsc`

```json
{
  "type": "record",
  "name": "vehicle_fault_events_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "vin", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "powertrain", "type": "string"},
    {"name": "vehicle_model", "type": "string"},
    {"name": "component", "type": "string"},
    {"name": "fault_code", "type": "string"},
    {"name": "fault_description", "type": "string"},
    {"name": "software_version", "type": ["null", "string"], "default": null},
    {"name": "battery_batch", "type": ["null", "string"], "default": null},
    {"name": "supplier_lot", "type": ["null", "string"], "default": null},
    {"name": "market", "type": "string"},
    {"name": "odometer_km", "type": "int"},
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/fleet-cohorts.avsc`

```json
{
  "type": "record",
  "name": "fleet_cohorts_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "cohort_id", "type": "string"},
    {"name": "powertrain", "type": "string"},
    {"name": "vehicle_model", "type": "string"},
    {"name": "component", "type": "string"},
    {"name": "cohort_attribute", "type": "string"},
    {"name": "vehicles_in_field", "type": "int"},
    {"name": "markets", "type": "string"},
    {"name": "repair_part_id", "type": ["null", "string"], "default": null},
    {"name": "as_of", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/ota-campaigns.avsc`

```json
{
  "type": "record",
  "name": "ota_campaigns_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "campaign_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "software_version", "type": "string"},
    {"name": "wave", "type": "int"},
    {"name": "campaign_status", "type": "string"},
    {"name": "vehicles_targeted", "type": "int"},
    {"name": "vehicles_updated", "type": "int"},
    {"name": "as_of", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/workshop-capacity.avsc`

```json
{
  "type": "record",
  "name": "workshop_capacity_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "market", "type": "string"},
    {"name": "market_name", "type": "string"},
    {"name": "workshops", "type": "int"},
    {"name": "free_slots_next_7_days", "type": "int"},
    {"name": "as_of", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/inventory.avsc`

```json
{
  "type": "record",
  "name": "inventory_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "part_id", "type": "string"},
    {"name": "part_name", "type": "string"},
    {"name": "warehouse_id", "type": "string"},
    {"name": "on_hand", "type": "int"},
    {"name": "updated_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/suppliers.avsc`

```json
{
  "type": "record",
  "name": "suppliers_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "part_id", "type": "string"},
    {"name": "supplier_id", "type": "string"},
    {"name": "lead_time_days", "type": "int"},
    {"name": "min_order_qty", "type": "int"},
    {"name": "unit_price_eur", "type": "double"},
    {"name": "updated_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/parts-usage.avsc`

```json
{
  "type": "record",
  "name": "parts_usage_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "part_id", "type": "string"},
    {"name": "warehouse_id", "type": "string"},
    {"name": "quantity", "type": "int"},
    {"name": "usage_type", "type": "string"},
    {"name": "case_id", "type": ["null", "string"], "default": null},
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/cohort-health.avsc`

```json
{
  "type": "record",
  "name": "cohort_health_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "cohort_id", "type": "string"},
    {"name": "window_start", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "window_end", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "fault_count", "type": "int"},
    {"name": "vehicles_reporting", "type": "int"},
    {"name": "expected_faults", "type": ["null", "double"], "default": null},
    {"name": "expected_upper_bound", "type": ["null", "double"], "default": null},
    {"name": "is_anomaly", "type": "boolean"}
  ]
}
```

#### `schemas/quality-cases.avsc`

```json
{
  "type": "record",
  "name": "quality_cases_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "powertrain", "type": ["null", "string"], "default": null},
    {"name": "anomaly_window_start", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "anomaly_window_end", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "fault_count", "type": ["null", "int"], "default": null},
    {"name": "expected_upper_bound", "type": ["null", "double"], "default": null},
    {"name": "severity", "type": ["null", "string"], "default": null},
    {"name": "proposed_action", "type": ["null", "string"], "default": null},
    {"name": "affected_vehicles", "type": ["null", "int"], "default": null},
    {"name": "suspected_root_cause", "type": ["null", "string"], "default": null},
    {"name": "rationale", "type": ["null", "string"], "default": null},
    {"name": "decided_by", "type": ["null", "string"], "default": null},
    {"name": "agent_status", "type": ["null", "string"], "default": null},
    {"name": "agent_response", "type": ["null", "string"], "default": null},
    {"name": "opened_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

#### `schemas/case-decisions.avsc`

```json
{
  "type": "record",
  "name": "case_decisions_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "decision", "type": "string"},
    {"name": "approved_action", "type": "string"},
    {"name": "engineer", "type": "string"},
    {"name": "engineer_note", "type": ["null", "string"], "default": null},
    {"name": "ota_campaign_id", "type": ["null", "string"], "default": null},
    {"name": "repair_part_id", "type": ["null", "string"], "default": null},
    {"name": "stock_on_hand", "type": ["null", "int"], "default": null},
    {"name": "affected_vehicles", "type": ["null", "int"], "default": null},
    {"name": "decided_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/containment-actions.avsc`

```json
{
  "type": "record",
  "name": "containment_actions_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "containment_action", "type": ["null", "string"], "default": null},
    {"name": "ota_campaign_id", "type": ["null", "string"], "default": null},
    {"name": "repair_part_id", "type": ["null", "string"], "default": null},
    {"name": "parts_reserved", "type": ["null", "int"], "default": null},
    {"name": "stock_on_hand", "type": ["null", "int"], "default": null},
    {"name": "workshop_markets", "type": ["null", "string"], "default": null},
    {"name": "workshop_slots", "type": ["null", "int"], "default": null},
    {"name": "owner_message", "type": ["null", "string"], "default": null},
    {"name": "rationale", "type": ["null", "string"], "default": null},
    {"name": "decided_by", "type": ["null", "string"], "default": null},
    {"name": "agent_status", "type": ["null", "string"], "default": null},
    {"name": "agent_response", "type": ["null", "string"], "default": null},
    {"name": "approved_by", "type": ["null", "string"], "default": null},
    {"name": "approved_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "planned_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

#### `schemas/demand-forecast.avsc`

```json
{
  "type": "record",
  "name": "demand_forecast_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "part_id", "type": "string"},
    {"name": "warehouse_id", "type": "string"},
    {"name": "window_start", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "demand_quantity", "type": ["null", "int"], "default": null},
    {"name": "forecast_mean", "type": ["null", "double"], "default": null},
    {"name": "forecast_lower", "type": ["null", "double"], "default": null},
    {"name": "forecast_upper", "type": ["null", "double"], "default": null},
    {"name": "forecast_ts", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

#### `schemas/reorder-decisions.avsc`

```json
{
  "type": "record",
  "name": "reorder_decisions_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "part_id", "type": "string"},
    {"name": "parts_reserved", "type": ["null", "int"], "default": null},
    {"name": "stock_after_reservation", "type": ["null", "int"], "default": null},
    {"name": "decision", "type": ["null", "string"], "default": null},
    {"name": "order_quantity", "type": ["null", "int"], "default": null},
    {"name": "rationale", "type": ["null", "string"], "default": null},
    {"name": "decided_by", "type": ["null", "string"], "default": null},
    {"name": "agent_status", "type": ["null", "string"], "default": null},
    {"name": "agent_response", "type": ["null", "string"], "default": null},
    {"name": "decided_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

### (Optional feedback) What feature in Confluent could make this project really easy?

Each item below is a problem that I found when I built QEWA, and a feature that removes it:

1. Agents that change without a restart. A running Flink job keeps the agent definition it started with. After I
   dropped and created an agent with new options, the running job still failed with the old options. A restart reads
   the input again and runs the agent again for old events. An `ALTER AGENT` that running jobs pick up can remove this.
2. Failure reasons for agent runs. A failed run returned only "Workflow terminated after 1 consecutive failures.
   Errors: Unknown final reason: UNKNOWN". A reason such as "output token limit reached" or the failing tool call can
   save hours of guessing.
3. Structured output for agents. I ask for one line of `KEY=VALUE` pairs and parse it with `REGEXP_EXTRACT`, and I need
   a fallback rule for answers that do not parse. A response schema for `CREATE AGENT` can remove both.
4. Documentation that matches `ML_FORECAST`. The documentation lists ROW fields such as `forecast_value`, but the
   function returns `ARRAY<ROW<timestamp, forecast_value, ...>>`. `forecast.forecast_value` then failed with
   "Table 'forecast' not found", which does not point to the type. A probe statement showed the real type.
5. Typed results from the Lightning Tables SQL API. Every value comes back as text, also `INT` and `BOOLEAN` columns, so
   the client converts types by column name.
6. Connector validation before creation. `confluent connect cluster create` succeeded, but the connector was `FAILED`
   because of two configuration values. A dry run that validates the configuration can catch this before creation.
7. A built-in RTCE tool. The agents reach Lightning Tables through an MCP connection with a Global API key. A built-in
   tool that uses the identity of the Flink statement can remove this key.

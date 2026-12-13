# Agentic Automotive QEWA — Quality Early Warning & Act for connected vehicles

Agentic Automotive QEWA (Quality Early Warning & Act) is a demo pipeline for connected vehicles. It finds a field
quality problem in the first minutes after it starts, acts on it, and then checks that the action worked. Flink
measures the fault rate of every vehicle cohort per 1,000 vehicles online and detects anomalies. A Streaming Agent
investigates and opens a quality case with a proposed containment action. For a CRITICAL case, a drafter agent and a
critic agent give a second opinion first. Quality engineers sign in and approve or reject the proposal; a CRITICAL
case needs two different engineers (four-eyes). Then agents plan the containment, reorder spare parts, and draft an
8D report for the supplier of a failing part. A few minutes later, Flink checks whether the fault rate fell back to
normal: the case is EFFECTIVE, or it is ESCALATED.

QEWA uses Confluent Cloud for Apache Kafka, Flink, Streaming Agents, Lightning Tables with the Real-Time Context Engine
(RTCE), Tableflow, and the HTTP Sink V2 connector. QEWA extends PartsCast, my earlier spare-parts forecaster: a
containment plan that reserves spare parts starts the PartsCast reorder agent.

All data is synthetic, and every name of a vehicle model, fault code, part, supplier lot, and engineer is invented.
QEWA proposes and plans containment actions. It does not message real owners, pause real software campaigns, or place
orders. The euro values in the dashboard are illustrative assumptions, not measured savings. [DEMO.md](DEMO.md) gives
the steps of the demo and the measured results.

![QEWA architecture](docs/images/architecture.png)

## Architecture

1. **Connected fleet.** A Python simulator (`uv run qewa-simulator`) writes fault codes to `vehicle_fault_events`.
   Each fault carries the configuration of the vehicle (software version, battery cell batch, supplier lot), not a
   cohort label. Every minute, the simulator also reports the vehicles online per cohort to `fleet_exposure`. Faults
   are random (Poisson), with a daily-like wave of ±20%, so the baseline is noisy like a real fleet. Four cohorts get an
   incident: after a 2-minute ramp, their fault rate is about four times the baseline. Two cohorts stay healthy as a
   control group. The simulator also writes the current state that the agents need: `fleet_cohorts`, `ota_campaigns`,
   `workshop_capacity`, `inventory`, `suppliers`, and the daily workshop repairs in `parts_usage`.
2. **Detect.** Flink derives the cohort of each fault from the vehicle configuration, counts faults per cohort and
   minute, and divides by the vehicles online: the fault rate per 1,000 vehicles. `ML_DETECT_ANOMALIES` (ARIMA, built
   into Flink) learns the rate of each cohort and flags a minute that is far above it. The result goes to
   `cohort_health`. Flink also counts the vehicles that report faults per cohort and market in `cohort_market_health`,
   so the agents do not have to count rows.
3. **Triage.** The first anomaly of an episode starts the quality investigator agent. The agent decides which live
   context it needs and queries the Lightning Tables through RTCE. It opens a quality case in `quality_cases` with a
   severity, a suspected root cause, and one proposed containment action.
4. **Second opinion.** For a CRITICAL case, the drafter agent re-checks the evidence, the critic agent checks the
   draft against safety rules, and the drafter writes the final proposal with the critic's feedback
   (`case_reviews`).
5. **Human in the loop.** Quality engineers sign in to the Streamlit UI with a personal token and approve or reject
   the proposal. They can choose another action from the allowed list. A CRITICAL case needs a first and a second
   approval from two different engineers. The FastAPI backend writes every decision to `case_decisions`.
6. **Contain.** A final approval starts the containment planner agent. It plans the parts reservation, the workshop
   markets and slots, and the message to vehicle owners (`containment_actions`). A plan that reserves parts starts
   the parts reorder agent from PartsCast (`reorder_decisions`). A workshop campaign for a supplier part starts the
   supplier 8D agent, which drafts an 8D problem-solving report for the supplier (`supplier_8d_reports`).
7. **Act and verify.** The HTTP Sink V2 connector sends plans, outcomes, 8D drafts, and agent alerts to a downstream
   webhook, a stand-in for the OTA backend, the dealer network, and supplier quality. The simulator reads the plans
   too (the closed loop): an OTA hold pauses the rollout, a reservation lowers the stock, and the fault rate of a
   contained cohort decays. Four to five minutes after a plan, Flink compares the fault rate of the cohort with its
   normal range: the outcome is `EFFECTIVE` or `ESCALATED` (`case_outcomes`).
8. **Operate.** Every agent run is logged in `agent_trace_log`. Flink raises an alert for every agent answer that fell
   back to a rule (`agent_alerts`), keeps the fallback rate of every agent (`agent_health`), and joins the whole
   lifecycle of every case in `case_status`.

Lightning Tables make 20 topics available to SQL queries. The agents query them through the Real-Time Context Engine.
RTCE is an MCP server (MCP, the Model Context Protocol, is a standard way for an AI agent to call tools). The agents may
use only the read tools `getMetadata` and `queryData`. The FastAPI backend reads the same tables through the Lightning
Tables SQL API. All agents run on Claude Sonnet 4.6, hosted in Confluent (Managed Model Inference), so no model
provider account or key is needed.

Tableflow writes `quality_cases`, `containment_actions`, `case_outcomes`, `supplier_8d_reports`, and `cohort_health` as
Apache Iceberg tables in Confluent Managed Storage. The History tab of the UI runs Flink snapshot queries on them. On a
Tableflow-enabled topic, a snapshot query reads the history that Tableflow materialized, unioned with the newest Kafka
messages.

| Topic | Written by | Kind |
|---|---|---|
| `vehicle_fault_events` | simulator | append-only: each fault, with the vehicle configuration |
| `fleet_exposure` | simulator | append-only: vehicles online per cohort and minute |
| `fleet_cohorts`, `ota_campaigns`, `workshop_capacity`, `inventory`, `suppliers` | simulator | upsert: the newest record per key is the current state |
| `parts_usage` | simulator and Flink | append-only: workshop repairs and reservations of quality cases |
| `cohort_health` | Flink (`ML_DETECT_ANOMALIES`) | append-only: fault rate per 1,000 vehicles per cohort and minute, with the verdict |
| `cohort_market_health` | Flink | append-only: vehicles that reported faults per cohort and market, last 10 minutes |
| `quality_cases` | Flink (quality investigator agent) | append-only: one case per anomaly episode |
| `case_reviews` | Flink (drafter and critic agents) | append-only: the second opinion on a CRITICAL case |
| `case_decisions` | FastAPI (signed-in engineers) | append-only: first approvals, approvals, and rejections |
| `containment_actions` | Flink (containment planner agent) | append-only: one plan per approved case |
| `case_outcomes` | Flink | append-only: `EFFECTIVE` or `ESCALATED`, one per plan |
| `supplier_8d_reports` | Flink (supplier 8D agent) | append-only: one 8D draft per workshop campaign |
| `demand_forecast` | Flink (`ML_FORECAST`) | upsert: spare-part demand forecast per minute |
| `reorder_decisions` | Flink (parts reorder agent) | append-only: one reorder recommendation per reservation |
| `agent_trace_log` | Flink (`AI_RUN_AGENT` system log) | append-only: model messages, tool calls, and errors of every agent run |
| `agent_alerts`, `agent_health` | Flink | append-only alerts per fallback; upsert runs and fallback rate per agent |
| `case_status` | Flink | upsert: the lifecycle of every case |

The agent topics are append-only on purpose. `AI_RUN_AGENT` accepts only append-only input, and every record is an
audit record of one decision with the full answer of the agent.

## The four incident scenarios

The scenarios follow the problems that lead the recalls of each powertrain:

| Powertrain | Cohort | Injected incident | Likely containment (the agents decide, the engineers can change it) | Context |
|---|---|---|---|---|
| Battery electric (BEV) | Battery management software 24.3.1, OTA wave 3 | cell-balancing and state-of-charge faults after the update | `OTA_HOLD`: pause the rollout. The vehicles that already have the update keep failing, so the effectiveness check escalates the case. | Electrical and software faults lead battery-electric recalls. Battery recalls are rarer but the most serious. ([PlainVIN](https://plainvin.com/guides/electric-vehicle-recalls/)) |
| Plug-in hybrid (PHEV) | Battery cell batch B-2207 | cell temperature above the limit while charging | `CHARGE_LIMIT_ADVISORY`: owners limit charging, battery modules are reserved. A possible fire makes it CRITICAL: second opinion and four-eyes approval. | 20 of 32 plug-in hybrid high-voltage recalls name a fire. ([PlainVIN](https://plainvin.com/guides/hybrid-high-voltage-battery-recalls/)) |
| Full hybrid (HEV) | Inverter coolant pump, supplier lot CP-118 | low coolant flow, inverter over-temperature | `WORKSHOP_CAMPAIGN`: reserve pumps, book workshop slots, draft the 8D report for the pump supplier | Hybrids fail mostly in inverters, coolant pumps, and software. ([PlainVIN](https://plainvin.com/guides/hybrid-high-voltage-battery-recalls/)) |
| Combustion engine (ICE) | Body wiring harness, lot HL-0925 | intermittent CAN bus loss, open lamp circuit | `WORKSHOP_CAMPAIGN`: reserve repair kits, book workshop slots, draft the 8D report for the harness supplier | "Electrical System: Wiring" was the component in most NHTSA recall campaigns in 2025 (41). ([American Factbook](https://americanfactbook.org/vehicle-safety/rankings/components-by-recalls)) |

For scale: the global car makers paid $57.9 billion in warranty claims in 2024, 18% more than in 2023
([Warranty Week](https://warrantyweek.com/archive/ww20251030.html)).

## Requirements

- A Confluent Cloud organization with a payment method, and a user who may create environments (OrganizationAdmin)
- The [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html), signed in with `confluent login`.
  The deploy uses it only once, to create the Terraform deploy key. All other steps call the Confluent Cloud REST APIs
  with API keys.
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
   `terraform/core` (environment, Kafka cluster, Flink compute pool, service accounts, the Kafka, Schema Registry,
   Flink, and Tableflow API keys, and the Global API key of RTCE) and writes `.env`, with a sign-in token for each of
   three demo engineers. Then, through the Confluent Cloud REST APIs, it creates the Flink MCP connection
   `rtce-connection`, runs the Flink SQL in [`flink/`](flink/), enables Lightning Tables and RTCE on 20 topics,
   creates the HTTP Sink V2 connector and a [webhook.site](https://webhook.site) inbox, and enables Tableflow. In the
   test run, a redeploy of the pipeline on the existing core (`--skip-core`) took about 6 minutes; the first run also
   creates the core infrastructure with Terraform. `credentials.env` and `.env` contain secrets, and `.gitignore`
   excludes them. All these resources have charges. To deploy to another region, set `TF_VAR_cloud_region` in
   `credentials.env` before the first deploy.

3. Start the three local processes, each in its own terminal:

   ```bash
   uv run qewa-simulator     # synthetic fleet: 30 minutes of history, then live data and four incidents
   uv run qewa-api           # FastAPI backend on http://127.0.0.1:8000 (OpenAPI docs on /docs)
   uv run qewa-dashboard     # Streamlit UI on http://localhost:8501
   ```

   The simulator starts the first incident (BEV) after 2 minutes and the next ones every 4 minutes. Use
   `--incidents`, `--first-incident-after`, `--incident-gap`, `--incident-minutes`, and `--seed` to change the plan.
   A cohort can appear more than once in `--incidents`: the second incident is a new episode with a new case.

## How it works

### Detection

`flink/10-detect-cohort-anomalies.sql` unions the faults (through the view `fault_events_by_cohort`, which derives the
cohort from the vehicle configuration) with the vehicles online, and computes the fault rate per 1,000 vehicles per
cohort and minute. A rate instead of a count matters: during an OTA rollout, the cohort of the new software grows every
minute, so its fault count grows even when nothing is wrong.

`ML_DETECT_ANOMALIES` learns each cohort from 12 to 60 minutes of history and flags a minute above the upper bound of
its 99.99% prediction interval. There is no fixed threshold. Three guardrails stop false alarms from noise: the model
must have seen the cohort for at least 20 minutes, and the rate must be at least twice the expected rate and twice the
mean rate of the cohort so far. An early test run had only the prediction interval and the twice-the-expected-rate
guardrail: one minute of a healthy cohort was 2.2 times its expected rate, and the investigator agent opened a case for
it. The warm-up and mean-rate guardrails came after that run. In the measured run in [DEMO.md](DEMO.md), the two healthy
cohorts had no abnormal minute.

The job unions two event-time sources, so it sets `sql.tables.scan.idle-timeout` to `0s`: Flink never marks a source
idle and always waits for both. With the default idle timeout of Confluent Cloud, a test run lost the faults of the
30-minute history, which the simulator writes in one burst: the history minutes had their vehicles online but no
faults. With the idle timeout off, every history minute of every cohort had its faults.

An episode starts with an anomaly that has no other anomaly of the same cohort in the 20 minutes before it
(`flink/12-open-quality-cases.sql`). Each episode opens one case, and the case ID carries the start of the episode,
for example `QC-HEV-INV-CP118-1213-2157`. A cohort that fails again after a quiet period opens a new case.

### The six Streaming Agents

| Agent | Starts on | Chooses its context from (Lightning Tables through RTCE) | Writes |
|---|---|---|---|
| `quality_investigator_agent_v2` | the first anomaly of an episode | `fleet_cohorts`, `cohort_health`, `cohort_market_health`, `vehicle_fault_events`, `ota_campaigns` | `quality_cases` |
| `critical_case_drafter_v2` | a CRITICAL case (twice: draft and final) | `fleet_cohorts`, `cohort_health`, `cohort_market_health`, `vehicle_fault_events` | `case_reviews` |
| `critical_case_critic_v2` | the draft of the drafter | no tools: it checks the draft against six safety rules | `case_reviews` |
| `containment_planner_agent_v2` | a final approval | `cohort_market_health`, `inventory`, `suppliers`, `workshop_capacity` | `containment_actions` |
| `parts_reorder_agent_v2` (PartsCast) | a plan that reserves parts | `demand_forecast`, `suppliers` | `reorder_decisions` |
| `supplier_8d_agent_v2` | a workshop-campaign plan | `quality_cases`, `cohort_health`, `cohort_market_health`, `vehicle_fault_events` | `supplier_8d_reports` |

The jobs give an agent the facts of the case, not the queries to run. Each prompt lists the Lightning Tables, their
columns, and the SQL that Lightning accepts, and the agent decides which queries it needs, within a budget of four to
six queries. The investigator, for example, compares the cohort with the sibling cohort of the same component, looks
at the fault codes and the repeat vehicles, and checks the OTA campaigns for a software cohort. Flink does the
counting (`cohort_market_health`), so no agent counts vehicles in rows of raw events. Every agent ends its answer with
one line that holds a JSON object, and Flink reads its fields with `JSON_VALUE`. The prompts are in
`flink/04-agents.sql`.

The second opinion uses the reflection pattern in three explicit steps (`flink/13-review-critical-cases.sql`): the
drafter writes a proposal, the critic answers `APPROVED` or `REQUIRED_CHANGES` with the rules that fail, and the
drafter writes the final proposal with that feedback. The engineers see the final proposal and the critic's verdict.
Confluent documents a native agent type for reflection, but in `eu-central-1` `AI_RUN_AGENT` answered "Unsupported
agent type: reflection", so the job chains the two agents itself. This also keeps the critic's verdict for the audit.

### Guardrails and the deterministic fallback

- **Allowlists.** Severity must be `CRITICAL`, `HIGH`, `MEDIUM`, or `LOW`. A containment action must be `OTA_HOLD`,
  `CHARGE_LIMIT_ADVISORY`, `WORKSHOP_CAMPAIGN`, or `MONITOR`. Flink accepts nothing else.
- **The engineers decide the action.** The planner plans only the action that the engineers approved. For an OTA
  hold, the campaign is the one that the engineers saw.
- **Limits.** Reserved parts are never more than the stock that the engineers saw, nor more than 500. Workshop slots
  are never more than 2000. An order quantity is never more than 5000.
- **Fallback.** When an agent run fails or its answer has no valid JSON line, a deterministic rule decides, and
  `decided_by` is `RULE_FALLBACK` instead of `AGENT`. Examples: the investigator rule maps the component to an action
  (battery management software → `OTA_HOLD`). The planner rule reserves parts for 2% of the affected vehicles, within
  stock. A failed 8D run leaves a short stub that says so.
- **No silent actions.** No containment plan exists without a final approval. The agents only plan, and every record
  keeps the full agent answer for the audit.
- **Resilience.** `handle_exception = continue` turns a failed run into a `FAILURE` record instead of stopping the job,
  and `max_consecutive_failures = 3` retries a failed tool or model step.

### The engineer decision (human in the loop)

Engineers sign in with a bearer token. `uv run qewa-deploy` creates one random token for each of three fictional
engineers and stores them in `.env` (`QEWA_ENGINEERS`). The API takes the engineer's name from the token, never from
the request. `POST /api/cases/{case_id}/decision` writes the decision to `case_decisions` with what the engineers saw:
the OTA campaign, the repair part and its stock, the affected vehicles, the normal range, and the peak fault rate. This
record is the audit trail, and the planner's guardrails use its values as limits.

A CRITICAL case follows the four-eyes rule. The API accepts an approval only after the second opinion. The first
approval is recorded as `FIRST_APPROVAL`. The second approval must come from another engineer and confirms the action of
the first one; it is recorded as `APPROVED` with both names. To change the action, an engineer rejects the case.
The API answers HTTP 401 without a valid token, HTTP 409 for a second final decision or the same engineer twice, and
HTTP 422 for an action outside the allowlist.

For the demo, `QEWA_DEMO_SIGN_IN=true` lets the dashboard offer the three demo engineers in a list, so you can switch
engineers to show the four-eyes rule. Set it to `false` to sign in only with a pasted token. A production version
would use the company's identity provider instead of tokens in `.env`.

### The case lifecycle and the effectiveness check

`flink/21-case-status.sql` joins every lifecycle table in Flink into one upsert row per case in `case_status`:
`AWAITING_REVIEW` (CRITICAL only), `AWAITING_APPROVAL`, `AWAITING_SECOND_APPROVAL` (CRITICAL only),
`APPROVED_PLANNING`, `CONTAINMENT_PLANNED`, then `EFFECTIVE` or `ESCALATED`, or `REJECTED`. The API uses this view and
adds the decisions that it wrote in the last seconds.

`flink/18-verify-containment.sql` joins each plan with the cohort minute that ends 4 to 5 minutes after the plan (an
interval join on event time). The outcome is `EFFECTIVE` when the fault rate is back under the upper bound that the
cohort had before the incident, and `ESCALATED` otherwise. The HTTP Sink V2 connector sends both outcomes downstream.
An OTA hold shows why this check matters: it stops the rollout, but the vehicles that already run the faulty software
keep failing, so the case escalates to a stronger action such as a software rollback or a workshop campaign.

### Supplier 8D reports

For a workshop campaign, the part comes from one supplier lot (the coolant pumps of lot CP-118, the wiring harnesses
of lot HL-0925). `flink/19-draft-supplier-8d.sql` starts the supplier 8D agent, which reads the case, the fault trend,
the markets, and the fault events of the lot, and drafts an 8D problem-solving report in markdown: D1 team roles, D2
the problem with numbers from the data, D3 the approved interim containment, D4 root-cause hypotheses for the supplier
to verify (never a confirmed cause), D5 to D7 corrective and preventive actions, and D8 the closure criteria. The
draft goes to supplier quality through the webhook and can be downloaded in the dashboard.

### Delivery downstream

The HTTP Sink V2 connector sends `containment_actions`, `case_outcomes`, `supplier_8d_reports`, and `agent_alerts` as
JSON. Every request carries the header `Idempotency-Key` with the record key (for example `CA-<case ID>` for a plan),
so the receiver can drop a redelivery, and `X-QEWA-Topic`. A failed HTTP delivery goes to the error topic
`qewa_delivery_errors` instead of stopping the connector, and every successful delivery leaves a receipt in
`qewa_delivery_receipts`. A record that the connector cannot convert goes to the dead letter queue
`qewa_delivery_dlq`. Only `cohort_health` is read with read-uncommitted isolation, for fast detection. Every topic that
leads to an action is read with the default read-committed isolation, so a job that restarts after a failure does not
pass on records of an aborted transaction. One job per case step deduplicates with `TO_CHANGELOG` (first row per case),
so a replayed approval cannot start a second plan or a second reservation.

### Agent operations

Every `AI_RUN_AGENT` call writes its runtime log (model messages, tool calls, tool responses, errors) to the system
table `agent_trace_log`. The request ID tells the step: the case ID for the triage, and `REVIEW-`, `CRITIC-`,
`FINAL-`, `PLAN-`, `REORDER-`, or `8D-` before the case ID for the other agents. The dashboard shows the trace of a
case. `flink/20-monitor-agents.sql` writes an alert for every answer that fell back to a rule (`agent_alerts`, also
sent to the webhook) and keeps the runs, fallbacks, and fallback rate of every agent (`agent_health`). In a test run,
the 8D agent fell back twice: the trace showed `finish_reason: length`, because a full 8D report did not fit in the
output limit. The fix was a shorter draft and a higher limit.

### Versioned agents and jobs

A running Flink statement keeps the agent definition that it started with. So agent names carry a version
(`quality_investigator_agent_v2`), and every job file starts with a `-- version: N` header. The deploy names a job
after its version, for example `qewa-12-open-quality-cases-v2-1`. To change a prompt:

1. Copy the agent in `flink/04-agents.sql` with the next version (`_v3`) and change the prompt.
2. Point the job to the new agent and raise its `-- version:` header.
3. Run `uv run qewa-deploy --skip-core`.

The deploy creates the new agent, stops the old version of the job, and starts the new version from the latest offset:
it does not process old events again, so no agent runs twice for the same case. Events in the few seconds of the
switch are skipped. A DDL statement is named after a hash of its text, so a changed statement runs again on the next
deploy; because the tables use `CREATE TABLE IF NOT EXISTS`, a changed table needs a reset.

### PartsCast continuity

A plan that reserves parts becomes demand in `parts_usage` (`flink/15-reserve-parts-for-cases.sql`), next to the daily
workshop repairs. `ML_FORECAST` (ARIMA) forecasts the demand of each part per minute, and one minute stands for one
day, as in PartsCast (`flink/16-forecast-parts-demand.sql`). The parts reorder agent then reads the forecast and the
supplier terms and decides `REORDER` or `MONITOR` (`flink/17-recommend-parts-reorder.sql`). Its rule: reorder when the
free stock after the reservation is lower than the lead-time demand plus one minimum order quantity.

## The dashboard

The home page is a control room. It shows, from top to bottom:

- **KPI strip:** active cases, cases awaiting a decision, time to open a case, time to the containment plan,
  containment verified effective, vehicles protected, and the verified cost avoided.
- **Needs your decision:** one card per case that waits for an engineer, most severe first. A card shows the proposal,
  the root cause, the evidence (fault rate per 1,000 vehicles against the normal range), the critic's verdict for a
  CRITICAL case, the four-eyes progress, and the approve and reject buttons with the action list and a note.
- **Case pipeline:** the cases in each stage, from critic review to effective or escalated. Select a case to open its
  details.
- **Fleet pulse:** one tile per cohort with the current fault rate, the trend of the last 30 minutes, and the state of
  the cohort (normal, abnormal, or the stage of its open case).
- **Follow-ups and hand-offs:** escalated cases with the next step, 8D drafts to download for supplier quality, and
  reorder recommendations for purchasing.
- **Spare parts** and **agent operations:** stock and demand per part; runs, fallbacks, and the latest fallback alerts
  per agent.

The other tabs drill down: case details (timeline, triage, second opinion, the decisions as an audit trail, the plan,
the effectiveness check, the reorder, the 8D draft, and the agent trace), fleet health (rates and bounds of every
cohort), spare parts, agents, business impact, and the Tableflow history.

## Business impact panel

The UI computes these KPIs from the Lightning Tables (`qewa/kpi.py`):

- **Time to open a case:** from the start of the first abnormal minute of the episode to the quality case with a
  proposal.
- **Time to containment plan:** from the start of the first abnormal minute to the plan, including the engineers'
  decision time.
- **Containment verified effective:** the plans that the effectiveness check found `EFFECTIVE`, and the escalated ones.
- **Vehicles protected:** for an OTA hold, the vehicles that did not get the faulty update yet. For an advisory or a
  workshop campaign, the vehicles in the affected cohort. Escalated plans do not count.
- **Illustrative cost avoided:** vehicles protected × failure rate without action × cost per failure. Only plans that
  the effectiveness check verified count; plans that wait for the check show as "awaiting verification". The cost per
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
statements, the connector and its topics, Tableflow, Lightning Tables, the agents, the tool, the model, and all topics,
and keeps the environment:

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
keeps the values that you changed: the KPI assumptions, `WEBHOOK_URL`, `QEWA_ENGINEERS`, and `QEWA_DEMO_SIGN_IN`.
Leave `WEBHOOK_URL` empty to get a new webhook.site inbox on the next deploy, and delete `QEWA_ENGINEERS` to get new
tokens. `credentials.env` holds the Terraform deploy key and the optional `TF_VAR_cloud_region`. Do not commit `.env`
or `credentials.env`, and do not send their values in chat.

## Repository layout

| Path | Content |
|---|---|
| [`flink/`](flink/) | Flink SQL: `0*` tables, model, tool, and agents; `1*` and `2*` the continuous jobs |
| [`schemas/`](schemas/) | Avro value schemas that Flink registered for the topics |
| [`qewa/`](qewa/) | Python: simulator, FastAPI backend, Streamlit UI, KPIs, Lightning client, Confluent Cloud REST client, deploy and destroy |
| [`terraform/core/`](terraform/core/) | Environment, cluster, compute pool, service accounts, and keys |
| [`tests/`](tests/) | pytest suites |
| [`.github/workflows/`](.github/workflows/) | CI: tests and lint on every push and pull request |
| [`docs/`](docs/) | Architecture diagram source (`architecture.dot`) and images |

## Tests

```bash
uv run pytest
uv run ruff check qewa tests
```

GitHub Actions runs both on every push and pull request. The tests cover the simulator (same seed gives the same
fleet, the cohort rule matches the Flink view, incidents, containment and the escalation of an OTA hold, a recurring
episode, and the records match the Avro schemas), the KPI formulas (only verified containment counts), the decision
endpoint (sign-in, four-eyes, audit record, allowlist), the job versioning of the deploy, the reset order, the Confluent
Cloud REST client, and the README sections that copy the SQL and the schemas.

## License and attribution

QEWA is licensed under the GNU General Public License v3.0, like PartsCast. `terraform/core/` and
`qewa/flink_sql.py` are adapted from [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse)
under the Apache License 2.0. See [NOTICE](NOTICE).

## Submission answers

### What business problem does your app solve, who is affected, and what is the measurable benefit?

Automotive quality teams can lose days or weeks connecting scattered vehicle-fault signals to a confirmed field issue
and a safe response. During that delay, owners may face breakdowns or safety risks; quality engineers spend time finding
patterns; workshops must handle unplanned repairs; and spare-parts teams may need to source parts urgently. The OEM
bears warranty and recovery costs.

QEWA streams vehicle fault data, detects abnormal rates, and opens a quality case with a proposed containment action:
hold an over-the-air update, advise owners to limit charging, or start a workshop campaign. A quality engineer approves
or rejects the action. A CRITICAL case first gets a second opinion from a reviewer agent, and two different engineers
must approve it. After approval, agents plan the containment, decide whether to reorder spare parts, and draft the 8D
report for the supplier of the failing part. A few minutes later, QEWA checks whether the fault rate went back to
normal. If it did not, QEWA escalates the case.

For context, carmakers paid $57.9 billion in warranty claims in 2024, up 18% from 2023 (Warranty Week). In the
recorded test run, QEWA opened each of the four cases 102–160 seconds after the first abnormal minute. Plans were
ready 8–14 seconds after the final approval. The effectiveness check found 3 of 4 plans effective and escalated the
battery-software case, where vehicles that already had the update kept failing. These results show how quickly the
system turns a fleet signal into an engineer-ready case and a verified response. The 30-day comparison and the cost
figures in the dashboard use placeholder assumptions, not real-world results.

### Please link to a screenshot of your app or your Stream Lineage

https://postimg.cc/sMSspkwy

### Which does your app use?

- [x] Streaming Agents: six agents chained through Kafka topics, with signed-in engineers between triage and
  execution. `quality_investigator_agent_v2` opens a quality case on the first anomaly of an episode.
  `critical_case_drafter_v2` and `critical_case_critic_v2` give a second opinion on a CRITICAL case in the reflection
  pattern (draft, critique, final). `containment_planner_agent_v2` plans the containment after the final approval.
  `parts_reorder_agent_v2` (from PartsCast) decides on a reorder after a parts reservation. `supplier_8d_agent_v2`
  drafts the 8D report for the supplier of a failing part. Each agent chooses its own context from a catalog of
  Lightning Tables and answers with one JSON line. All run with `AI_RUN_AGENT` in continuous Flink jobs, on Claude
  Sonnet 4.6 hosted in Confluent, and log every step to the `agent_trace_log` system table.
- [x] Lightning Tables: 20 topics are Lightning Tables. The agents query them through the Real-Time Context Engine
  (MCP tools `getMetadata` and `queryData`). The FastAPI backend reads the current state for the UI through the
  Lightning Tables SQL API.

### Which Confluent connector(s) are you using?

- **HTTP Sink V2** (fully managed): sends every record of `containment_actions`, `case_outcomes`,
  `supplier_8d_reports`, and `agent_alerts` as JSON to a downstream webhook, a stand-in for the OTA backend, the dealer
  network, and supplier quality. Every request carries an `Idempotency-Key` header with the record key. Failed
  deliveries go to an error topic, successful ones leave a receipt, and records that cannot be converted go to a dead
  letter queue. The deploy creates the connector through the Confluent Cloud Connect REST API.
- Flink reads and writes the Kafka topics through the built-in Flink connector of Confluent Cloud. The simulator and
  the FastAPI backend use the Confluent Kafka Python client with the Avro serializers of Schema Registry.

### Paste here your Flink stream processing query

All Flink SQL is in [`flink/`](flink/). `uv run qewa-deploy` runs the files in numerical order, with the Lightning
Tables step between the `0*` files (tables, model, tool, agents) and the job files (`1*` and `2*`).

#### `flink/01-source-tables.sql`

```sql
-- Source tables. The fleet simulator (qewa/fleet_simulator.py) writes these topics with the Avro schemas that
-- these statements register, and Lightning Tables serve them to the agents (through RTCE) and the app.
-- Upsert tables keep one row per key in Kafka, but Lightning Tables return every version of a row, so each one
-- carries an as-of time that readers order by to take the newest row per key.

-- Fault events carry the configuration of the vehicle, not a cohort label: Flink derives the cohort below.
CREATE TABLE IF NOT EXISTS vehicle_fault_events (
  event_id STRING NOT NULL,
  vin STRING NOT NULL,
  powertrain STRING NOT NULL,
  vehicle_model STRING NOT NULL,
  component STRING NOT NULL,
  component_code STRING NOT NULL,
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

-- Connected vehicles online per cohort and minute, from the telematics backend: the denominator of the fault rate.
CREATE TABLE IF NOT EXISTS fleet_exposure (
  `key` STRING NOT NULL,
  cohort_id STRING NOT NULL,
  vehicles_online INT NOT NULL,
  event_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- The cohort of a fault is the configuration item that drives the failing component: the software version for the
-- battery management system, the cell batch for the high-voltage battery, and the supplier lot for parts.
CREATE VIEW IF NOT EXISTS fault_events_by_cohort AS
SELECT
  CONCAT(powertrain, '-', component_code, '-', REGEXP_REPLACE(
    CASE component_code
      WHEN 'BMS' THEN CONCAT('SW', COALESCE(software_version, ''))
      WHEN 'HVB' THEN COALESCE(battery_batch, '')
      ELSE COALESCE(supplier_lot, '')
    END, '[^A-Za-z0-9]', '')) AS cohort_id,
  vin,
  market,
  fault_code,
  event_time
FROM vehicle_fault_events;

CREATE TABLE IF NOT EXISTS fleet_cohorts (
  `key` STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING NOT NULL,
  vehicle_model STRING NOT NULL,
  component STRING NOT NULL,
  component_code STRING NOT NULL,
  config_item STRING NOT NULL,
  config_value STRING NOT NULL,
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
-- flink/15-reserve-parts-for-cases.sql, so the demand forecast sees both.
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
-- The agent tables are append-only: AI_RUN_AGENT reads only append-only input, and every row is an audit record of
-- one decision. cohort_health uses read-uncommitted so detection does not wait for the transaction commit. The
-- tables that trigger actions (decisions, plans) are read committed, so a restart cannot duplicate an action.

CREATE TABLE IF NOT EXISTS cohort_health (
  cohort_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  fault_count INT,
  vehicles_reporting INT,
  vehicles_online INT,
  fault_rate_per_1000 DOUBLE,
  expected_rate_per_1000 DOUBLE,
  upper_bound_per_1000 DOUBLE,
  is_anomaly BOOLEAN NOT NULL,
  WATERMARK FOR window_end AS window_end
) DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'value.format' = 'avro-registry',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);

-- Vehicles that reported faults in the last 10 minutes per cohort and market (market ALL is the cohort total).
-- Flink counts, so the agents do not have to count rows.
CREATE TABLE IF NOT EXISTS cohort_market_health (
  cohort_id STRING NOT NULL,
  market STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  faults INT,
  vehicles_reporting INT
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS quality_cases (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING,
  episode_start TIMESTAMP_LTZ(3),
  anomaly_window_end TIMESTAMP_LTZ(3),
  fault_count INT,
  vehicles_online INT,
  fault_rate_per_1000 DOUBLE,
  expected_rate_per_1000 DOUBLE,
  upper_bound_per_1000 DOUBLE,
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

-- Second opinion on CRITICAL cases by the reflection agent (drafter and critic).
CREATE TABLE IF NOT EXISTS case_reviews (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  reviewed_severity STRING,
  reviewed_action STRING,
  reviewed_affected_vehicles INT,
  reviewed_root_cause STRING,
  review_rationale STRING,
  review_changes STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  reviewed_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Written by the app (qewa/api.py) for signed-in engineers. A CRITICAL case needs two engineers: the first writes
-- FIRST_APPROVAL, the second APPROVED. The row keeps what the engineers saw, as an audit record and as guardrail limits.
CREATE TABLE IF NOT EXISTS case_decisions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  severity STRING,
  decision STRING NOT NULL,
  approved_action STRING NOT NULL,
  engineer STRING NOT NULL,
  engineer_id STRING NOT NULL,
  approvers STRING,
  engineer_note STRING,
  ota_campaign_id STRING,
  repair_part_id STRING,
  stock_on_hand INT,
  affected_vehicles INT,
  baseline_upper_per_1000 DOUBLE,
  peak_rate_per_1000 DOUBLE,
  decided_at TIMESTAMP_LTZ(3) NOT NULL
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- planned_at is an event-time attribute, so flink/18-verify-containment.sql can join the plan with the fault rate
-- of the cohort a few minutes later. The record key is the idempotency key that the HTTP Sink V2 connector sends.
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
  baseline_upper_per_1000 DOUBLE,
  peak_rate_per_1000 DOUBLE,
  planned_at TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR planned_at AS planned_at - INTERVAL '5' SECOND
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Effectiveness check: EFFECTIVE when the fault rate is back under the pre-incident upper bound, else ESCALATED.
CREATE TABLE IF NOT EXISTS case_outcomes (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  containment_action STRING,
  outcome STRING NOT NULL,
  peak_rate_per_1000 DOUBLE,
  baseline_upper_per_1000 DOUBLE,
  rate_after_per_1000 DOUBLE,
  reduction_pct DOUBLE,
  observed_minute_end TIMESTAMP_LTZ(3),
  checked_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS supplier_8d_reports (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  supplier_lot STRING,
  report_title STRING,
  problem_statement STRING,
  report_markdown STRING,
  decided_by STRING,
  agent_status STRING,
  drafted_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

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

-- System log table of the agent runtime (the schema is fixed by Confluent): every model message, tool call, tool
-- response, and error of every agent run, keyed by request_id (the case ID with a prefix per agent).
CREATE TABLE IF NOT EXISTS agent_trace_log (
  `agent_name` STRING NOT NULL,
  `job_id` STRING NOT NULL,
  `request_id` STRING NOT NULL,
  `statement_name` STRING NOT NULL,
  `iteration` INT NOT NULL,
  `type` STRING NOT NULL,
  `data` STRING NOT NULL,
  `metrics` STRING
) WITH ('value.format' = 'avro-registry');

-- One alert per agent run that fell back to a deterministic rule, and the running fallback rate per agent.
CREATE TABLE IF NOT EXISTS agent_alerts (
  `key` STRING NOT NULL,
  agent_name STRING NOT NULL,
  case_id STRING NOT NULL,
  agent_status STRING,
  detail STRING,
  alerted_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS agent_health (
  `key` STRING NOT NULL,
  agent_name STRING NOT NULL,
  runs BIGINT,
  fallbacks BIGINT,
  fallback_pct DOUBLE,
  last_decision_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- The lifecycle of every case in one row, joined in Flink: open, reviewed, approved, contained, effective or escalated.
CREATE TABLE IF NOT EXISTS case_status (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING,
  powertrain STRING,
  severity STRING,
  proposed_action STRING,
  triage_decided_by STRING,
  reviewed_severity STRING,
  reviewed_action STRING,
  first_approver STRING,
  approved_by STRING,
  rejected_by STRING,
  containment_action STRING,
  parts_reserved INT,
  plan_decided_by STRING,
  outcome STRING,
  rate_after_per_1000 DOUBLE,
  reorder_decision STRING,
  order_quantity INT,
  supplier_8d_title STRING,
  status STRING,
  opened_at TIMESTAMP_LTZ(3),
  reviewed_at TIMESTAMP_LTZ(3),
  decided_at TIMESTAMP_LTZ(3),
  planned_at TIMESTAMP_LTZ(3),
  checked_at TIMESTAMP_LTZ(3),
  updated_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
```

#### `flink/03-model-and-tool.sql`

```sql
-- Claude hosted in Confluent (Managed Model Inference): no provider account, key, or connection to manage.
-- 4096 output tokens: room for an 8D draft. The prompts ask for short answers, so most runs use far fewer.
CREATE MODEL IF NOT EXISTS qewa_reasoning_model
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.input_format' = 'confluent-chat',
  'confluent.params.max_tokens' = '4096'
);

-- The live context of every agent: the Real-Time Context Engine MCP server, which queries Lightning Tables.
-- `uv run qewa-deploy` creates `rtce-connection` through the Flink REST API (streamable HTTP, Global API key),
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
-- The Streaming Agents (version 2). Each agent gets a catalog of the Lightning Tables it may read through the
-- Real-Time Context Engine and decides itself which context to fetch. Each answer ends with one JSON line that the
-- Flink job parses with JSON_VALUE and checks against allowlists and limits, with a deterministic rule as fallback.
-- Flink computes every count and rate (cohort_health, cohort_market_health), so the agents judge and do not count.
-- handle_exception = continue: a failed run returns status FAILURE instead of stopping the job.
-- max_consecutive_failures = 3: a single failed tool or model step is retried instead of ending the run.
-- Versioning: a running job keeps the agent definition it started with. To change a prompt, create the agent under a
-- new version suffix (_v3), point the jobs to it, and bump `-- version:` in their files: the deploy then replaces
-- each job and starts the new one from the latest offset, so no event is processed twice.

-- 1. Triage: a cohort shows an anomaly. Investigate, open a quality case, and propose one containment action.
CREATE AGENT IF NOT EXISTS quality_investigator_agent_v2
USING MODEL qewa_reasoning_model
USING PROMPT 'You are the field quality investigator of a car maker. A fleet cohort (vehicles that share a powertrain,
a component, and one configuration item: a software version, a battery cell batch, or a supplier lot) reports a fault
rate per 1,000 online vehicles far above its own baseline. Investigate, decide how serious it is, and propose one
containment action. A quality engineer approves or rejects your proposal.

You decide which live context you need. Use the queryData tool (arguments: topic_name, query, max_result_rows) on
these Lightning Tables. Lightning SQL supports SELECT columns FROM `table` WHERE ... ORDER BY ... LIMIT n with n at
most 50, and nothing else: no GROUP BY, COUNT, SUM, AVG, JOIN, or subqueries. Do not call getMetadata. Upsert tables
return several versions per key: order by the as-of column, newest first, and use the newest row per key.
- fleet_cohorts (upsert, as_of): cohort_id, powertrain, vehicle_model, component, component_code, config_item,
  config_value, cohort_attribute, vehicles_in_field, markets, repair_part_id
- cohort_health (one row per cohort and minute): cohort_id, window_start, fault_count, vehicles_online,
  fault_rate_per_1000, expected_rate_per_1000, upper_bound_per_1000, is_anomaly
- cohort_market_health (sliding 10-minute windows): cohort_id, market, window_end, faults, vehicles_reporting.
  Market ALL is the cohort total. Flink counted these, so use them instead of counting rows yourself.
- vehicle_fault_events: vin, powertrain, component_code, fault_code, fault_description, software_version,
  battery_batch, supplier_lot, market, odometer_km, event_time. It has no cohort_id: filter with the component code
  and the configuration of the cohort, for example WHERE component_code = ''BMS'' AND software_version = ''24.3.1''.
- ota_campaigns (upsert, as_of): campaign_id, cohort_id, software_version, wave, campaign_status, vehicles_targeted,
  vehicles_updated

The abnormal minute is the newest closed minute of the cohort: later minutes do not exist yet, and older minutes
are the baseline. Faults that concentrate on one fault code or that repeat on the same vehicles point to a defect.

Investigate like an engineer, with at most 6 queries. Compare the cohort with sibling cohorts of the same component
(same component_code, another configuration value) to check whether the problem belongs to this configuration. Look
at the fault codes and the markets. Check the OTA campaigns when the configuration item is a software version.

Containment, choose one:
- OTA_HOLD: the faults belong to a software version that an OTA campaign with campaign_status ROLLING_OUT installs.
- CHARGE_LIMIT_ADVISORY: a high-voltage battery thermal or cell fault with a possible fire risk.
- WORKSHOP_CAMPAIGN: a hardware fault, for example a pump, an inverter, or wiring, that a workshop must repair.
- MONITOR: the evidence is weak: sibling cohorts show the same rise (a fleet-wide effect, not a defect of this
  cohort), or the fault codes and vehicles look like the normal background of the cohort.
Severity: CRITICAL for a possible fire or a loss of drive power, HIGH for a fault that strands customers or stops
charging, MEDIUM or LOW otherwise.

Write a short analysis: at most 150 words, no tables. End with one line that holds only this JSON object, on one
line, numbers as JSON numbers:
{"severity": "CRITICAL|HIGH|MEDIUM|LOW", "containment": "OTA_HOLD|CHARGE_LIMIT_ADVISORY|WORKSHOP_CAMPAIGN|MONITOR", "affected_vehicles": <vehicles_in_field of the cohort>, "root_cause": "<one sentence>", "rationale": "<one or two sentences that cite the numbers you used>"}'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '14',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);

-- 2. Second opinion on CRITICAL cases, in the reflection pattern: the drafter re-checks the evidence and writes the
--    proposal, the critic checks it against safety rules, and the drafter writes the final version with the critic
--    feedback (flink/13-review-critical-cases.sql runs the three steps). The native REFLECTION agent type is
--    documented, but AI_RUN_AGENT answered "Unsupported agent type: reflection" in this region, so the job chains
--    the two standard agents itself, which also keeps the critic verdict for the audit.
CREATE AGENT IF NOT EXISTS critical_case_drafter_v2
USING MODEL qewa_reasoning_model
USING PROMPT 'You are a senior vehicle quality engineer. You give a second opinion on a CRITICAL field quality case
before two engineers approve containment. Re-check the evidence and confirm or correct the severity, the containment
action, the affected vehicles, and the root cause.

Use the queryData tool (arguments: topic_name, query, max_result_rows) on these Lightning Tables, at most 5 queries.
Lightning SQL supports SELECT columns FROM `table` WHERE ... ORDER BY ... LIMIT n (n at most 50) and nothing else.
Do not call getMetadata. Upsert tables return several versions per key: use the newest row per key.
- fleet_cohorts (upsert, as_of): cohort_id, powertrain, component, component_code, config_item, config_value,
  vehicles_in_field, markets, repair_part_id
- cohort_health: cohort_id, window_start, fault_count, vehicles_online, fault_rate_per_1000, expected_rate_per_1000,
  upper_bound_per_1000, is_anomaly
- cohort_market_health: cohort_id, market, window_end, faults, vehicles_reporting (market ALL is the total)
- vehicle_fault_events: vin, component_code, fault_code, fault_description, software_version, battery_batch,
  supplier_lot, market, event_time (filter by component_code and the configuration value of the cohort)

Allowed containment: OTA_HOLD, CHARGE_LIMIT_ADVISORY, WORKSHOP_CAMPAIGN, MONITOR. Allowed severity: CRITICAL, HIGH,
MEDIUM, LOW. Write at most 150 words, no tables. End with one line that holds only this JSON object, on one line,
numbers as JSON numbers:
{"severity": "...", "containment": "...", "affected_vehicles": <integer>, "root_cause": "<one sentence>", "rationale": "<one or two sentences with the numbers you used>", "changes": "<what you changed in the original proposal, or none>"}'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '12',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);

CREATE AGENT IF NOT EXISTS critical_case_critic_v2
USING MODEL qewa_reasoning_model
USING PROMPT 'You review a second-opinion proposal for a CRITICAL vehicle quality case. Approve it only when all of
these hold. 1: the draft ends with one JSON line with severity, containment, affected_vehicles, root_cause,
rationale, and changes. 2: severity is CRITICAL, HIGH, MEDIUM, or LOW and containment is OTA_HOLD,
CHARGE_LIMIT_ADVISORY, WORKSHOP_CAMPAIGN, or MONITOR. 3: a possible fire or a loss of drive power keeps severity
CRITICAL and never uses MONITOR. 4: a high-voltage battery thermal or cell fault uses CHARGE_LIMIT_ADVISORY or a
stronger containment. 5: the rationale cites numbers from the task or the evidence, such as the fault rate per 1,000
vehicles and the upper bound, and invents nothing. 6: affected_vehicles is a positive integer.
Write at most 100 words. End with one line that holds only this JSON object, on one line:
{"verdict": "APPROVED|REQUIRED_CHANGES", "issues": "<the rules that fail, or none>", "suggestions": "<what to fix, or none>"}'
WITH (
  'handle_exception' = 'continue'
);

-- 3. Execution plan: engineers approved a case. Size the parts reservation, choose workshop markets and slots, and
--    write the message to vehicle owners.
CREATE AGENT IF NOT EXISTS containment_planner_agent_v2
USING MODEL qewa_reasoning_model
USING PROMPT 'You are the containment planner of a car maker. Quality engineers approved the containment action in the
task for a fleet cohort. Plan how to carry it out. You only plan: never claim that anything was done, sent,
reserved, or booked.

You decide which live context you need. Use the queryData tool (arguments: topic_name, query, max_result_rows) on
these Lightning Tables, at most 5 queries. Lightning SQL supports SELECT columns FROM `table` WHERE ... ORDER BY ...
LIMIT n (n at most 50) and nothing else. Do not call getMetadata. Upsert tables return several versions per key:
order by the as-of column, newest first, and use the newest row per key.
- cohort_market_health: cohort_id, market, window_end, faults, vehicles_reporting. Sliding 10-minute windows that
  Flink counted. In the newest window, market ALL gives the vehicles that reported the fault, and each market row
  gives that market. Use these numbers, do not count rows yourself.
- inventory (upsert, updated_at): part_id, part_name, on_hand
- suppliers (upsert, updated_at): part_id, lead_time_days, min_order_qty
- workshop_capacity (upsert, as_of): market, market_name, free_slots_next_7_days

Rules for the approved action:
- OTA_HOLD or MONITOR: parts 0, slots 0, markets NONE. For OTA_HOLD the message says that the software update is
  paused and that owners do not need to do anything.
- CHARGE_LIMIT_ADVISORY or WORKSHOP_CAMPAIGN: reserve parts for the vehicles that reported the fault in the newest
  window plus a 20 percent safety margin, rounded up, never more than on_hand. Book workshop slots in the markets
  where vehicles report, most vehicles first, never more than the free slots of a market; slots is the total.
  If the stock does not cover the need, say so in the rationale. The advisory message asks owners to limit
  charging to 80 percent and to book a free battery check. The campaign message invites owners to a free repair.

Write at most 120 words, no tables. End with one line that holds only this JSON object, on one line, numbers as
JSON numbers:
{"parts": <integer>, "slots": <integer>, "markets": "<comma separated market codes or NONE>", "owner_message": "<one sentence for vehicle owners>", "rationale": "<one or two sentences with the numbers you used>"}'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '12',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);

-- 4. PartsCast continuity: a reservation lowered the free stock of a spare part. Reorder from the supplier?
CREATE AGENT IF NOT EXISTS parts_reorder_agent_v2
USING MODEL qewa_reasoning_model
USING PROMPT 'You are the spare-parts planner of a car maker. A quality case just reserved spare parts for a field fix,
so the free stock of the part dropped. Decide whether to reorder from the supplier.

Use the queryData tool (arguments: topic_name, query, max_result_rows) on these Lightning Tables, at most 4 queries.
Lightning SQL supports SELECT columns FROM `table` WHERE ... ORDER BY ... LIMIT n (n at most 50) and nothing else.
Do not call getMetadata.
- demand_forecast: part_id, window_start, demand_quantity, forecast_mean, forecast_upper. forecast_mean is the
  expected workshop demand per one-minute window and forecast_upper its upper bound. One window stands for one day.
- suppliers (upsert, updated_at): part_id, lead_time_days, min_order_qty, unit_price_eur

stock_after_reservation in the task is the free stock after the reservation. The lead-time demand is lead_time_days
multiplied by forecast_upper of the newest forecast, or 0 without a forecast. Recommend REORDER when
stock_after_reservation is lower than the lead-time demand plus one min_order_qty, otherwise MONITOR. order_qty is
the smallest multiple of min_order_qty that lifts stock_after_reservation above that level, and 0 for MONITOR.

Write at most 100 words. End with one line that holds only this JSON object, on one line, numbers as JSON numbers:
{"decision": "REORDER|MONITOR", "order_qty": <integer>, "rationale": "<one or two sentences with the numbers you used>"}'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '8',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);

-- 5. Supplier quality: a workshop campaign for a supplier part starts an 8D report draft for the supplier.
CREATE AGENT IF NOT EXISTS supplier_8d_agent_v2
USING MODEL qewa_reasoning_model
USING PROMPT 'You are a supplier quality engineer of a car maker. A workshop campaign was approved for a part from one
supplier lot. Draft an 8D problem-solving report for the supplier, in markdown, with the sections D1 to D8.

Use the queryData tool (arguments: topic_name, query, max_result_rows) on these Lightning Tables, at most 5 queries.
Lightning SQL supports SELECT columns FROM `table` WHERE ... ORDER BY ... LIMIT n (n at most 50) and nothing else.
Do not call getMetadata.
- quality_cases: case_id, cohort_id, fault_rate_per_1000, upper_bound_per_1000, suspected_root_cause, rationale
- cohort_health: cohort_id, window_start, fault_count, fault_rate_per_1000, upper_bound_per_1000, is_anomaly
- cohort_market_health: cohort_id, market, window_end, faults, vehicles_reporting (market ALL is the total)
- vehicle_fault_events: vin, component_code, fault_code, fault_description, software_version, supplier_lot, market,
  odometer_km, event_time (filter by component_code and supplier_lot)

D1 lists roles, not names. D2 describes the problem with numbers from the data: fault rate per 1,000 vehicles
against the upper bound, fault codes, markets, and vehicles reporting. D3 is the interim containment in the task.
D4 lists root-cause hypotheses for the supplier to verify, and never claims a confirmed root cause. D5 and D6
propose permanent corrective actions and how to validate them. D7 prevents recurrence. D8 states the closure
criteria. Never invent numbers.

Keep the draft short: at most 450 words, bullet points, no tables. Start the draft with the line
"# 8D report: <short title>". End with one line that holds only this JSON object, on one line:
{"supplier_lot": "<lot>", "report_title": "<short title>", "problem_statement": "<one sentence>"}'
USING TOOLS fleet_live_context
WITH (
  'max_iterations' = '10',
  'max_consecutive_failures' = '3',
  'handle_exception' = 'continue'
);
```

#### `flink/10-detect-cohort-anomalies.sql`

```sql
-- version: 3
-- Fleet health: faults and connected vehicles per cohort and minute give a fault rate per 1,000 online vehicles, so a
-- growing cohort (an OTA rollout adds vehicles every minute) does not look like a problem. ML_DETECT_ANOMALIES (ARIMA,
-- built into Flink) learns the rate of each cohort and flags a minute above the 99.99% prediction interval.
-- Guardrails instead of a fixed count: the model must have seen at least 20 minutes of the cohort (warm-up), and the
-- rate must be at least twice the expected rate and twice the mean rate of the cohort so far (effect size).
-- Never mark a source idle: the union below must wait for both the faults and the vehicles online. With the default
-- idle timeout, a test run lost the faults of the 30-minute history that the simulator writes in one burst: the
-- history minutes had their vehicles online but no faults.
SET 'sql.tables.scan.idle-timeout' = '0s';

INSERT INTO cohort_health
WITH observations AS (
  SELECT cohort_id, vin, 1 AS is_fault, CAST(NULL AS INT) AS vehicles_online, event_time
  FROM fault_events_by_cohort
  UNION ALL
  SELECT cohort_id, CAST(NULL AS STRING) AS vin, 0 AS is_fault, vehicles_online, event_time
  FROM fleet_exposure
),
per_minute AS (
  SELECT
    cohort_id,
    window_start,
    window_end,
    window_time,
    CAST(SUM(is_fault) AS INT) AS fault_count,
    CAST(COUNT(DISTINCT vin) AS INT) AS vehicles_reporting,
    MAX(vehicles_online) AS vehicles_online
  FROM TABLE(TUMBLE(TABLE observations, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY cohort_id, window_start, window_end, window_time
),
rated AS (
  SELECT *, CAST(fault_count AS DOUBLE) * 1000.0 / vehicles_online AS fault_rate_per_1000
  FROM per_minute
  WHERE vehicles_online > 0
),
scored AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      fault_rate_per_1000,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 60,
        'confidencePercentage' VALUE 99.99,
        'enableStl' VALUE FALSE
      )
    ) OVER w AS detection,
    COUNT(*) OVER w AS minutes_observed,
    AVG(fault_rate_per_1000) OVER w AS mean_rate_per_1000
  FROM rated
  WINDOW w AS (PARTITION BY cohort_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
SELECT
  cohort_id,
  window_start,
  window_end,
  fault_count,
  vehicles_reporting,
  vehicles_online,
  ROUND(fault_rate_per_1000, 3) AS fault_rate_per_1000,
  ROUND(detection.forecast_value, 3) AS expected_rate_per_1000,
  ROUND(detection.upper_bound, 3) AS upper_bound_per_1000,
  COALESCE(detection.is_anomaly AND detection.actual_value > detection.upper_bound
           AND detection.actual_value >= 2 * detection.forecast_value
           AND detection.actual_value >= 2 * mean_rate_per_1000
           AND minutes_observed >= 20, FALSE) AS is_anomaly
FROM scored;
```

#### `flink/11-measure-market-exposure.sql`

```sql
-- version: 2
-- Vehicles that reported faults in the last 10 minutes, per cohort and market, and per cohort (market ALL), every
-- minute. The agents read these counts instead of counting rows themselves.
INSERT INTO cohort_market_health
SELECT
  COALESCE(cohort_id, 'unknown') AS cohort_id,
  COALESCE(market, 'ALL') AS market,
  window_start,
  window_end,
  CAST(COUNT(*) AS INT) AS faults,
  CAST(COUNT(DISTINCT vin) AS INT) AS vehicles_reporting
FROM TABLE(HOP(TABLE fault_events_by_cohort, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '10' MINUTE))
GROUP BY window_start, window_end, GROUPING SETS ((cohort_id, market), (cohort_id));
```

#### `flink/12-open-quality-cases.sql`

```sql
-- version: 2
-- Triage. A case opens on the first anomaly of an episode: an anomaly of a cohort with no other anomaly in the 20
-- minutes before it. The same cohort opens a new case when the problem comes back later, and the case ID carries the
-- start of the episode. The OVER window output is append-only, which AI_RUN_AGENT needs.
-- The quality investigator agent chooses its own context through the Real-Time Context Engine and answers with one
-- JSON line. Guardrails: allowlisted severity and containment, a plausible vehicle count, a successful run.
-- Otherwise a deterministic rule decides, and decided_by says RULE_FALLBACK. Agent traces go to agent_trace_log.
INSERT INTO quality_cases
WITH scored AS (
  SELECT
    *,
    SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) OVER (
      PARTITION BY cohort_id
      ORDER BY window_end
      RANGE BETWEEN INTERVAL '20' MINUTE PRECEDING AND CURRENT ROW
    ) AS anomalies_last_20_minutes
  FROM cohort_health
),
episode_starts AS (
  SELECT
    cohort_id,
    window_start,
    CAST(window_end AS TIMESTAMP_LTZ(3)) AS window_end,
    fault_count,
    vehicles_online,
    fault_rate_per_1000,
    expected_rate_per_1000,
    upper_bound_per_1000,
    CONCAT('QC-', cohort_id, '-', DATE_FORMAT(CAST(window_start AS TIMESTAMP(3)), 'MMdd-HHmm')) AS case_id
  FROM scored
  WHERE is_anomaly AND anomalies_last_20_minutes = 1
),
investigated AS (
  SELECT e.*, r.agent_status, r.response
  FROM episode_starts e,
  LATERAL TABLE(AI_RUN_AGENT(
    'quality_investigator_agent_v2',
    CONCAT(
      'case_id=', e.case_id,
      '; cohort_id=', e.cohort_id,
      '; anomaly minute (UTC)=', DATE_FORMAT(CAST(e.window_start AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm'),
      '; faults in that minute=', COALESCE(CAST(e.fault_count AS STRING), 'unknown'),
      '; vehicles online=', COALESCE(CAST(e.vehicles_online AS STRING), 'unknown'),
      '; fault rate per 1,000 vehicles=', COALESCE(CAST(e.fault_rate_per_1000 AS STRING), 'unknown'),
      '; expected rate=', COALESCE(CAST(e.expected_rate_per_1000 AS STRING), 'unknown'),
      '; upper bound=', COALESCE(CAST(e.upper_bound_per_1000 AS STRING), 'unknown'),
      '; times the expected rate=',
      COALESCE(CAST(ROUND(e.fault_rate_per_1000 / NULLIF(e.expected_rate_per_1000, 0), 1) AS STRING), 'unknown')
    ),
    e.case_id,
    'agent_trace_log'
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.severity') AS agent_severity,
    JSON_VALUE(answer, '$.containment') AS agent_action,
    JSON_VALUE(answer, '$.affected_vehicles' RETURNING INT) AS agent_affected,
    JSON_VALUE(answer, '$.root_cause') AS agent_root_cause,
    JSON_VALUE(answer, '$.rationale') AS agent_rationale
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM investigated)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS'
             AND agent_severity IN ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW')
             AND agent_action IN ('OTA_HOLD', 'CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN', 'MONITOR')
             AND agent_affected BETWEEN 1 AND 1000000
             AND CHAR_LENGTH(agent_rationale) > 0, FALSE) AS agent_ok,
    SPLIT_INDEX(cohort_id, '-', 1) AS component_code
  FROM parsed
)
SELECT
  case_id AS `key`,
  case_id,
  cohort_id,
  SPLIT_INDEX(cohort_id, '-', 0) AS powertrain,
  window_start AS episode_start,
  window_end AS anomaly_window_end,
  fault_count,
  vehicles_online,
  fault_rate_per_1000,
  expected_rate_per_1000,
  upper_bound_per_1000,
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

#### `flink/13-review-critical-cases.sql`

```sql
-- version: 2
-- Second opinion for CRITICAL cases in the reflection pattern, as three agent steps in one job:
--   1. the drafter re-checks the evidence and writes a proposal,
--   2. the critic checks the draft against safety rules and answers APPROVED or REQUIRED_CHANGES with the issues,
--   3. the drafter writes the final proposal with the critic feedback (unchanged when the critic approved).
-- Engineers see the final proposal and the critic verdict before they approve. If the review fails, the original
-- proposal stays and decided_by says RULE_FALLBACK.
INSERT INTO case_reviews
WITH critical AS (
  SELECT
    case_id,
    cohort_id,
    severity,
    proposed_action,
    affected_vehicles,
    CONCAT(
      'Second opinion for case ', case_id, ' on cohort ', cohort_id,
      '. Original proposal: severity=', COALESCE(severity, 'unknown'),
      '; containment=', COALESCE(proposed_action, 'unknown'),
      '; affected_vehicles=', COALESCE(CAST(affected_vehicles AS STRING), 'unknown'),
      '; root cause=', COALESCE(suspected_root_cause, 'unknown'),
      '; rationale=', COALESCE(rationale, 'none'),
      '. Anomaly: fault rate per 1,000 vehicles=', COALESCE(CAST(fault_rate_per_1000 AS STRING), 'unknown'),
      ', expected=', COALESCE(CAST(expected_rate_per_1000 AS STRING), 'unknown'),
      ', upper bound=', COALESCE(CAST(upper_bound_per_1000 AS STRING), 'unknown'),
      ', vehicles online=', COALESCE(CAST(vehicles_online AS STRING), 'unknown'), '.'
    ) AS task
  FROM quality_cases
  WHERE severity = 'CRITICAL'
),
drafted AS (
  SELECT c.*, d.agent_status AS draft_status, d.response AS draft
  FROM critical c,
  LATERAL TABLE(AI_RUN_AGENT('critical_case_drafter_v2', c.task, CONCAT('REVIEW-', c.case_id), 'agent_trace_log'))
    AS d(agent_status, response)
),
criticized AS (
  SELECT d.*, k.agent_status AS critic_status, k.response AS critique
  FROM drafted d,
  LATERAL TABLE(AI_RUN_AGENT(
    'critical_case_critic_v2',
    CONCAT('Task given to the drafter: ', d.task, ' Draft to review: ', COALESCE(d.draft, 'no draft')),
    CONCAT('CRITIC-', d.case_id),
    'agent_trace_log'
  )) AS k(agent_status, response)
),
judged AS (
  SELECT
    *,
    COALESCE(JSON_VALUE(critique_json, '$.verdict'), 'NO_VERDICT') AS critic_verdict,
    COALESCE(JSON_VALUE(critique_json, '$.issues'), 'none') AS critic_issues,
    COALESCE(JSON_VALUE(critique_json, '$.suggestions'), 'none') AS critic_suggestions
  FROM (SELECT *, REGEXP_EXTRACT(critique, '(\{"[^\n]*\})[^{]*$', 1) AS critique_json FROM criticized)
),
finalized AS (
  SELECT j.*, f.agent_status, f.response
  FROM judged j,
  LATERAL TABLE(AI_RUN_AGENT(
    'critical_case_drafter_v2',
    CONCAT(j.task, ' Your previous draft: ', COALESCE(j.draft, 'none'),
           ' Critic verdict: ', j.critic_verdict, '. Issues: ', j.critic_issues,
           '. Suggestions: ', j.critic_suggestions,
           '. Write the final proposal. If the critic approved, keep your draft unchanged.'),
    CONCAT('FINAL-', j.case_id),
    'agent_trace_log'
  )) AS f(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.severity') AS review_severity,
    JSON_VALUE(answer, '$.containment') AS review_action,
    JSON_VALUE(answer, '$.affected_vehicles' RETURNING INT) AS review_affected,
    JSON_VALUE(answer, '$.root_cause') AS review_root_cause,
    JSON_VALUE(answer, '$.rationale') AS review_rationale,
    JSON_VALUE(answer, '$.changes') AS review_changes
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM finalized)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS'
             AND review_severity IN ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW')
             AND review_action IN ('OTA_HOLD', 'CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN', 'MONITOR')
             AND review_affected BETWEEN 1 AND 1000000
             AND CHAR_LENGTH(review_rationale) > 0, FALSE) AS agent_ok
  FROM parsed
)
SELECT
  CONCAT('RV-', case_id) AS `key`,
  case_id,
  cohort_id,
  CASE WHEN agent_ok THEN review_severity ELSE severity END AS reviewed_severity,
  CASE WHEN agent_ok THEN review_action ELSE proposed_action END AS reviewed_action,
  CASE WHEN agent_ok THEN review_affected ELSE affected_vehicles END AS reviewed_affected_vehicles,
  CASE WHEN agent_ok THEN review_root_cause END AS reviewed_root_cause,
  CASE WHEN agent_ok THEN review_rationale
       ELSE CONCAT('The review agents gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the original proposal stands.') END AS review_rationale,
  CONCAT('Critic verdict: ', critic_verdict, '. Issues: ', critic_issues, '. Changes: ',
         CASE WHEN agent_ok THEN COALESCE(review_changes, 'none') ELSE 'review failed, original proposal kept' END)
    AS review_changes,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  CURRENT_TIMESTAMP AS reviewed_at
FROM checked;
```

#### `flink/14-plan-containment.sql`

```sql
-- version: 2
-- Execution plan. Only final decisions count (APPROVED or REJECTED; FIRST_APPROVAL of a CRITICAL case waits for the
-- second engineer), and only the first final decision per case, so a second click cannot start a second plan.
-- The containment planner agent reads stock, supplier terms, workshop capacity, and the vehicles reporting per market
-- (counted by Flink in cohort_market_health) through the Real-Time Context Engine.
-- Guardrails: the action is the one the engineers approved, never the agent's. The OTA campaign is the one the
-- engineers saw. Parts are never more than the stock the engineers saw nor 500. Slots are never more than 2000.
-- A failed or invalid answer falls back to a rule: reserve parts for 2% of the affected vehicles, within stock.
INSERT INTO containment_actions
WITH final_decisions AS (
  SELECT
    case_id,
    MIN(decided_at) AS decided_at,
    MAX(cohort_id) AS cohort_id,
    MAX(decision) AS decision,
    MAX(approved_action) AS approved_action,
    MAX(COALESCE(approvers, engineer)) AS approvers,
    MAX(ota_campaign_id) AS ota_campaign_id,
    MAX(repair_part_id) AS repair_part_id,
    MAX(stock_on_hand) AS stock_on_hand,
    MAX(affected_vehicles) AS affected_vehicles,
    MAX(baseline_upper_per_1000) AS baseline_upper_per_1000,
    MAX(peak_rate_per_1000) AS peak_rate_per_1000
  FROM case_decisions
  WHERE decision IN ('APPROVED', 'REJECTED')
  GROUP BY case_id
),
new_decisions AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE final_decisions PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FINAL_DECISION']
  )
),
approved AS (
  SELECT case_id, decided_at, cohort_id, approved_action, approvers, ota_campaign_id, repair_part_id,
         stock_on_hand, affected_vehicles, baseline_upper_per_1000, peak_rate_per_1000
  FROM new_decisions
  WHERE decision = 'APPROVED'
),
planned AS (
  SELECT a.*, r.agent_status, r.response
  FROM approved a,
  LATERAL TABLE(AI_RUN_AGENT(
    'containment_planner_agent_v2',
    CONCAT(
      'case_id=', a.case_id,
      '; cohort_id=', a.cohort_id,
      '; approved action=', a.approved_action,
      '; approved by=', COALESCE(a.approvers, 'unknown'),
      '; affected vehicles=', COALESCE(CAST(a.affected_vehicles AS STRING), 'unknown'),
      '; repair part=', COALESCE(a.repair_part_id, 'NONE'),
      '; stock on hand that the engineers saw=', COALESCE(CAST(a.stock_on_hand AS STRING), 'unknown')
    ),
    CONCAT('PLAN-', a.case_id),
    'agent_trace_log'
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.parts' RETURNING INT) AS agent_parts,
    JSON_VALUE(answer, '$.slots' RETURNING INT) AS agent_slots,
    NULLIF(TRIM(JSON_VALUE(answer, '$.markets')), 'NONE') AS agent_markets,
    JSON_VALUE(answer, '$.owner_message') AS agent_message,
    JSON_VALUE(answer, '$.rationale') AS agent_rationale,
    CAST(CEIL(COALESCE(affected_vehicles, 0) * 0.02) AS INT) AS rule_parts,
    approved_action IN ('CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN') AS needs_workshop
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM planned)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_parts >= 0 AND agent_slots >= 0
             AND CHAR_LENGTH(agent_rationale) > 0, FALSE) AS agent_ok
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
  approvers AS approved_by,
  decided_at AS approved_at,
  baseline_upper_per_1000,
  peak_rate_per_1000,
  CURRENT_TIMESTAMP AS planned_at
FROM checked;
```

#### `flink/15-reserve-parts-for-cases.sql`

```sql
-- version: 2
-- PartsCast continuity, step 1: a containment plan that reserves spare parts is demand for those parts. Write it to
-- parts_usage, next to the daily workshop repairs, so the demand forecast includes quality campaigns.
-- Only the first plan per case counts, so a replayed plan cannot reserve the parts twice.
INSERT INTO parts_usage
WITH reservations AS (
  SELECT
    case_id,
    MAX(repair_part_id) AS part_id,
    MAX(parts_reserved) AS quantity,
    MAX(CAST(planned_at AS TIMESTAMP_LTZ(3))) AS planned_at
  FROM containment_actions
  WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL
  GROUP BY case_id
),
first_reservations AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE reservations PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_RESERVATION']
  )
)
SELECT
  COALESCE(part_id, 'unknown') AS part_id,
  'central-parts-warehouse' AS warehouse_id,
  COALESCE(quantity, 0) AS quantity,
  'QUALITY_CASE_RESERVATION' AS usage_type,
  case_id,
  COALESCE(planned_at, CURRENT_TIMESTAMP) AS event_time
FROM first_reservations;
```

#### `flink/16-forecast-parts-demand.sql`

```sql
-- version: 2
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

#### `flink/17-recommend-parts-reorder.sql`

```sql
-- version: 2
-- PartsCast continuity, step 3: the first reservation of each case runs the parts reorder agent (the PartsCast reorder
-- agent), which reads the demand forecast and the supplier terms through the Real-Time Context Engine.
-- Guardrails: decision REORDER or MONITOR and an order quantity up to 5000. Otherwise a rule decides: reorder the
-- reserved quantity when the free stock fell below the reservation itself.
INSERT INTO reorder_decisions
WITH reservations AS (
  SELECT
    case_id,
    MAX(repair_part_id) AS part_id,
    MAX(parts_reserved) AS parts_reserved,
    MAX(stock_on_hand) AS stock_on_hand
  FROM containment_actions
  WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL
  GROUP BY case_id
),
first_reservations AS (
  SELECT case_id, part_id, parts_reserved,
         GREATEST(COALESCE(stock_on_hand, 0) - parts_reserved, 0) AS stock_after_reservation
  FROM TO_CHANGELOG(
    input      => TABLE reservations PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_RESERVATION']
  )
),
recommended AS (
  SELECT s.*, r.agent_status, r.response
  FROM first_reservations s,
  LATERAL TABLE(AI_RUN_AGENT(
    'parts_reorder_agent_v2',
    CONCAT(
      'case_id=', s.case_id,
      '; part_id=', s.part_id,
      '; parts reserved=', CAST(s.parts_reserved AS STRING),
      '; stock_after_reservation=', CAST(s.stock_after_reservation AS STRING)
    ),
    CONCAT('REORDER-', s.case_id),
    'agent_trace_log'
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.decision') AS agent_decision,
    JSON_VALUE(answer, '$.order_qty' RETURNING INT) AS agent_quantity,
    JSON_VALUE(answer, '$.rationale') AS agent_rationale
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM recommended)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_decision IN ('REORDER', 'MONITOR')
             AND agent_quantity BETWEEN 0 AND 5000 AND CHAR_LENGTH(agent_rationale) > 0, FALSE) AS agent_ok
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

#### `flink/18-verify-containment.sql`

```sql
-- version: 2
-- Effectiveness check: compare the fault rate of the cohort 4 to 5 minutes after the containment plan with the upper
-- bound the cohort had before the incident. EFFECTIVE when the rate is back under it, else ESCALATED: for example an
-- OTA hold stops the rollout but does not repair the vehicles that already run the faulty software.
-- An interval join on event time: the plan (planned_at) with the cohort minute (window_end) inside the check window.
INSERT INTO case_outcomes
WITH checks AS (
  SELECT
    a.case_id,
    a.cohort_id,
    a.containment_action,
    a.peak_rate_per_1000,
    a.baseline_upper_per_1000,
    CAST(h.window_end AS TIMESTAMP_LTZ(3)) AS observed_minute_end,
    h.fault_rate_per_1000
  FROM containment_actions a, cohort_health h
  WHERE h.cohort_id = a.cohort_id
    AND h.window_end BETWEEN a.planned_at + INTERVAL '4' MINUTE AND a.planned_at + INTERVAL '5' MINUTE
)
SELECT
  CONCAT('OUT-', case_id) AS `key`,
  case_id,
  cohort_id,
  containment_action,
  CASE WHEN fault_rate_per_1000 <= baseline_upper_per_1000 THEN 'EFFECTIVE' ELSE 'ESCALATED' END AS outcome,
  peak_rate_per_1000,
  baseline_upper_per_1000,
  fault_rate_per_1000 AS rate_after_per_1000,
  ROUND(100.0 * (1 - fault_rate_per_1000 / NULLIF(peak_rate_per_1000, 0)), 1) AS reduction_pct,
  observed_minute_end,
  CURRENT_TIMESTAMP AS checked_at
FROM checks;
```

#### `flink/19-draft-supplier-8d.sql`

```sql
-- version: 2
-- Supplier quality: the first workshop-campaign plan of a case (a hardware part from one supplier lot) runs the 8D
-- agent, which drafts the 8D problem-solving report for the supplier from the live data. The draft is a proposal for
-- the supplier quality engineer; a failed run leaves a short rule-based stub instead.
INSERT INTO supplier_8d_reports
WITH campaigns AS (
  SELECT
    case_id,
    MAX(cohort_id) AS cohort_id,
    MAX(repair_part_id) AS repair_part_id,
    MAX(parts_reserved) AS parts_reserved,
    MAX(workshop_markets) AS workshop_markets,
    MAX(workshop_slots) AS workshop_slots,
    MAX(approved_by) AS approved_by
  FROM containment_actions
  WHERE containment_action = 'WORKSHOP_CAMPAIGN'
  GROUP BY case_id
),
first_campaigns AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE campaigns PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_CAMPAIGN']
  )
),
drafted AS (
  SELECT c.case_id, c.cohort_id, c.repair_part_id, c.parts_reserved, c.workshop_markets, c.workshop_slots,
         r.agent_status, r.response
  FROM first_campaigns c,
  LATERAL TABLE(AI_RUN_AGENT(
    'supplier_8d_agent_v2',
    CONCAT(
      'case_id=', c.case_id,
      '; cohort_id=', c.cohort_id,
      '; supplier part=', COALESCE(c.repair_part_id, 'unknown'),
      '; interim containment approved by ', COALESCE(c.approved_by, 'the quality engineers'),
      ': workshop campaign with ', COALESCE(CAST(c.parts_reserved AS STRING), '0'), ' parts reserved and ',
      COALESCE(CAST(c.workshop_slots AS STRING), '0'), ' workshop slots in ', COALESCE(c.workshop_markets, 'all markets')
    ),
    CONCAT('8D-', c.case_id),
    'agent_trace_log'
  )) AS r(agent_status, response)
),
answered AS (
  SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM drafted
)
SELECT
  CONCAT('8D-', case_id) AS `key`,
  case_id,
  cohort_id,
  COALESCE(JSON_VALUE(answer, '$.supplier_lot'), SPLIT_INDEX(cohort_id, '-', 2)) AS supplier_lot,
  COALESCE(JSON_VALUE(answer, '$.report_title'), CONCAT('8D draft for cohort ', cohort_id)) AS report_title,
  JSON_VALUE(answer, '$.problem_statement') AS problem_statement,
  CASE WHEN agent_status = 'SUCCESS' AND answer IS NOT NULL
       THEN COALESCE(REGEXP_EXTRACT(response, '(?s)(# 8D.*?)\s*\{"supplier_lot"', 1), response)
       ELSE CONCAT('8D draft not generated (agent status ', COALESCE(agent_status, 'none'),
                   '). D3 interim containment: workshop campaign with ', COALESCE(CAST(parts_reserved AS STRING), '0'),
                   ' parts reserved. Complete D1 to D8 with the supplier.') END AS report_markdown,
  CASE WHEN agent_status = 'SUCCESS' AND answer IS NOT NULL THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  CURRENT_TIMESTAMP AS drafted_at
FROM answered;
```

#### `flink/20-monitor-agents.sql`

```sql
-- version: 2
-- Agent operations. Statement 1: one alert per agent run that fell back to a deterministic rule. The HTTP Sink V2
-- connector also sends these alerts to the downstream webhook. Statement 2: runs, fallbacks, and the fallback rate
-- per agent, kept current in an upsert table that the app shows.
INSERT INTO agent_alerts
SELECT CONCAT('AL-QC-', case_id) AS `key`, 'quality_investigator_agent_v2' AS agent_name, case_id, agent_status,
       rationale AS detail, opened_at AS alerted_at
FROM quality_cases WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-RV-', case_id), 'critical_case_drafter_v2', case_id, agent_status, review_changes, reviewed_at
FROM case_reviews WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-PL-', case_id), 'containment_planner_agent_v2', case_id, agent_status, rationale,
       CAST(planned_at AS TIMESTAMP_LTZ(3))
FROM containment_actions WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-RO-', case_id), 'parts_reorder_agent_v2', case_id, agent_status, rationale, decided_at
FROM reorder_decisions WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-8D-', case_id), 'supplier_8d_agent_v2', case_id, agent_status, report_markdown, drafted_at
FROM supplier_8d_reports WHERE decided_by = 'RULE_FALLBACK';

INSERT INTO agent_health
SELECT
  agent_name AS `key`,
  agent_name,
  COUNT(*) AS runs,
  SUM(CASE WHEN decided_by = 'RULE_FALLBACK' THEN 1 ELSE 0 END) AS fallbacks,
  ROUND(100.0 * SUM(CASE WHEN decided_by = 'RULE_FALLBACK' THEN 1 ELSE 0 END) / COUNT(*), 1) AS fallback_pct,
  MAX(decided_at) AS last_decision_at
FROM (
  SELECT 'quality_investigator_agent_v2' AS agent_name, decided_by, opened_at AS decided_at FROM quality_cases
  UNION ALL
  SELECT 'critical_case_drafter_v2', decided_by, reviewed_at FROM case_reviews
  UNION ALL
  SELECT 'containment_planner_agent_v2', decided_by, CAST(planned_at AS TIMESTAMP_LTZ(3)) FROM containment_actions
  UNION ALL
  SELECT 'parts_reorder_agent_v2', decided_by, decided_at FROM reorder_decisions
  UNION ALL
  SELECT 'supplier_8d_agent_v2', decided_by, drafted_at FROM supplier_8d_reports
)
GROUP BY agent_name;
```

#### `flink/21-case-status.sql`

```sql
-- version: 2
-- The lifecycle of every case in one upsert row, joined in Flink (not in the app): opened, reviewed (CRITICAL cases),
-- first and final approval or rejection, containment plan, effectiveness outcome, reorder, and supplier 8D draft.
INSERT INTO case_status
WITH reviews AS (
  SELECT case_id, MAX(reviewed_severity) AS reviewed_severity, MAX(reviewed_action) AS reviewed_action,
         MAX(reviewed_at) AS reviewed_at
  FROM case_reviews GROUP BY case_id
),
decisions AS (
  SELECT
    case_id,
    MAX(CASE WHEN decision = 'FIRST_APPROVAL' THEN engineer END) AS first_approver,
    MAX(CASE WHEN decision = 'APPROVED' THEN COALESCE(approvers, engineer) END) AS approved_by,
    MAX(CASE WHEN decision = 'REJECTED' THEN engineer END) AS rejected_by,
    MAX(decided_at) AS decided_at
  FROM case_decisions GROUP BY case_id
),
plans AS (
  SELECT case_id, MAX(containment_action) AS containment_action, MAX(parts_reserved) AS parts_reserved,
         MAX(decided_by) AS plan_decided_by, MAX(CAST(planned_at AS TIMESTAMP_LTZ(3))) AS planned_at
  FROM containment_actions GROUP BY case_id
),
outcomes AS (
  SELECT case_id, MAX(outcome) AS outcome, MAX(rate_after_per_1000) AS rate_after_per_1000,
         MAX(checked_at) AS checked_at
  FROM case_outcomes GROUP BY case_id
),
reorders AS (
  SELECT case_id, MAX(decision) AS reorder_decision, MAX(order_quantity) AS order_quantity
  FROM reorder_decisions GROUP BY case_id
),
reports AS (
  SELECT case_id, MAX(report_title) AS supplier_8d_title FROM supplier_8d_reports GROUP BY case_id
)
SELECT
  q.case_id AS `key`,
  q.case_id,
  q.cohort_id,
  q.powertrain,
  q.severity,
  q.proposed_action,
  q.decided_by AS triage_decided_by,
  r.reviewed_severity,
  r.reviewed_action,
  d.first_approver,
  d.approved_by,
  d.rejected_by,
  p.containment_action,
  p.parts_reserved,
  p.plan_decided_by,
  o.outcome,
  o.rate_after_per_1000,
  ro.reorder_decision,
  ro.order_quantity,
  s.supplier_8d_title,
  CASE
    WHEN o.outcome IS NOT NULL THEN o.outcome
    WHEN p.case_id IS NOT NULL THEN 'CONTAINMENT_PLANNED'
    WHEN d.rejected_by IS NOT NULL THEN 'REJECTED'
    WHEN d.approved_by IS NOT NULL THEN 'APPROVED_PLANNING'
    WHEN d.first_approver IS NOT NULL THEN 'AWAITING_SECOND_APPROVAL'
    WHEN q.severity = 'CRITICAL' AND r.case_id IS NULL THEN 'AWAITING_REVIEW'
    ELSE 'AWAITING_APPROVAL'
  END AS status,
  q.opened_at,
  r.reviewed_at,
  d.decided_at,
  p.planned_at,
  o.checked_at,
  GREATEST(q.opened_at, COALESCE(r.reviewed_at, q.opened_at), COALESCE(d.decided_at, q.opened_at),
           COALESCE(p.planned_at, q.opened_at), COALESCE(o.checked_at, q.opened_at)) AS updated_at
FROM quality_cases q
LEFT JOIN reviews r ON r.case_id = q.case_id
LEFT JOIN decisions d ON d.case_id = q.case_id
LEFT JOIN plans p ON p.case_id = q.case_id
LEFT JOIN outcomes o ON o.case_id = q.case_id
LEFT JOIN reorders ro ON ro.case_id = q.case_id
LEFT JOIN reports s ON s.case_id = q.case_id;
```

### Paste here your schema

The Avro value schemas are below, one field per line. The files in [`schemas/`](schemas/) hold the same schemas, which
Flink registered when it created the tables. The upsert topics and the agent topics use raw string Kafka keys, which
are not part of the value schemas.

#### `schemas/vehicle-fault-events.avsc`

```json
{
  "type": "record",
  "name": "vehicle_fault_events_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "vin", "type": "string"},
    {"name": "powertrain", "type": "string"},
    {"name": "vehicle_model", "type": "string"},
    {"name": "component", "type": "string"},
    {"name": "component_code", "type": "string"},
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

#### `schemas/fleet-exposure.avsc`

```json
{
  "type": "record",
  "name": "fleet_exposure_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "cohort_id", "type": "string"},
    {"name": "vehicles_online", "type": "int"},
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
    {"name": "component_code", "type": "string"},
    {"name": "config_item", "type": "string"},
    {"name": "config_value", "type": "string"},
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
    {"name": "fault_count", "type": ["null", "int"], "default": null},
    {"name": "vehicles_reporting", "type": ["null", "int"], "default": null},
    {"name": "vehicles_online", "type": ["null", "int"], "default": null},
    {"name": "fault_rate_per_1000", "type": ["null", "double"], "default": null},
    {"name": "expected_rate_per_1000", "type": ["null", "double"], "default": null},
    {"name": "upper_bound_per_1000", "type": ["null", "double"], "default": null},
    {"name": "is_anomaly", "type": "boolean"}
  ]
}
```

#### `schemas/cohort-market-health.avsc`

```json
{
  "type": "record",
  "name": "cohort_market_health_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "cohort_id", "type": "string"},
    {"name": "market", "type": "string"},
    {"name": "window_start", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "window_end", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "faults", "type": ["null", "int"], "default": null},
    {"name": "vehicles_reporting", "type": ["null", "int"], "default": null}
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
    {"name": "episode_start", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "anomaly_window_end", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "fault_count", "type": ["null", "int"], "default": null},
    {"name": "vehicles_online", "type": ["null", "int"], "default": null},
    {"name": "fault_rate_per_1000", "type": ["null", "double"], "default": null},
    {"name": "expected_rate_per_1000", "type": ["null", "double"], "default": null},
    {"name": "upper_bound_per_1000", "type": ["null", "double"], "default": null},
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

#### `schemas/case-reviews.avsc`

```json
{
  "type": "record",
  "name": "case_reviews_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "reviewed_severity", "type": ["null", "string"], "default": null},
    {"name": "reviewed_action", "type": ["null", "string"], "default": null},
    {"name": "reviewed_affected_vehicles", "type": ["null", "int"], "default": null},
    {"name": "reviewed_root_cause", "type": ["null", "string"], "default": null},
    {"name": "review_rationale", "type": ["null", "string"], "default": null},
    {"name": "review_changes", "type": ["null", "string"], "default": null},
    {"name": "decided_by", "type": ["null", "string"], "default": null},
    {"name": "agent_status", "type": ["null", "string"], "default": null},
    {"name": "agent_response", "type": ["null", "string"], "default": null},
    {"name": "reviewed_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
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
    {"name": "severity", "type": ["null", "string"], "default": null},
    {"name": "decision", "type": "string"},
    {"name": "approved_action", "type": "string"},
    {"name": "engineer", "type": "string"},
    {"name": "engineer_id", "type": "string"},
    {"name": "approvers", "type": ["null", "string"], "default": null},
    {"name": "engineer_note", "type": ["null", "string"], "default": null},
    {"name": "ota_campaign_id", "type": ["null", "string"], "default": null},
    {"name": "repair_part_id", "type": ["null", "string"], "default": null},
    {"name": "stock_on_hand", "type": ["null", "int"], "default": null},
    {"name": "affected_vehicles", "type": ["null", "int"], "default": null},
    {"name": "baseline_upper_per_1000", "type": ["null", "double"], "default": null},
    {"name": "peak_rate_per_1000", "type": ["null", "double"], "default": null},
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
    {"name": "baseline_upper_per_1000", "type": ["null", "double"], "default": null},
    {"name": "peak_rate_per_1000", "type": ["null", "double"], "default": null},
    {"name": "planned_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

#### `schemas/case-outcomes.avsc`

```json
{
  "type": "record",
  "name": "case_outcomes_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "containment_action", "type": ["null", "string"], "default": null},
    {"name": "outcome", "type": "string"},
    {"name": "peak_rate_per_1000", "type": ["null", "double"], "default": null},
    {"name": "baseline_upper_per_1000", "type": ["null", "double"], "default": null},
    {"name": "rate_after_per_1000", "type": ["null", "double"], "default": null},
    {"name": "reduction_pct", "type": ["null", "double"], "default": null},
    {"name": "observed_minute_end", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "checked_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

#### `schemas/supplier-8d-reports.avsc`

```json
{
  "type": "record",
  "name": "supplier_8d_reports_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": "string"},
    {"name": "supplier_lot", "type": ["null", "string"], "default": null},
    {"name": "report_title", "type": ["null", "string"], "default": null},
    {"name": "problem_statement", "type": ["null", "string"], "default": null},
    {"name": "report_markdown", "type": ["null", "string"], "default": null},
    {"name": "decided_by", "type": ["null", "string"], "default": null},
    {"name": "agent_status", "type": ["null", "string"], "default": null},
    {"name": "drafted_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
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

#### `schemas/agent-trace-log.avsc`

```json
{
  "type": "record",
  "name": "agent_trace_log_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "agent_name", "type": "string"},
    {"name": "job_id", "type": "string"},
    {"name": "request_id", "type": "string"},
    {"name": "statement_name", "type": "string"},
    {"name": "iteration", "type": "int"},
    {"name": "type", "type": "string"},
    {"name": "data", "type": "string"},
    {"name": "metrics", "type": ["null", "string"], "default": null}
  ]
}
```

#### `schemas/agent-alerts.avsc`

```json
{
  "type": "record",
  "name": "agent_alerts_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "agent_name", "type": "string"},
    {"name": "case_id", "type": "string"},
    {"name": "agent_status", "type": ["null", "string"], "default": null},
    {"name": "detail", "type": ["null", "string"], "default": null},
    {"name": "alerted_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

#### `schemas/agent-health.avsc`

```json
{
  "type": "record",
  "name": "agent_health_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "agent_name", "type": "string"},
    {"name": "runs", "type": ["null", "long"], "default": null},
    {"name": "fallbacks", "type": ["null", "long"], "default": null},
    {"name": "fallback_pct", "type": ["null", "double"], "default": null},
    {"name": "last_decision_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

#### `schemas/case-status.avsc`

```json
{
  "type": "record",
  "name": "case_status_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {"name": "case_id", "type": "string"},
    {"name": "cohort_id", "type": ["null", "string"], "default": null},
    {"name": "powertrain", "type": ["null", "string"], "default": null},
    {"name": "severity", "type": ["null", "string"], "default": null},
    {"name": "proposed_action", "type": ["null", "string"], "default": null},
    {"name": "triage_decided_by", "type": ["null", "string"], "default": null},
    {"name": "reviewed_severity", "type": ["null", "string"], "default": null},
    {"name": "reviewed_action", "type": ["null", "string"], "default": null},
    {"name": "first_approver", "type": ["null", "string"], "default": null},
    {"name": "approved_by", "type": ["null", "string"], "default": null},
    {"name": "rejected_by", "type": ["null", "string"], "default": null},
    {"name": "containment_action", "type": ["null", "string"], "default": null},
    {"name": "parts_reserved", "type": ["null", "int"], "default": null},
    {"name": "plan_decided_by", "type": ["null", "string"], "default": null},
    {"name": "outcome", "type": ["null", "string"], "default": null},
    {"name": "rate_after_per_1000", "type": ["null", "double"], "default": null},
    {"name": "reorder_decision", "type": ["null", "string"], "default": null},
    {"name": "order_quantity", "type": ["null", "int"], "default": null},
    {"name": "supplier_8d_title", "type": ["null", "string"], "default": null},
    {"name": "status", "type": ["null", "string"], "default": null},
    {"name": "opened_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "reviewed_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "decided_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "planned_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "checked_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
    {"name": "updated_at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null}
  ]
}
```

### (Optional feedback) What feature in Confluent could make this project really easy?

Each item below is a problem that I found when I built QEWA, and a feature that removes it:

1. Agents that change without a restart. A running Flink job keeps the agent definition it started with: after I
   dropped and created an agent with a new prompt, the running job still used the old one. To change a prompt, I
   version the agent name and replace the job, which starts from the latest offset and skips the events of the
   switch. Running jobs that pick up a new agent version can remove this.
2. The failure reason in the result of `AI_RUN_AGENT`. A failed run returns only `FAILURE`. The reason, for example
   `finish_reason: length` when an 8D report did not fit in the output limit, is only in the agent trace log. With the
   reason in the result, the job can explain every fallback in its alert.
3. Structured output for agents. I ask for one JSON line at the end of the answer, find it with `REGEXP_EXTRACT`, read
   it with `JSON_VALUE`, and need a fallback rule for answers without it. A response schema for `CREATE AGENT` can
   remove all three.
4. The reflection agent type in every region. `CREATE AGENT` accepted `type = 'reflection'`, but `AI_RUN_AGENT`
   answered "Unsupported agent type: reflection" in `eu-central-1`. I chained a drafter and a critic myself.
5. Documentation that matches `ML_FORECAST`. The documentation lists ROW fields such as `forecast_value`, but the
   function returns `ARRAY<ROW<timestamp, forecast_value, ...>>`. `forecast.forecast_value` then failed with
   "Table 'forecast' not found", which does not point to the type. A probe statement showed the real type.
6. Typed results from the Lightning Tables SQL API. Every value comes back as text, also `INT` and `BOOLEAN` columns, so
   the client converts types by column name. `GROUP BY` and `COUNT` would let the agents and the app ask for totals.
7. Connector validation before creation. `confluent connect cluster create` succeeded, but the connector was `FAILED`
   because of two configuration values. A dry run that validates the configuration can catch this before creation.
8. A built-in RTCE tool. The agents reach Lightning Tables through an MCP connection with a Global API key. A built-in
   tool that uses the identity of the Flink statement can remove this key.

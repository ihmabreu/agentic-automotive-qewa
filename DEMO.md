# Agentic Automotive QEWA — demo

## Before the demo

Do these steps one time. The "Setup" section of [README.md](README.md) gives the full details.

1. Install the dependencies with `uv sync`.
2. Sign in to the Confluent CLI with `confluent login`. Use a user who may create environments.
3. Run `uv run qewa-deploy`. It creates the environment in `eu-central-1`, the Flink SQL objects and jobs, Lightning
   Tables and RTCE, the HTTP Sink V2 connector with a webhook.site inbox, and Tableflow. It takes about 20 minutes.
4. If you ran a demo before in the same environment, reset the pipeline first, so that every cohort can open a new
   case: `uv run qewa-destroy --keep-core`, then `uv run qewa-deploy --skip-core`.

## Run the demo

Run all commands from the repository root, each in its own terminal.

1. Start the FastAPI backend and the Streamlit UI:

   ```bash
   uv run qewa-api
   uv run qewa-dashboard
   ```

2. Open http://localhost:8501. The tabs are still empty.
3. Start the synthetic fleet:

   ```bash
   uv run qewa-simulator
   ```

   It writes 30 minutes of baseline history and the current fleet state, then live data. It starts four incidents:
   BEV after 2 minutes, then PHEV, HEV, and ICE, 4 minutes apart.

4. Tell the story, one incident at a time:
   - **Fleet health:** the fault rate of a cohort jumps above its dashed upper bound, and a red diamond marks the
     anomaly.
   - **Quality cases:** about one or two minutes later, the quality investigator agent opens a case. Show the severity,
     the suspected root cause, the rationale with the numbers from the Lightning Tables, and "Decided by: quality
     investigator agent". Open "Raw agent answer (audit)" to show the full answer.
   - **Approve** the case as the quality engineer. You can choose another action from the list first.
   - **Containment:** within about 30 seconds, the containment planner agent writes the plan: parts, workshop
     markets, slots, and the message to owners. Open the webhook link to show that the HTTP Sink V2 connector delivered
     it downstream.
   - **Fleet health:** after an OTA hold, the campaign of the BEV cohort shows `PAUSED`, and the fault rate of a
     contained cohort goes back down.
   - **Spare parts:** after the PHEV or HEV plan, the parts reorder agent from PartsCast recommends a reorder.
   - **Business impact:** the time to open a case, the time to the containment plan, the vehicles protected, and the
     illustrative cost avoided.
   - **History (Tableflow):** select "Run the history queries" for the Flink snapshot queries on the Iceberg tables.
5. Take the Stream Lineage screenshot: in the Confluent Cloud Console, open the environment, then the cluster, then
   **Stream Lineage**.

## Expected results

- Each of the four incident cohorts gets one quality case. The two healthy cohorts get none.
- A case opens about 80 seconds after the start of the first abnormal minute: the minute must close, Flink detects the
  anomaly, and the agent queries four Lightning Tables.
- The proposed actions match the scenarios: `OTA_HOLD` for BEV, `CHARGE_LIMIT_ADVISORY` for PHEV, and
  `WORKSHOP_CAMPAIGN` for HEV and ICE. The agent decides, so a different but valid proposal is possible. The engineer
  can always change it.
- After an approval, a plan appears in `containment_actions` and in the webhook inbox.
- A plan that reserves battery modules or pumps can use the full stock. The reorder agent then recommends `REORDER`.
- If an agent run fails, the case or the plan still appears, with "deterministic rule (fallback)".

Measured in the test run of 13 December 2026 (`eu-central-1`, fresh deploy, instant approvals):

| Cohort | Case opened after the abnormal minute started | Proposed action | Plan after approval | Parts reserved | Reorder agent |
|---|---|---|---|---|---|
| BEV-BMS-SW2431 | 80 s | `OTA_HOLD` (11,300 vehicles not updated yet) | 10 s | 0 | – |
| PHEV-HVB-B2207 | 81 s | `CHARGE_LIMIT_ADVISORY` | 30 s | 50 of 50 battery modules | `REORDER` 100 |
| HEV-INV-CP118 | 81 s | `WORKSHOP_CAMPAIGN` | 11 s | 62 of 113 coolant pumps | `REORDER` 50 |
| ICE-WIR-HL0925 | 82 s | `WORKSHOP_CAMPAIGN` | 14 s | 69 of 211 harness kits | `MONITOR` |

All four cases, plans, and reorder decisions came from the agents (no fallback). The webhook received the four plans,
and the two healthy cohorts had no abnormal minute.

## After the demo

Stop the three local processes with Ctrl-C. The Flink jobs, the connector, Lightning Tables, and Tableflow keep running
and have charges. Delete everything with `uv run qewa-destroy`, or reset the pipeline for the next demo as described
above.

The demo data, the cases, and the euro values are examples only. QEWA does not message owners, pause real campaigns, or
place orders.

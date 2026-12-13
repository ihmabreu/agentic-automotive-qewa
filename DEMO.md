# Agentic Automotive QEWA — demo

## Before the demo

Do these steps one time. The "Setup" section of [README.md](README.md) gives the full details.

1. Install the dependencies with `uv sync`.
2. Sign in to the Confluent CLI with `confluent login`. Use a user who may create environments. The deploy uses the CLI
   only to create its Terraform deploy key.
3. Run `uv run qewa-deploy`. It creates the environment in `eu-central-1`, the Flink SQL objects and jobs, Lightning
   Tables and RTCE, the HTTP Sink V2 connector with a webhook.site inbox, Tableflow, and a sign-in token for each of
   three demo engineers. In the test run, a redeploy on the existing core took about 6 minutes; the first deploy also
   creates the core infrastructure with Terraform.
4. If you ran a demo before in the same environment, reset the pipeline first, so that the history and the cases start
   clean: `uv run qewa-destroy --keep-core`, then `uv run qewa-deploy --skip-core`.

## Run the demo

Run all commands from the repository root, each in its own terminal.

1. Start the FastAPI backend and the Streamlit UI:

   ```bash
   uv run qewa-api
   uv run qewa-dashboard
   ```

2. Open http://localhost:8501. In the sidebar, sign in as **Ana Ribeiro** (demo sign-in list). The control room is
   still empty.
3. Start the synthetic fleet:

   ```bash
   uv run qewa-simulator
   ```

   It writes 30 minutes of baseline history and the current fleet state, then live data. It starts four incidents:
   BEV after 2 minutes, then PHEV, HEV, and ICE, 4 minutes apart.

4. Tell the story on the control room, one incident at a time:
   - **Fleet pulse:** the tile of a cohort turns red: its fault rate per 1,000 vehicles jumps above the normal range.
   - **Needs your decision:** about one to two minutes later, the quality investigator agent opens a case. The card
     shows the proposal, the suspected root cause, the rationale with the numbers it queried, and the fault rate
     against the normal range. Approve the BEV case (`OTA_HOLD`). You can choose another action or add a note first.
   - **Case pipeline:** the case moves to Planning, then to Verifying when the containment planner agent wrote the plan.
     Open the webhook link in the sidebar: the HTTP Sink V2 connector delivered the plan with an `Idempotency-Key`
     header.
   - **PHEV, CRITICAL:** the case waits in Critic review while the drafter and the critic agents give their second
     opinion. Then the card shows the critic's verdict and "Four-eyes approval 0/2". Give the first approval as Ana.
     Ana cannot give the second one. Switch to **Bruno Costa** in the sidebar and give the second approval.
   - **HEV and ICE:** approve the workshop campaigns. In **Follow-ups and hand-offs**, the supplier 8D agent's drafts
     appear with a download button, and the parts reorder agent from PartsCast recommends reorders.
   - **Effectiveness:** 4 to 5 minutes after each plan, Flink checks the fault rate. The workshop campaigns and the
     charging advisory bring it back to normal: **Effective**. The OTA hold stops the rollout, but the vehicles that
     already have the faulty software keep failing: **Escalated**, with a follow-up card.
   - **Case details:** select a case in the pipeline for the timeline, the decisions as an audit trail, the plan, the
     effectiveness check, the 8D draft, and the agent trace (every model step and Lightning query).
   - **Business impact:** time to a case, time to a plan, the verified effectiveness, and the illustrative cost
     avoided, which counts only verified containment.
   - **History (Tableflow):** select "Run the history queries" for the Flink snapshot queries on the Iceberg tables.
5. Take the Stream Lineage screenshot: in the Confluent Cloud Console, open the environment, then the cluster, then
   **Stream Lineage**.

## Expected results

- Each of the four incident cohorts gets one quality case. The two healthy cohorts get none.
- A case opens one to two minutes after the start of the first abnormal minute: the minute must close, Flink detects
  the anomaly, and the agent runs its queries.
- The proposals follow the scenarios: `OTA_HOLD` for BEV, a CRITICAL case with a charging advisory or a stronger action
  for PHEV, and `WORKSHOP_CAMPAIGN` for HEV and ICE. The agents decide, so another valid proposal is possible. The
  engineers can always change it.
- The PHEV case needs the second opinion and two different engineers.
- Every plan appears in `containment_actions` and in the webhook inbox, followed by its outcome.
- If an agent run fails, the case or the plan still appears, decided by a deterministic rule, and an agent alert
  appears in the control room.

Measured in the test run of 13 December 2026 (`eu-central-1`, a fresh pipeline after `uv run qewa-destroy --keep-core`
and `uv run qewa-deploy --skip-core`). A script acted as the engineers: it approved each case as soon as it could as
Ana Ribeiro, and gave the second approval of the CRITICAL case as Bruno Costa.

| Cohort | Case opened after the first abnormal minute started | Proposal | Engineers | Plan after the final approval | Parts reserved | Reorder agent | 8D draft | Effectiveness check (4–5 minutes after the plan) |
|---|---|---|---|---|---|---|---|---|
| BEV-BMS-SW2431 | 160 s | HIGH, `OTA_HOLD` | Ana | 8 s | 0 | – | – | `ESCALATED`: 11.5 faults per 1,000 vehicles, normal up to 8.5 |
| PHEV-HVB-B2207 | 102 s | CRITICAL, `CHARGE_LIMIT_ADVISORY`. The critic asked for changes; the final proposal after 53 s was `WORKSHOP_CAMPAIGN`. | Ana (first), Bruno (second) | 14 s | 48, all the stock | `REORDER` 100 | yes | `EFFECTIVE`: 4.5, normal up to 6.3, 71% below the peak |
| HEV-INV-CP118 | 106 s | HIGH, `WORKSHOP_CAMPAIGN` | Ana | 14 s | 118 | `REORDER` 100 | yes | `EFFECTIVE`: 5.4, normal up to 9.2, 52% below the peak |
| ICE-WIR-HL0925 | 102 s | HIGH, `WORKSHOP_CAMPAIGN` | Ana | 14 s | 209 | `REORDER` 200 | yes | `EFFECTIVE`: 3.6, normal up to 5.7, 58% below the peak |

- Every case, the second opinion, every plan, every reorder decision, and every 8D draft came from the agents: no
  fallback and no agent alert.
- The API refused a first approval of the PHEV case before the second opinion was ready, and a second approval by
  Ana (HTTP 409). Bruno's approval recorded both names.
- The webhook received 11 deliveries (4 plans, 4 outcomes, 3 8D drafts), each with an `Idempotency-Key` header, and
  none twice. The connector wrote 11 delivery receipts, no delivery error, and nothing to the dead letter queue.
- The two healthy cohorts had no abnormal minute. Every history minute of every cohort had its faults.
- Business impact with the placeholder assumptions: an average of 2.0 minutes to open a case, 3 of 4 plans verified
  effective, 28,500 vehicles protected, and an illustrative €456,000 cost avoided.

## After the demo

Stop the three local processes with Ctrl-C. The Flink jobs, the connector, Lightning Tables, and Tableflow keep running
and have charges. Delete everything with `uv run qewa-destroy`, or reset the pipeline for the next demo as described
above.

The demo data, the cases, the engineers, and the euro values are examples only. QEWA does not message owners, pause
real campaigns, or place orders.

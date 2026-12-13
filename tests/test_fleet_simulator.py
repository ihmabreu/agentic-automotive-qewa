from __future__ import annotations

import io
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fastavro
import pytest

from qewa.fleet_simulator import COHORTS, DEFAULT_INCIDENTS, PARTS, FleetSimulation

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"
START = datetime(2026, 12, 13, 16, 0, 0, tzinfo=UTC)


def simulation(seed: int = 7, incidents: tuple[str, ...] = DEFAULT_INCIDENTS) -> FleetSimulation:
    return FleetSimulation.create(random.Random(seed), START, incidents, first_after=2, gap=4, max_minutes=20)


def live_minutes(sim: FleetSimulation, minutes: int, start: datetime = START) -> dict[tuple[str, datetime], int]:
    counts: dict[tuple[str, datetime], int] = {}
    now = start
    for _ in range(minutes * 12):
        for topic, _key, value in sim.tick(now, 5):
            if topic == "vehicle_fault_events":
                minute = value["event_time"].replace(second=0, microsecond=0)
                counts[(value["cohort_id"], minute)] = counts.get((value["cohort_id"], minute), 0) + 1
        now += timedelta(seconds=5)
    return counts


def test_same_seed_gives_the_same_fleet_history():
    first = list(simulation(seed=3).history(20, START))
    second = list(simulation(seed=3).history(20, START))
    assert first == second
    assert first != list(simulation(seed=4).history(20, START))


def test_history_is_a_steady_baseline_in_event_time_order():
    history = list(simulation().history(30, START))
    faults = [value for topic, _, value in history if topic == "vehicle_fault_events"]
    assert [f["event_time"] for f in faults] == sorted(f["event_time"] for f in faults)
    per_minute: dict[tuple[str, datetime], int] = {}
    for fault in faults:
        key = (fault["cohort_id"], fault["event_time"].replace(second=0, microsecond=0))
        per_minute[key] = per_minute.get(key, 0) + 1
    assert set(per_minute.values()) <= {3, 4, 5}
    assert len(per_minute) == 30 * len(COHORTS)


def test_an_incident_lifts_only_its_cohort_and_containment_brings_it_back():
    sim = simulation(incidents=("PHEV-HVB-B2207",))
    counts = live_minutes(sim, 6)
    minute = START.replace(second=0) + timedelta(minutes=4)
    assert counts[("PHEV-HVB-B2207", minute)] >= 15
    assert counts[("ICE-WIR-HL0811", minute)] <= 6

    contained_at = START + timedelta(minutes=6)
    sim.apply_containment({"case_id": "QC-PHEV-HVB-B2207", "cohort_id": "PHEV-HVB-B2207",
                           "containment_action": "CHARGE_LIMIT_ADVISORY", "repair_part_id": "hv-battery-module",
                           "parts_reserved": 30}, contained_at)
    later = live_minutes(sim, 7, start=contained_at + timedelta(minutes=1))
    last_minute = (contained_at + timedelta(minutes=7)).replace(second=0)
    assert later[("PHEV-HVB-B2207", last_minute)] <= 6


def test_containment_pauses_the_ota_wave_and_reserves_stock_without_going_negative():
    sim = simulation()
    records = sim.apply_containment({"case_id": "QC-BEV", "cohort_id": "BEV-BMS-SW2431",
                                     "containment_action": "OTA_HOLD", "ota_campaign_id": "OTA-24.3.1-W3"}, START)
    assert sim.ota_status == "PAUSED"
    assert records[0][0] == "ota_campaigns" and records[0][2]["campaign_status"] == "PAUSED"

    sim.apply_containment({"case_id": "QC-ICE", "cohort_id": "ICE-WIR-HL0925", "containment_action":
                           "WORKSHOP_CAMPAIGN", "repair_part_id": "wiring-harness-repair-kit",
                           "parts_reserved": 10_000}, START)
    assert sim.stock["wiring-harness-repair-kit"] == 0


@pytest.mark.parametrize("topic", ["vehicle_fault_events", "fleet_cohorts", "ota_campaigns", "workshop_capacity",
                                   "inventory", "suppliers", "parts_usage"])
def test_records_match_the_avro_schemas_that_flink_registered(topic):
    schema = fastavro.parse_schema(json.loads((SCHEMAS / f"{topic.replace('_', '-')}.avsc").read_text("utf-8")))
    sim = simulation()
    records = [v for t, _, v in sim.static_records(START) if t == topic]
    records += [v for t, _, v in sim.history(15, START) if t == topic]
    records += [v for t, _, v in sim.tick(START, 5) if t == topic]
    assert records, f"no {topic} records"
    buffer = io.BytesIO()
    fastavro.writer(buffer, schema, records, strict=True)


def test_every_repair_part_of_a_cohort_has_stock_and_a_supplier():
    part_ids = {part["part_id"] for part in PARTS}
    assert {c.repair_part_id for c in COHORTS if c.repair_part_id} <= part_ids

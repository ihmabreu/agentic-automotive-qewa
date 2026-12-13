from __future__ import annotations

import io
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import fastavro
import pytest

from qewa.fleet_simulator import COHORTS, DEFAULT_INCIDENTS, PARTS, FleetSimulation, derived_cohort_id

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"
START = datetime(2026, 12, 13, 16, 0, 0, tzinfo=UTC)


def simulation(seed: int = 7, incidents: tuple[str, ...] = DEFAULT_INCIDENTS, gap: float = 4) -> FleetSimulation:
    return FleetSimulation.create(random.Random(seed), START, incidents, first_after=2, gap=gap, max_minutes=40)


def cohort_of(fault: dict) -> str:
    return derived_cohort_id(fault["powertrain"], fault["component_code"], fault["software_version"],
                             fault["battery_batch"], fault["supplier_lot"])


def run_live(sim: FleetSimulation, start: datetime, minutes: int, counts: dict[tuple[str, int], int]) -> None:
    """Tick the simulation like the live loop does and count faults per derived cohort and minute after START."""
    now = start
    for _ in range(minutes * 12):
        for topic, _key, value in sim.tick(now, 5):
            if topic == "vehicle_fault_events":
                minute = int((value["event_time"] - START).total_seconds() // 60)
                counts[(cohort_of(value), minute)] = counts.get((cohort_of(value), minute), 0) + 1
        now += timedelta(seconds=5)


def per_minute(counts: dict[tuple[str, int], int], cohort_id: str, first: int, last: int) -> float:
    return sum(counts.get((cohort_id, minute), 0) for minute in range(first, last + 1)) / (last - first + 1)


def test_same_seed_gives_the_same_fleet_history():
    first = list(simulation(seed=3).history(20, START))
    assert first == list(simulation(seed=3).history(20, START))
    assert first != list(simulation(seed=4).history(20, START))


def test_fault_events_carry_the_configuration_and_the_flink_rule_derives_their_cohort():
    assert derived_cohort_id("BEV", "BMS", "24.3.1", "B-2108", None) == "BEV-BMS-SW2431"
    assert derived_cohort_id("PHEV", "HVB", "23.9.2", "B-2207", None) == "PHEV-HVB-B2207"
    assert derived_cohort_id("HEV", "INV", "5.1.0", None, "CP-118") == "HEV-INV-CP118"
    sim = simulation()
    for cohort in COHORTS:
        event = sim.fault_event(cohort, START, incident=False)
        assert "cohort_id" not in event
        assert cohort_of(event) == cohort.cohort_id


def test_history_reports_exposure_every_minute_and_a_noisy_baseline_rate():
    history = list(simulation().history(30, START))
    exposure = [value for topic, _, value in history if topic == "fleet_exposure"]
    faults = [value for topic, _, value in history if topic == "vehicle_fault_events"]
    assert len(exposure) == 30 * len(COHORTS)
    assert [f["event_time"] for f in faults] == sorted(f["event_time"] for f in faults)
    online = {e["cohort_id"]: e["vehicles_online"] for e in exposure}
    counts: dict[tuple[str, int], int] = {}
    for fault in faults:
        key = (cohort_of(fault), fault["event_time"].replace(second=0, microsecond=0).minute)
        counts[key] = counts.get(key, 0) + 1
    hev = [counts.get(("HEV-INV-CP118", minute), 0) for minute in {m for _, m in counts}]
    assert len(set(hev)) > 5, "the baseline should be noisy, not a constant count"
    rate = 1000 * sum(hev) / len(hev) / online["HEV-INV-CP118"]
    assert 2.0 < rate < 4.5, f"baseline about 3.2 faults per 1,000 vehicles online, got {rate:.2f}"


def test_an_incident_lifts_only_its_cohort_until_a_workshop_campaign_contains_it():
    sim = simulation(incidents=("HEV-INV-CP118",))
    counts: dict[tuple[str, int], int] = {}
    run_live(sim, START, 8, counts)
    baseline = per_minute(counts, "HEV-INV-CP118", 0, 1)
    assert per_minute(counts, "HEV-INV-CP118", 4, 7) > 3 * baseline
    assert per_minute(counts, "ICE-WIR-HL0811", 4, 7) < 1.5 * per_minute(counts, "ICE-WIR-HL0811", 0, 1)

    contained_at = START + timedelta(minutes=8)
    sim.apply_containment({"case_id": "QC-HEV", "cohort_id": "HEV-INV-CP118", "containment_action":
                           "WORKSHOP_CAMPAIGN", "repair_part_id": "inverter-coolant-pump", "parts_reserved": 40},
                          contained_at)
    run_live(sim, contained_at, 8, counts)
    assert per_minute(counts, "HEV-INV-CP118", 13, 15) < 1.6 * baseline


def test_an_ota_hold_stops_the_rollout_but_the_updated_vehicles_keep_failing():
    sim = simulation(incidents=("BEV-BMS-SW2431",))
    counts: dict[tuple[str, int], int] = {}
    run_live(sim, START, 6, counts)
    baseline = per_minute(counts, "BEV-BMS-SW2431", 0, 1)
    records = sim.apply_containment({"case_id": "QC-BEV", "cohort_id": "BEV-BMS-SW2431",
                                     "containment_action": "OTA_HOLD", "ota_campaign_id": "OTA-24.3.1-W3"},
                                    START + timedelta(minutes=6))
    assert sim.ota_status == "PAUSED"
    assert records[0][0] == "ota_campaigns" and records[0][2]["campaign_status"] == "PAUSED"
    run_live(sim, START + timedelta(minutes=6), 6, counts)
    assert per_minute(counts, "BEV-BMS-SW2431", 10, 11) > 2.5 * baseline, "the effectiveness check must escalate"


def test_a_contained_cohort_can_fail_again_in_a_new_episode():
    sim = simulation(incidents=("HEV-INV-CP118", "HEV-INV-CP118"), gap=16)
    counts: dict[tuple[str, int], int] = {}
    run_live(sim, START, 6, counts)
    baseline = per_minute(counts, "HEV-INV-CP118", 0, 1)
    sim.apply_containment({"case_id": "QC-HEV-1", "cohort_id": "HEV-INV-CP118",
                           "containment_action": "WORKSHOP_CAMPAIGN"}, START + timedelta(minutes=6))
    run_live(sim, START + timedelta(minutes=6), 18, counts)
    assert per_minute(counts, "HEV-INV-CP118", 13, 16) < 1.6 * baseline
    assert per_minute(counts, "HEV-INV-CP118", 21, 23) > 3 * baseline


def test_reservations_never_take_the_stock_below_zero():
    sim = simulation()
    sim.apply_containment({"case_id": "QC-ICE", "cohort_id": "ICE-WIR-HL0925", "containment_action":
                           "WORKSHOP_CAMPAIGN", "repair_part_id": "wiring-harness-repair-kit",
                           "parts_reserved": 10_000}, START)
    assert sim.stock["wiring-harness-repair-kit"] == 0


@pytest.mark.parametrize("topic", ["vehicle_fault_events", "fleet_exposure", "fleet_cohorts", "ota_campaigns",
                                   "workshop_capacity", "inventory", "suppliers", "parts_usage"])
def test_records_match_the_avro_schemas_that_flink_registered(topic):
    schema = fastavro.parse_schema(json.loads((SCHEMAS / f"{topic.replace('_', '-')}.avsc").read_text("utf-8")))
    sim = simulation()
    records = [v for t, _, v in sim.static_records(START) if t == topic]
    records += [v for t, _, v in sim.history(15, START) if t == topic]
    records += [v for t, _, v in sim.tick(START + timedelta(seconds=15), 5) if t == topic]
    assert records, f"no {topic} records"
    fastavro.writer(io.BytesIO(), schema, records, strict=True)


def test_every_repair_part_of_a_cohort_has_stock_and_a_supplier():
    part_ids = {part["part_id"] for part in PARTS}
    assert {c.repair_part_id for c in COHORTS if c.repair_part_id} <= part_ids

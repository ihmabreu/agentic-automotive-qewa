"""Synthetic connected-vehicle fleet for QEWA (all data is invented).

  uv run qewa-simulator                       # 30 minutes of history, then live data and four incidents
  uv run qewa-simulator --seed 7 --first-incident-after 2 --incident-gap 4
  uv run qewa-simulator --incidents PHEV-HVB-B2207,BEV-BMS-SW2431,BEV-BMS-SW2431   # a cohort can recur

Writes, with the Avro schemas that flink/01-source-tables.sql registered:
- vehicle_fault_events: fault codes with the configuration of each vehicle (software version, battery cell batch,
  supplier lot). Events carry no cohort label: Flink derives the cohort from the configuration.
- fleet_exposure: connected vehicles online per cohort and minute, so Flink can compare fault rates per 1,000
  vehicles while the fleet grows (an OTA rollout moves vehicles into a new software cohort every minute).
- fleet_cohorts, ota_campaigns, workshop_capacity, inventory, suppliers: the current state the agents query.
- parts_usage: daily workshop repairs (one minute stands for one day) for the PartsCast demand forecast.

The fault counts follow a Poisson distribution around a slowly varying baseline (a compressed daily cycle). An
incident ramps up over two minutes. The simulator reads containment_actions (the closed loop): a charging advisory or
a workshop campaign brings the fault rate down, while an OTA hold only stops the rollout, so vehicles that already
have the faulty software keep failing until an engineer escalates.
"""

from __future__ import annotations

import argparse
import logging
import math
import queue
import random
import re
import threading
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

LOG = logging.getLogger("qewa.simulator")
WAREHOUSE_ID = "central-parts-warehouse"
TICKS_PER_MINUTE = 12
EXPOSURE_SECOND = 10  # exposure of a minute is reported 10 s into it, so the minute's window can close on time


@dataclass(frozen=True)
class Cohort:
    cohort_id: str
    powertrain: str
    vehicle_model: str
    component: str
    component_code: str
    config_item: str
    config_value: str
    cohort_attribute: str
    vehicles_in_field: int
    market_weights: dict[str, float]
    fault_codes: tuple[tuple[str, str], ...]
    software_versions: tuple[str, ...]
    battery_batch: str | None = None
    supplier_lot: str | None = None
    repair_part_id: str | None = None
    baseline_per_1000: float = 3.2
    incident_multiplier: float = 4.0
    # Markets where the vehicles that fail during an incident are, weighted (heat, salt, or one rollout region).
    incident_market_weights: dict[str, float] | None = None


def derived_cohort_id(powertrain: str, component_code: str, software_version: str | None,
                      battery_batch: str | None, supplier_lot: str | None) -> str:
    """Python mirror of the cohort rule in flink/01-source-tables.sql (view fault_events_by_cohort)."""
    if component_code == "BMS":
        value = f"SW{software_version or ''}"
    elif component_code == "HVB":
        value = battery_batch or ""
    else:
        value = supplier_lot or ""
    return f"{powertrain}-{component_code}-{re.sub(r'[^A-Za-z0-9]', '', value)}"


MARKETS = {"PT": "Portugal", "ES": "Spain", "FR": "France", "DE": "Germany", "IT": "Italy"}
EU_SPREAD = {"DE": 0.32, "FR": 0.22, "IT": 0.18, "ES": 0.16, "PT": 0.12}

COHORTS: tuple[Cohort, ...] = (
    Cohort(
        "BEV-BMS-SW2431", "BEV", "Aurora EV", "Battery management system", "BMS", "software_version", "24.3.1",
        "Battery management software 24.3.1 (over-the-air wave 3)", 5200, EU_SPREAD,
        (("BMS-417", "Cell balancing timeout after software update"),
         ("BMS-422", "State-of-charge plausibility error, charging stopped")),
        software_versions=("24.3.1",), battery_batch="B-2108",
    ),
    Cohort(
        "BEV-BMS-SW2424", "BEV", "Aurora EV", "Battery management system", "BMS", "software_version", "24.2.4",
        "Battery management software 24.2.4", 12800, EU_SPREAD,
        (("BMS-104", "Cell voltage sensor out of range"), ("BMS-131", "Insulation monitoring warning")),
        software_versions=("24.2.4",), battery_batch="B-2108",
    ),
    Cohort(
        "PHEV-HVB-B2207", "PHEV", "Strata PHEV", "High-voltage battery", "HVB", "battery_batch", "B-2207",
        "Battery cell batch B-2207", 6200, EU_SPREAD,
        (("HVB-310", "Cell temperature above limit while charging"), ("HVB-315", "Cell voltage deviation in module 4")),
        software_versions=("23.9.2", "24.1.0"), battery_batch="B-2207", repair_part_id="hv-battery-module",
        incident_market_weights={"PT": 0.3, "ES": 0.35, "IT": 0.25, "FR": 0.07, "DE": 0.03},
    ),
    Cohort(
        "HEV-INV-CP118", "HEV", "Meridian Hybrid", "Inverter coolant pump", "INV", "supplier_lot", "CP-118",
        "Coolant pump supplier lot CP-118", 9800, EU_SPREAD,
        (("INV-208", "Inverter coolant flow low"), ("INV-211", "Inverter over-temperature, drive power reduced")),
        software_versions=("5.1.0", "5.2.1"), supplier_lot="CP-118", repair_part_id="inverter-coolant-pump",
    ),
    Cohort(
        "ICE-WIR-HL0925", "ICE", "Atlas 2.0 Petrol", "Body wiring harness", "WIR", "supplier_lot", "HL-0925",
        "Wiring harness lot HL-0925", 12500, EU_SPREAD,
        (("WIR-105", "Intermittent CAN bus communication loss"), ("WIR-112", "Rear lamp circuit open")),
        software_versions=("8.4.0", "8.4.2"), supplier_lot="HL-0925", repair_part_id="wiring-harness-repair-kit",
        incident_market_weights={"DE": 0.45, "FR": 0.35, "IT": 0.1, "ES": 0.06, "PT": 0.04},
    ),
    Cohort(
        "ICE-WIR-HL0811", "ICE", "Atlas 2.0 Petrol", "Body wiring harness", "WIR", "supplier_lot", "HL-0811",
        "Wiring harness lot HL-0811", 14100, EU_SPREAD,
        (("WIR-105", "Intermittent CAN bus communication loss"), ("WIR-118", "Door module connector corrosion")),
        software_versions=("8.4.0", "8.4.2"), supplier_lot="HL-0811", repair_part_id="wiring-harness-repair-kit",
    ),
)
COHORTS_BY_ID = {cohort.cohort_id: cohort for cohort in COHORTS}
DEFAULT_INCIDENTS = ("BEV-BMS-SW2431", "PHEV-HVB-B2207", "HEV-INV-CP118", "ICE-WIR-HL0925")

PARTS = (
    {"part_id": "hv-battery-module", "part_name": "High-voltage battery module", "on_hand": 60,
     "lead_time_days": 21, "min_order_qty": 20, "unit_price_eur": 2400.0, "daily_repairs": 1},
    {"part_id": "inverter-coolant-pump", "part_name": "Inverter coolant pump", "on_hand": 140,
     "lead_time_days": 7, "min_order_qty": 50, "unit_price_eur": 180.0, "daily_repairs": 2},
    {"part_id": "wiring-harness-repair-kit", "part_name": "Wiring harness repair kit", "on_hand": 260,
     "lead_time_days": 5, "min_order_qty": 100, "unit_price_eur": 65.0, "daily_repairs": 3},
)
WORKSHOPS = {"PT": (38, 160), "ES": (95, 420), "FR": (140, 610), "DE": (210, 880), "IT": (120, 500)}

OTA_CAMPAIGN_ID = "OTA-24.3.1-W3"
OTA_TARGETED = 18000
OTA_START_UPDATED = 5200
OTA_UPDATES_PER_MINUTE = 300

ONLINE_SHARE = 0.6
SEASON_MINUTES = 20.0
SEASON_AMPLITUDE = 0.2
RAMP_MINUTES = 2.0
INCIDENT_VEHICLE_POOL = 90
# How fast each containment brings an incident down, per minute after the plan. An OTA hold stops the rollout but
# does not repair the vehicles that already run the faulty software, so their faults continue.
CONTAINMENT_DECAY = {"CHARGE_LIMIT_ADVISORY": 0.45, "WORKSHOP_CAMPAIGN": 0.6, "OTA_HOLD": 0.97, "MONITOR": 1.0}


def poisson(rng: random.Random, mean: float) -> int:
    """Poisson sample: Knuth for small means, a normal approximation for large ones."""
    if mean <= 0:
        return 0
    if mean > 40:
        return max(0, round(rng.gauss(mean, math.sqrt(mean))))
    limit, k, product = math.exp(-mean), 0, rng.random()
    while product > limit:
        k += 1
        product *= rng.random()
    return k


class Clock:
    """Wall clock. Tests pass their own object with the same two methods."""

    def now(self) -> datetime:
        return datetime.now(UTC)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


@dataclass
class Incident:
    cohort_id: str
    starts_at: datetime
    max_minutes: int
    contained_at: datetime | None = None
    containment: str | None = None

    def intensity(self, now: datetime) -> float:
        """0 before and after the incident, ramping to 1, then decaying after containment."""
        if now < self.starts_at or now >= self.starts_at + timedelta(minutes=self.max_minutes):
            return 0.0
        ramp = min(1.0, ((now - self.starts_at).total_seconds() / 60 + 1) / (RAMP_MINUTES + 1))
        if self.contained_at is None or now < self.contained_at:
            return ramp
        minutes = (now - self.contained_at).total_seconds() / 60
        return ramp * CONTAINMENT_DECAY.get(self.containment or "", 0.5) ** minutes


@dataclass
class FleetSimulation:
    rng: random.Random
    started_at: datetime
    incidents: list[Incident] = field(default_factory=list)
    stock: dict[str, int] = field(default_factory=lambda: {p["part_id"]: p["on_hand"] for p in PARTS})
    ota_updated: int = OTA_START_UPDATED
    ota_status: str = "ROLLING_OUT"
    _minute_rates: dict[str, float] = field(default_factory=dict)
    _carry: dict[str, float] = field(default_factory=dict)
    _current_minute: datetime | None = None
    _exposure_sent: datetime | None = None
    _incident_vins: dict[str, list[str]] = field(default_factory=dict)
    _phase: dict[str, float] = field(default_factory=dict)

    @classmethod
    def create(cls, rng: random.Random, started_at: datetime, incident_ids: tuple[str, ...],
               first_after: float, gap: float, max_minutes: int) -> FleetSimulation:
        sim = cls(rng=rng, started_at=started_at)
        for index, cohort_id in enumerate(incident_ids):
            starts_at = started_at + timedelta(minutes=first_after + index * gap)
            sim.incidents.append(Incident(cohort_id, starts_at, max_minutes))
        sim._phase = {c.cohort_id: rng.uniform(0, 2 * math.pi) for c in COHORTS}
        return sim

    # ------------------------------------------------------------------ fleet model

    def vehicles_in_field(self, cohort: Cohort) -> int:
        return self.ota_updated if cohort.cohort_id == "BEV-BMS-SW2431" else cohort.vehicles_in_field

    def vehicles_online(self, cohort: Cohort) -> int:
        return max(1, round(self.vehicles_in_field(cohort) * ONLINE_SHARE * self.rng.uniform(0.97, 1.03)))

    def season(self, cohort: Cohort, moment: datetime) -> float:
        minutes = (moment - datetime(2026, 1, 1, tzinfo=UTC)).total_seconds() / 60
        return 1 + SEASON_AMPLITUDE * math.sin(2 * math.pi * minutes / SEASON_MINUTES + self._phase[cohort.cohort_id])

    def intensity(self, cohort_id: str, moment: datetime) -> float:
        return max((i.intensity(moment) for i in self.incidents if i.cohort_id == cohort_id), default=0.0)

    def expected_faults(self, cohort: Cohort, moment: datetime, online: int | None = None) -> tuple[float, float]:
        """(baseline, incident) fault means for one minute."""
        online = online or round(self.vehicles_in_field(cohort) * ONLINE_SHARE)
        baseline = cohort.baseline_per_1000 * online / 1000 * self.season(cohort, moment)
        extra = baseline * (cohort.incident_multiplier - 1) * self.intensity(cohort.cohort_id, moment)
        return baseline, extra

    # ------------------------------------------------------------------ records

    def vin(self, cohort: Cohort) -> str:
        index = COHORTS.index(cohort)
        return f"QEW{cohort.powertrain[0]}{index}{self.rng.randint(10**11, 10**12 - 1)}"

    def incident_vin(self, cohort: Cohort) -> str:
        if cohort.cohort_id not in self._incident_vins:
            self._incident_vins[cohort.cohort_id] = [self.vin(cohort) for _ in range(INCIDENT_VEHICLE_POOL)]
        return self.rng.choice(self._incident_vins[cohort.cohort_id])

    def fault_event(self, cohort: Cohort, event_time: datetime, incident: bool) -> dict[str, Any]:
        weights = (cohort.incident_market_weights if incident and cohort.incident_market_weights
                   else cohort.market_weights)
        markets, shares = zip(*weights.items(), strict=True)
        code, description = (cohort.fault_codes[0] if incident and self.rng.random() < 0.7
                             else self.rng.choice(cohort.fault_codes))
        return {
            "event_id": str(uuid.UUID(int=self.rng.getrandbits(128))),
            "vin": self.incident_vin(cohort) if incident else self.vin(cohort),
            "powertrain": cohort.powertrain,
            "vehicle_model": cohort.vehicle_model,
            "component": cohort.component,
            "component_code": cohort.component_code,
            "fault_code": code,
            "fault_description": description,
            "software_version": self.rng.choice(cohort.software_versions),
            "battery_batch": cohort.battery_batch,
            "supplier_lot": cohort.supplier_lot,
            "market": self.rng.choices(markets, weights=shares)[0],
            "odometer_km": self.rng.randint(1500, 85000),
            "event_time": event_time,
        }

    def exposure_record(self, cohort: Cohort, event_time: datetime) -> dict[str, Any]:
        return {"cohort_id": cohort.cohort_id, "vehicles_online": self.vehicles_online(cohort),
                "event_time": event_time}

    def cohort_record(self, cohort: Cohort, now: datetime) -> dict[str, Any]:
        return {
            "cohort_id": cohort.cohort_id,
            "powertrain": cohort.powertrain,
            "vehicle_model": cohort.vehicle_model,
            "component": cohort.component,
            "component_code": cohort.component_code,
            "config_item": cohort.config_item,
            "config_value": cohort.config_value,
            "cohort_attribute": cohort.cohort_attribute,
            "vehicles_in_field": self.vehicles_in_field(cohort),
            "markets": ",".join(cohort.market_weights),
            "repair_part_id": cohort.repair_part_id,
            "as_of": now,
        }

    def campaign_records(self, now: datetime) -> list[dict[str, Any]]:
        return [
            {"campaign_id": OTA_CAMPAIGN_ID, "cohort_id": "BEV-BMS-SW2431", "software_version": "24.3.1", "wave": 3,
             "campaign_status": self.ota_status, "vehicles_targeted": OTA_TARGETED,
             "vehicles_updated": self.ota_updated, "as_of": now},
            {"campaign_id": "OTA-24.2.4-W5", "cohort_id": "BEV-BMS-SW2424", "software_version": "24.2.4", "wave": 5,
             "campaign_status": "COMPLETED", "vehicles_targeted": 12800, "vehicles_updated": 12800, "as_of": now},
        ]

    def inventory_record(self, part: dict[str, Any], now: datetime) -> dict[str, Any]:
        return {"part_id": part["part_id"], "part_name": part["part_name"], "warehouse_id": WAREHOUSE_ID,
                "on_hand": self.stock[part["part_id"]], "updated_at": now}

    def static_records(self, now: datetime) -> Iterator[tuple[str, str | None, dict[str, Any]]]:
        for cohort in COHORTS:
            yield "fleet_cohorts", cohort.cohort_id, self.cohort_record(cohort, now)
        for campaign in self.campaign_records(now):
            yield "ota_campaigns", campaign["campaign_id"], campaign
        for market, (workshops, slots) in WORKSHOPS.items():
            yield "workshop_capacity", market, {"market": market, "market_name": MARKETS[market],
                                                "workshops": workshops, "free_slots_next_7_days": slots,
                                                "as_of": now}
        for part in PARTS:
            yield "inventory", part["part_id"], self.inventory_record(part, now)
            yield "suppliers", part["part_id"], {
                "part_id": part["part_id"], "supplier_id": f"supplier-{part['part_id']}",
                "lead_time_days": part["lead_time_days"], "min_order_qty": part["min_order_qty"],
                "unit_price_eur": part["unit_price_eur"], "updated_at": now}

    def parts_usage(self, part: dict[str, Any], event_time: datetime) -> dict[str, Any]:
        return {"part_id": part["part_id"], "warehouse_id": WAREHOUSE_ID,
                "quantity": poisson(self.rng, part["daily_repairs"]),
                "usage_type": "WORKSHOP_REPAIR", "case_id": None, "event_time": event_time}

    # ------------------------------------------------------------------ history

    def history(self, minutes: int, now: datetime) -> Iterator[tuple[str, str | None, dict[str, Any]]]:
        """Baseline faults, exposure, and workshop repairs for the last `minutes` minutes, in event-time order."""
        start = now.replace(second=0, microsecond=0) - timedelta(minutes=minutes)
        for bucket in range(minutes):
            minute_start = start + timedelta(minutes=bucket)
            records: list[tuple[str, str | None, dict[str, Any]]] = []
            for cohort in COHORTS:
                exposure = self.exposure_record(cohort, minute_start + timedelta(seconds=EXPOSURE_SECOND))
                records.append(("fleet_exposure", cohort.cohort_id, exposure))
                baseline, _ = self.expected_faults(cohort, minute_start, exposure["vehicles_online"])
                for _ in range(poisson(self.rng, baseline)):
                    moment = minute_start + timedelta(seconds=self.rng.uniform(0, 59.9))
                    records.append(("vehicle_fault_events", None, self.fault_event(cohort, moment, incident=False)))
            for part in PARTS:
                records.append(("parts_usage", None, self.parts_usage(part, minute_start + timedelta(seconds=30))))
            yield from sorted(records, key=lambda record: record[2]["event_time"])

    # ------------------------------------------------------------------ live

    def tick(self, now: datetime, tick_seconds: float) -> list[tuple[str, str | None, dict[str, Any]]]:
        records: list[tuple[str, str | None, dict[str, Any]]] = []
        minute = now.replace(second=0, microsecond=0)
        if minute != self._current_minute:
            self._current_minute = minute
            records += self.new_minute(now)
        if self._exposure_sent != minute and now >= minute + timedelta(seconds=EXPOSURE_SECOND):
            self._exposure_sent = minute
            records += [("fleet_exposure", c.cohort_id, self.exposure_record(c, now)) for c in COHORTS]
        for cohort in COHORTS:
            baseline, extra = self.expected_faults(cohort, now)
            due = self._carry.get(cohort.cohort_id, 0.0) + (baseline + extra) * tick_seconds / 60
            count = poisson(self.rng, due) if due < 1 else math.floor(due)
            self._carry[cohort.cohort_id] = max(0.0, due - count)
            share = extra / (baseline + extra) if baseline + extra > 0 else 0.0
            for _ in range(count):
                event_time = now - timedelta(seconds=self.rng.uniform(0, tick_seconds * 0.9))
                is_incident = self.rng.random() < share
                records.append(("vehicle_fault_events", None, self.fault_event(cohort, event_time, is_incident)))
        records.sort(key=lambda record: record[2].get("event_time", now))
        return records

    def new_minute(self, now: datetime) -> list[tuple[str, str | None, dict[str, Any]]]:
        records: list[tuple[str, str | None, dict[str, Any]]] = []
        for incident in self.incidents:
            if incident.starts_at <= now < incident.starts_at + timedelta(minutes=1):
                LOG.info("Incident running on cohort %s", incident.cohort_id)
        for part in PARTS:
            usage = self.parts_usage(part, now)
            self.stock[part["part_id"]] = max(0, self.stock[part["part_id"]] - usage["quantity"])
            records.append(("inventory", part["part_id"], self.inventory_record(part, now)))
            records.append(("parts_usage", None, usage))
        if self.ota_status == "ROLLING_OUT":
            self.ota_updated = min(OTA_TARGETED, self.ota_updated + OTA_UPDATES_PER_MINUTE)
            if self.ota_updated >= OTA_TARGETED:
                self.ota_status = "COMPLETED"
        for campaign in self.campaign_records(now)[:1]:
            records.append(("ota_campaigns", campaign["campaign_id"], campaign))
        records.append(("fleet_cohorts", "BEV-BMS-SW2431", self.cohort_record(COHORTS_BY_ID["BEV-BMS-SW2431"], now)))
        return records

    def apply_containment(self, action: dict[str, Any], now: datetime) -> list[tuple[str, str | None, dict]]:
        """Feed an approved containment plan back into the fleet: the closed loop."""
        records: list[tuple[str, str | None, dict[str, Any]]] = []
        cohort_id = action.get("cohort_id")
        kind = action.get("containment_action")
        for incident in self.incidents:
            if incident.cohort_id == cohort_id and incident.contained_at is None and incident.starts_at <= now:
                incident.contained_at, incident.containment = now, kind
        if kind == "OTA_HOLD" and action.get("ota_campaign_id") == OTA_CAMPAIGN_ID and self.ota_status == "ROLLING_OUT":
            self.ota_status = "PAUSED"
            records += [("ota_campaigns", c["campaign_id"], c) for c in self.campaign_records(now)[:1]]
        part_id, reserved = action.get("repair_part_id"), action.get("parts_reserved") or 0
        if part_id in self.stock and reserved > 0:
            self.stock[part_id] = max(0, self.stock[part_id] - reserved)
            part = next(p for p in PARTS if p["part_id"] == part_id)
            records.append(("inventory", part_id, self.inventory_record(part, now)))
        LOG.info("Containment for %s: %s, %s parts of %s reserved", cohort_id, kind, reserved, part_id or "-")
        return records


# ---------------------------------------------------------------------------------------- Kafka adapters


class Publisher:
    """Avro producer that serializes with the latest schema that Flink registered for each topic."""

    TOPICS = ("vehicle_fault_events", "fleet_exposure", "fleet_cohorts", "ota_campaigns", "workshop_capacity",
              "inventory", "suppliers", "parts_usage")

    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import StringSerializer

        from qewa.config import kafka_config, schema_registry_config

        self.producer = Producer({**kafka_config(), "linger.ms": 50})
        registry = SchemaRegistryClient(schema_registry_config())
        self.keys = StringSerializer("utf_8")
        self.values = {}
        for topic in self.TOPICS:
            schema = registry.get_latest_version(f"{topic}-value").schema.schema_str
            self.values[topic] = AvroSerializer(
                registry, schema, lambda record, _ctx: record,
                {"auto.register.schemas": False, "use.latest.version": True},
            )
        self.sent = 0

    def produce(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        payload = self.values[topic](value, SerializationContext(topic, MessageField.VALUE))
        self.producer.produce(topic, key=self.keys(key) if key else None, value=payload, on_delivery=_delivered)
        self.sent += 1
        if self.sent % 500 == 0:
            self.producer.poll(0)

    def flush(self) -> None:
        self.producer.flush(30)


def _delivered(err: Any, message: Any) -> None:
    if err is not None:
        LOG.error("Delivery to %s failed: %s", message.topic(), err)


class ContainmentListener(threading.Thread):
    """Reads containment_actions from the end of the topic and hands each plan to the simulation once."""

    def __init__(self) -> None:
        super().__init__(daemon=True, name="containment-listener")
        self.actions: queue.Queue[dict[str, Any]] = queue.Queue()

    def run(self) -> None:
        from confluent_kafka import Consumer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroDeserializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        from qewa.config import kafka_config, schema_registry_config

        consumer = Consumer({**kafka_config(), "group.id": f"qewa-simulator-{uuid.uuid4().hex[:8]}",
                             "auto.offset.reset": "latest"})
        deserialize = AvroDeserializer(SchemaRegistryClient(schema_registry_config()))
        consumer.subscribe(["containment_actions"])
        seen: set[str] = set()
        while True:
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            action = deserialize(message.value(), SerializationContext(message.topic(), MessageField.VALUE))
            if action and action.get("case_id") not in seen:
                seen.add(action["case_id"])
                self.actions.put(action)


def run(args: argparse.Namespace, clock: Clock | None = None) -> None:
    clock = clock or Clock()
    rng = random.Random(args.seed)
    started_at = clock.now()
    incidents = tuple(c for c in args.incidents.split(",") if c) if args.incidents else ()
    unknown = [c for c in incidents if c not in COHORTS_BY_ID]
    if unknown:
        raise SystemExit(f"Unknown cohort(s): {', '.join(unknown)}. Known: {', '.join(COHORTS_BY_ID)}")
    sim = FleetSimulation.create(rng, started_at, incidents, args.first_incident_after, args.incident_gap,
                                 args.incident_minutes)
    publisher = Publisher()
    for topic, key, value in sim.static_records(started_at):
        publisher.produce(topic, key, value)
    history = list(sim.history(args.history_minutes, started_at))
    for topic, key, value in history:
        publisher.produce(topic, key, value)
    publisher.flush()
    LOG.info("Published the fleet state and %s history records (%s minutes)", len(history), args.history_minutes)
    for incident in sim.incidents:
        LOG.info("Incident planned on %s at %s UTC", incident.cohort_id, incident.starts_at.strftime("%H:%M:%S"))

    listener = ContainmentListener()
    listener.start()
    while True:
        now = clock.now()
        for topic, key, value in sim.tick(now, args.tick_seconds):
            publisher.produce(topic, key, value)
        while not listener.actions.empty():
            for topic, key, value in sim.apply_containment(listener.actions.get(), now):
                publisher.produce(topic, key, value)
        publisher.producer.poll(0)
        clock.sleep(args.tick_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description="QEWA synthetic connected-vehicle fleet")
    parser.add_argument("--seed", type=int, default=7, help="Random seed (same seed, same fleet and faults)")
    parser.add_argument("--history-minutes", type=int, default=30,
                        help="Minutes of baseline history to publish first (anomaly detection trains on 12+)")
    parser.add_argument("--incidents", default=",".join(DEFAULT_INCIDENTS),
                        help="Comma-separated cohort IDs that get an incident, in order; a cohort can repeat. "
                             "Empty: no incidents")
    parser.add_argument("--first-incident-after", type=float, default=2.0, help="Minutes until the first incident")
    parser.add_argument("--incident-gap", type=float, default=4.0, help="Minutes between incident starts")
    parser.add_argument("--incident-minutes", type=int, default=25, help="An uncontained incident ends after this")
    parser.add_argument("--tick-seconds", type=float, default=60 / TICKS_PER_MINUTE, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.history_minutes < 15:
        parser.error("--history-minutes must be at least 15 for the anomaly detection to train")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    run(args)


if __name__ == "__main__":
    main()

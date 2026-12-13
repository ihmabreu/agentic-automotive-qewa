"""Synthetic connected-vehicle fleet for QEWA (all data is invented).

  uv run qewa-simulator                       # 30 minutes of history, then live data and four incidents
  uv run qewa-simulator --seed 7 --first-incident-after 2 --incident-gap 4
  uv run qewa-simulator --incidents PHEV-HVB-B2207      # one incident only

Writes, with the Avro schemas that flink/01-source-tables.sql registered:
- vehicle_fault_events: fault codes from six fleet cohorts. Each cohort reports a steady baseline. An incident
  multiplies the fault rate of one cohort until a containment action arrives.
- fleet_cohorts, ota_campaigns, workshop_capacity, inventory, suppliers: the current state the agents query.
- parts_usage: daily workshop repairs (one minute stands for one day) for the PartsCast demand forecast.

It also reads containment_actions (the closed loop): an OTA hold pauses the rollout, a parts reservation lowers
the stock, and the fault rate of a contained cohort decays back to its baseline.
"""

from __future__ import annotations

import argparse
import logging
import math
import queue
import random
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


@dataclass(frozen=True)
class Cohort:
    cohort_id: str
    powertrain: str
    vehicle_model: str
    component: str
    cohort_attribute: str
    vehicles_in_field: int
    market_weights: dict[str, float]
    fault_codes: tuple[tuple[str, str], ...]
    repair_part_id: str | None = None
    software_version: str | None = None
    battery_batch: str | None = None
    supplier_lot: str | None = None
    # Markets where the vehicles that fail during an incident are, weighted (heat, salt, or one rollout region).
    incident_market_weights: dict[str, float] | None = None


MARKETS = {"PT": "Portugal", "ES": "Spain", "FR": "France", "DE": "Germany", "IT": "Italy"}
EU_SPREAD = {"DE": 0.32, "FR": 0.22, "IT": 0.18, "ES": 0.16, "PT": 0.12}

COHORTS: tuple[Cohort, ...] = (
    Cohort(
        "BEV-BMS-SW2431", "BEV", "Aurora EV", "Battery management system",
        "Battery management software 24.3.1 (over-the-air wave 3)", 5200, EU_SPREAD,
        (("BMS-417", "Cell balancing timeout after software update"),
         ("BMS-422", "State-of-charge plausibility error, charging stopped")),
        software_version="24.3.1",
    ),
    Cohort(
        "BEV-BMS-SW2424", "BEV", "Aurora EV", "Battery management system",
        "Battery management software 24.2.4", 12800, EU_SPREAD,
        (("BMS-104", "Cell voltage sensor out of range"), ("BMS-131", "Insulation monitoring warning")),
        software_version="24.2.4",
    ),
    Cohort(
        "PHEV-HVB-B2207", "PHEV", "Strata PHEV", "High-voltage battery", "Battery cell batch B-2207", 6200,
        EU_SPREAD,
        (("HVB-310", "Cell temperature above limit while charging"), ("HVB-315", "Cell voltage deviation in module 4")),
        repair_part_id="hv-battery-module", battery_batch="B-2207",
        incident_market_weights={"PT": 0.3, "ES": 0.35, "IT": 0.25, "FR": 0.07, "DE": 0.03},
    ),
    Cohort(
        "HEV-INV-CP118", "HEV", "Meridian Hybrid", "Inverter coolant pump", "Coolant pump supplier lot CP-118", 9800,
        EU_SPREAD,
        (("INV-208", "Inverter coolant flow low"), ("INV-211", "Inverter over-temperature, drive power reduced")),
        repair_part_id="inverter-coolant-pump", supplier_lot="CP-118",
    ),
    Cohort(
        "ICE-WIR-HL0925", "ICE", "Atlas 2.0 Petrol", "Body wiring harness", "Wiring harness lot HL-0925", 12500,
        EU_SPREAD,
        (("WIR-105", "Intermittent CAN bus communication loss"), ("WIR-112", "Rear lamp circuit open")),
        repair_part_id="wiring-harness-repair-kit", supplier_lot="HL-0925",
        incident_market_weights={"DE": 0.45, "FR": 0.35, "IT": 0.1, "ES": 0.06, "PT": 0.04},
    ),
    Cohort(
        "ICE-WIR-HL0811", "ICE", "Atlas 2.0 Petrol", "Body wiring harness", "Wiring harness lot HL-0811", 14100,
        EU_SPREAD,
        (("WIR-105", "Intermittent CAN bus communication loss"), ("WIR-118", "Door module connector corrosion")),
        repair_part_id="wiring-harness-repair-kit", supplier_lot="HL-0811",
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

BASELINE_FAULTS_PER_MINUTE = (3, 5)
INCIDENT_FAULTS_PER_MINUTE = (20, 28)
INCIDENT_VEHICLE_POOL = 70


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

    def intensity(self, now: datetime) -> float:
        """1.0 while the incident runs, decaying by half each minute after containment, 0 when over."""
        if now < self.starts_at or now >= self.starts_at + timedelta(minutes=self.max_minutes):
            return 0.0
        if self.contained_at is None or now < self.contained_at:
            return 1.0
        minutes_contained = (now - self.contained_at).total_seconds() / 60
        return 0.5 ** minutes_contained if minutes_contained < 5 else 0.0


@dataclass
class FleetSimulation:
    rng: random.Random
    started_at: datetime
    incidents: dict[str, Incident] = field(default_factory=dict)
    stock: dict[str, int] = field(default_factory=lambda: {p["part_id"]: p["on_hand"] for p in PARTS})
    ota_updated: int = OTA_START_UPDATED
    ota_status: str = "ROLLING_OUT"
    _minute_rates: dict[str, int] = field(default_factory=dict)
    _carry: dict[str, float] = field(default_factory=dict)
    _current_minute: datetime | None = None
    _incident_vins: dict[str, list[str]] = field(default_factory=dict)

    @classmethod
    def create(cls, rng: random.Random, started_at: datetime, incident_ids: tuple[str, ...],
               first_after: float, gap: float, max_minutes: int) -> FleetSimulation:
        sim = cls(rng=rng, started_at=started_at)
        for index, cohort_id in enumerate(incident_ids):
            starts_at = started_at + timedelta(minutes=first_after + index * gap)
            sim.incidents[cohort_id] = Incident(cohort_id, starts_at, max_minutes)
        return sim

    # ------------------------------------------------------------------ records

    def vin(self, cohort: Cohort) -> str:
        index = COHORTS.index(cohort)
        return f"QEW{cohort.powertrain[0]}{index}{self.rng.randint(10**11, 10**12 - 1)}"

    def incident_vin(self, cohort: Cohort) -> str:
        if cohort.cohort_id not in self._incident_vins:
            self._incident_vins[cohort.cohort_id] = [self.vin(cohort) for _ in range(INCIDENT_VEHICLE_POOL)]
        pool = self._incident_vins[cohort.cohort_id]
        return self.rng.choice(pool)

    def fault_event(self, cohort: Cohort, event_time: datetime, incident: bool) -> dict[str, Any]:
        weights = (cohort.incident_market_weights if incident and cohort.incident_market_weights
                   else cohort.market_weights)
        markets, shares = zip(*weights.items(), strict=True)
        code, description = (cohort.fault_codes[0] if incident and self.rng.random() < 0.7
                             else self.rng.choice(cohort.fault_codes))
        return {
            "event_id": str(uuid.UUID(int=self.rng.getrandbits(128))),
            "vin": self.incident_vin(cohort) if incident else self.vin(cohort),
            "cohort_id": cohort.cohort_id,
            "powertrain": cohort.powertrain,
            "vehicle_model": cohort.vehicle_model,
            "component": cohort.component,
            "fault_code": code,
            "fault_description": description,
            "software_version": cohort.software_version,
            "battery_batch": cohort.battery_batch,
            "supplier_lot": cohort.supplier_lot,
            "market": self.rng.choices(markets, weights=shares)[0],
            "odometer_km": self.rng.randint(1500, 85000),
            "event_time": event_time,
        }

    def cohort_record(self, cohort: Cohort, now: datetime) -> dict[str, Any]:
        in_field = self.ota_updated if cohort.cohort_id == "BEV-BMS-SW2431" else cohort.vehicles_in_field
        return {
            "cohort_id": cohort.cohort_id,
            "powertrain": cohort.powertrain,
            "vehicle_model": cohort.vehicle_model,
            "component": cohort.component,
            "cohort_attribute": cohort.cohort_attribute,
            "vehicles_in_field": in_field,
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
        quantity = max(0, part["daily_repairs"] + self.rng.choice((-1, 0, 0, 1)))
        return {"part_id": part["part_id"], "warehouse_id": WAREHOUSE_ID, "quantity": quantity,
                "usage_type": "WORKSHOP_REPAIR", "case_id": None, "event_time": event_time}

    # ------------------------------------------------------------------ history

    def history(self, minutes: int, now: datetime) -> Iterator[tuple[str, str | None, dict[str, Any]]]:
        """Baseline faults and workshop repairs for the last `minutes` minutes, in event-time order."""
        start = now.replace(second=0, microsecond=0) - timedelta(minutes=minutes)
        for bucket in range(minutes):
            minute_start = start + timedelta(minutes=bucket)
            events = []
            for cohort in COHORTS:
                for _ in range(self.rng.randint(*BASELINE_FAULTS_PER_MINUTE)):
                    offset = timedelta(seconds=self.rng.uniform(0, 59.9))
                    events.append(self.fault_event(cohort, minute_start + offset, incident=False))
            for event in sorted(events, key=lambda e: e["event_time"]):
                yield "vehicle_fault_events", None, event
            for part in PARTS:
                yield "parts_usage", None, self.parts_usage(part, minute_start + timedelta(seconds=30))

    # ------------------------------------------------------------------ live

    def tick(self, now: datetime, tick_seconds: float) -> list[tuple[str, str | None, dict[str, Any]]]:
        records: list[tuple[str, str | None, dict[str, Any]]] = []
        minute = now.replace(second=0, microsecond=0)
        if minute != self._current_minute:
            self._current_minute = minute
            records += self.new_minute(now)
        for cohort in COHORTS:
            per_tick = self._minute_rates[cohort.cohort_id] * tick_seconds / 60
            due = self._carry.get(cohort.cohort_id, 0.0) + per_tick
            count = math.floor(due)
            self._carry[cohort.cohort_id] = due - count
            incident = self.incidents.get(cohort.cohort_id)
            incident_share = 0.0
            if incident and self._minute_rates[cohort.cohort_id] > BASELINE_FAULTS_PER_MINUTE[1]:
                incident_share = 1 - BASELINE_FAULTS_PER_MINUTE[1] / self._minute_rates[cohort.cohort_id]
            for _ in range(count):
                event_time = now - timedelta(seconds=self.rng.uniform(0, tick_seconds * 0.9))
                is_incident = self.rng.random() < incident_share
                records.append(("vehicle_fault_events", None, self.fault_event(cohort, event_time, is_incident)))
        records.sort(key=lambda record: record[2].get("event_time", now))
        return records

    def new_minute(self, now: datetime) -> list[tuple[str, str | None, dict[str, Any]]]:
        records: list[tuple[str, str | None, dict[str, Any]]] = []
        for cohort in COHORTS:
            rate = self.rng.randint(*BASELINE_FAULTS_PER_MINUTE)
            incident = self.incidents.get(cohort.cohort_id)
            intensity = incident.intensity(now) if incident else 0.0
            if intensity > 0:
                if incident and incident.starts_at > now - timedelta(minutes=1) and incident.contained_at is None:
                    LOG.info("Incident running on cohort %s", cohort.cohort_id)
                rate = round(rate + intensity * (self.rng.randint(*INCIDENT_FAULTS_PER_MINUTE) - rate))
            self._minute_rates[cohort.cohort_id] = rate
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
        incident = self.incidents.get(cohort_id)
        if incident and incident.contained_at is None:
            incident.contained_at = now
        kind = action.get("containment_action")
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

    TOPICS = ("vehicle_fault_events", "fleet_cohorts", "ota_campaigns", "workshop_capacity", "inventory",
              "suppliers", "parts_usage")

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
    """Reads containment_actions from the end of the topic and hands each plan to the simulation."""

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
                             "auto.offset.reset": "latest", "isolation.level": "read_uncommitted"})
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
    incidents = tuple(args.incidents.split(",")) if args.incidents else ()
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
    for incident in sim.incidents.values():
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
                        help="Comma-separated cohort IDs that get an incident, in order. Empty: no incidents")
    parser.add_argument("--first-incident-after", type=float, default=2.0, help="Minutes until the first incident")
    parser.add_argument("--incident-gap", type=float, default=4.0, help="Minutes between incident starts")
    parser.add_argument("--incident-minutes", type=int, default=20, help="An uncontained incident ends after this")
    parser.add_argument("--tick-seconds", type=float, default=60 / TICKS_PER_MINUTE, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.history_minutes < 15:
        parser.error("--history-minutes must be at least 15 for the anomaly detection to train")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    run(args)


if __name__ == "__main__":
    main()

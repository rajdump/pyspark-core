"""Generate the RideEase fleet-system driver feeds from data/raw.

Reads ``data/raw/xml/drivers.xml``, ``data/raw/csv/trip.csv`` and
``data/raw/csv/trip_time.csv``. Writes daily driver feeds under
``data/raw/rideease_fleet/drivers/`` (``incremental``, ``cdc``, ``full``) and
``data/raw/rideease_fleet/assignments/``. Existing ``data/raw`` files are never changed.

Each driver's starting home_zone_id is the pickup zone of their earliest trip.
Phone numbers, status, audit timestamps, and the change events are scripted lab
values. All timestamps are UTC. Phone numbers use the 555-0100 to 555-0199
range reserved for fiction.

Run from the repository root:
    python scripts/generate_source_data.py
"""

import csv
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
RAW = REPO_ROOT / "data" / "raw"
OUT = RAW / "rideease_fleet"

FIRST_DAY = date(2026, 3, 1)
LAST_DAY = date(2026, 3, 14)
CUTOFF_HOUR = 23  # daily extraction cutoff, 23:00 UTC
FULL_EXTRACT_DAYS = [date(2026, 3, 7), date(2026, 3, 14)]

DRIVER_COLUMNS = [
    "driver_id", "driver_name", "license_number", "phone_number", "home_zone_id",
    "vehicle_make", "vehicle_model", "vehicle_year", "vehicle_body_type",
    "driver_status", "created_at", "updated_at",
]
CDC_COLUMNS = DRIVER_COLUMNS + ["op", "change_seq", "change_ts"]
ASSIGNMENT_COLUMNS = ["driver_id", "trip_id"]

# D011 joins on 5 March; every other driver exists before the first extract.
JOINERS = {"D011": datetime(2026, 3, 5, 8, 0)}

# Scripted change events: (time UTC, driver_id, op, changed values).
EVENTS = [
    (datetime(2026, 3, 5, 9, 0), "D010", "U", {"driver_status": "Suspended"}),
    (datetime(2026, 3, 5, 12, 0), "D006", "U", {"home_zone_id": 17}),
    (datetime(2026, 3, 7, 10, 0), "D002", "U", {"phone_number": "(646) 555-0123"}),
    (datetime(2026, 3, 7, 15, 0), "D002", "U", {"phone_number": "(646) 555-0132"}),
    (datetime(2026, 3, 8, 14, 30), "D003", "U", {
        "vehicle_make": "Honda", "vehicle_model": "City",
        "vehicle_year": 2023, "vehicle_body_type": "Sedan",
    }),
    (datetime(2026, 3, 9, 8, 0), "D010", "U", {"driver_status": "Active"}),
    (datetime(2026, 3, 10, 12, 0), "D006", "U", {"home_zone_id": 10}),
    (datetime(2026, 3, 11, 9, 0), "D006", "U", {"phone_number": "(917) 555-0146"}),
    (datetime(2026, 3, 12, 10, 0), "D008", "U", {"driver_status": "Departed"}),
    (datetime(2026, 3, 13, 11, 0), "D004", "D", {}),
]


def fmt(ts):
    return ts.strftime("%Y-%m-%d %H:%M:%S")


def cutoff(day):
    return datetime(day.year, day.month, day.day, CUTOFF_HOUR)


def days():
    day = FIRST_DAY
    while day <= LAST_DAY:
        yield day
        day += timedelta(days=1)


FEEDS = {
    "drivers": ("drivers/incremental", "drivers"),
    "drivers_cdc": ("drivers/cdc", "drivers_cdc"),
    "drivers_full": ("drivers/full", "drivers_full"),
    "assignments": ("assignments", "assignments"),
}


def day_path(feed, day):
    folder, prefix = FEEDS[feed]
    dated = OUT / folder / f"{day:%Y}" / f"{day:%m}" / f"{day:%d}"
    return dated / f"{prefix}_{day:%Y%m%d}_{CUTOFF_HOUR:02d}00.csv"


def write_csv(path, columns, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({c: row[c] for c in columns})
    return len(rows)


def load_raw():
    trip_time = {}
    with (RAW / "csv" / "trip_time.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            trip_time[int(r["trip_id"])] = datetime.fromisoformat(r["trip_date"]).replace(
                hour=int(r["hour_of_day"])
            )
    with (RAW / "csv" / "zone_lookup.csv").open(encoding="utf-8") as f:
        zone_ids = {int(r["location_id"]) for r in csv.DictReader(f)}
    pickup_zone = {}
    with (RAW / "csv" / "trip.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            pickup_zone[int(r["trip_id"])] = int(r["pickup_location_id"])

    drivers, assignments = {}, []
    for number, d in enumerate(ET.parse(RAW / "xml" / "drivers.xml").getroot(), start=1):
        driver_id = d.findtext("driver_id")
        trip_ids = [int(t.text) for t in d.find("trips_assigned")]
        first_trip = min(trip_ids, key=lambda t: trip_time[t])
        vehicle = d.find("vehicle")
        created = JOINERS.get(driver_id, datetime(2026, 2, 2 * number, 9, 0))
        drivers[driver_id] = {
            "driver_id": driver_id,
            "driver_name": d.findtext("name"),
            "license_number": d.findtext("license_number"),
            "phone_number": f"(212) 555-01{number:02d}",
            "home_zone_id": pickup_zone[first_trip],
            "vehicle_make": vehicle.findtext("make"),
            "vehicle_model": vehicle.findtext("model"),
            "vehicle_year": int(vehicle.findtext("year")),
            "vehicle_body_type": vehicle.findtext("body_type"),
            "driver_status": "Active",
            "created_at": created,
            "updated_at": created,
        }
        assignments += [{"driver_id": driver_id, "trip_id": t} for t in trip_ids]
    return drivers, assignments, trip_time, zone_ids


def build_cdc(drivers):
    """All changes in event order: initial inserts, joiners, then scripted events."""
    changes = []
    for row in sorted(drivers.values(), key=lambda r: (r["created_at"], r["driver_id"])):
        changes.append((row["created_at"], row["driver_id"], "I", dict(row)))
    state = {k: dict(v) for k, v in drivers.items()}
    for ts, driver_id, op, values in EVENTS:
        if op == "D":
            changes.append((ts, driver_id, "D", dict(state.pop(driver_id))))
        else:
            state[driver_id].update(values, updated_at=ts)
            changes.append((ts, driver_id, "U", dict(state[driver_id])))
    changes.sort(key=lambda c: (c[0], c[1]))
    cdc = []
    for seq, (ts, _, op, values) in enumerate(changes, start=1):
        cdc.append({**values, "op": op, "change_seq": seq, "change_ts": ts})
    return cdc


def state_as_of(cdc, as_of):
    state = {}
    for c in cdc:
        if c["change_ts"] > as_of:
            break
        if c["op"] == "D":
            state.pop(c["driver_id"])
        else:
            state[c["driver_id"]] = {k: c[k] for k in DRIVER_COLUMNS}
    return state


def window(day):
    end = cutoff(day)
    start = datetime.min if day == FIRST_DAY else cutoff(day - timedelta(days=1))
    return start, end


def as_text(row, columns):
    return {c: fmt(row[c]) if isinstance(row[c], datetime) else row[c] for c in columns}


def validate(cdc, daily, full, assignments, trip_time, zone_ids):
    seqs = [c["change_seq"] for c in cdc]
    assert seqs == list(range(1, len(cdc) + 1)), "change_seq must be 1..N"
    pairs = zip(cdc, cdc[1:], strict=False)
    assert all(a["change_ts"] <= b["change_ts"] for a, b in pairs), "CDC out of order"
    for day, rows in daily.items():
        start, end = window(day)
        ids = [r["driver_id"] for r in rows]
        assert len(ids) == len(set(ids)), f"duplicate driver_id in daily file {day}"
        assert all(start < r["updated_at"] <= end for r in rows), f"updated_at outside window {day}"
    for day, rows in full.items():
        ids = [r["driver_id"] for r in rows]
        assert len(ids) == len(set(ids)), f"duplicate driver_id in full extract {day}"
    for ts, driver_id, op, values in EVENTS:
        hits = [c for c in cdc if c["change_ts"] == ts and c["driver_id"] == driver_id]
        assert len(hits) == 1 and hits[0]["op"] == op, f"event not applied: {driver_id} {ts}"
        assert all(hits[0][k] == v for k, v in values.items()), f"wrong values: {driver_id} {ts}"
        if op == "D":
            before = state_as_of(cdc, ts - timedelta(seconds=1))[driver_id]
            assert {k: hits[0][k] for k in DRIVER_COLUMNS} == before, (
                f"D row for {driver_id} does not carry the last known values"
            )
    assert all(c["home_zone_id"] in zone_ids for c in cdc), "home_zone_id not in zone_lookup"
    for day, rows in daily.items():
        start, end = window(day)
        expected = {}
        for c in cdc:
            if start < c["change_ts"] <= end:
                if c["op"] == "D":
                    expected.pop(c["driver_id"], None)
                else:
                    expected[c["driver_id"]] = {k: c[k] for k in DRIVER_COLUMNS}
        assert rows == sorted(expected.values(), key=lambda r: r["driver_id"]), (
            f"daily file {day} does not match the CDC replay"
        )
    trip_ids = sorted(a["trip_id"] for a in assignments)
    assert trip_ids == list(range(1, 101)), "each trip 1-100 must be assigned exactly once"
    for a in assignments:
        trip_ts = trip_time[a["trip_id"]]
        driver = state_as_of(cdc, trip_ts).get(a["driver_id"])
        assert driver is not None, f"trip {a['trip_id']}: driver {a['driver_id']} does not exist"
        assert driver["driver_status"] == "Active", f"trip {a['trip_id']}: driver not Active"


def read_rows(path):
    with path.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def read_back(daily, cdc_by_day, full, assignments, trip_time):
    """Re-read every written file and compare it with what was generated."""
    written_pairs = []
    for day in days():
        assert read_rows(day_path("drivers", day)) == [
            {k: str(v) for k, v in as_text(r, DRIVER_COLUMNS).items()} for r in daily[day]
        ], f"drivers file {day} differs after writing"
        assert read_rows(day_path("drivers_cdc", day)) == [
            {k: str(v) for k, v in as_text(r, CDC_COLUMNS).items()} for r in cdc_by_day[day]
        ], f"drivers_cdc file {day} differs after writing"
        for a in read_rows(day_path("assignments", day)):
            assert trip_time[int(a["trip_id"])].date() == day, f"assignment in wrong file {day}"
            written_pairs.append((a["driver_id"], int(a["trip_id"])))
    expected_pairs = sorted((a["driver_id"], a["trip_id"]) for a in assignments)
    assert sorted(written_pairs) == expected_pairs, "assignment files do not match drivers.xml"
    for day, rows in full.items():
        assert read_rows(day_path("drivers_full", day)) == [
            {k: str(v) for k, v in as_text(r, DRIVER_COLUMNS).items()} for r in rows
        ], f"drivers_full file {day} differs after writing"


def main():
    drivers, assignments, trip_time, zone_ids = load_raw()
    cdc = build_cdc(drivers)

    daily, cdc_by_day = {}, {}
    for day in days():
        start, end = window(day)
        day_changes = [c for c in cdc if start < c["change_ts"] <= end]
        cdc_by_day[day] = day_changes
        latest = {}
        for c in day_changes:
            if c["op"] == "D":
                latest.pop(c["driver_id"], None)
            else:
                latest[c["driver_id"]] = {k: c[k] for k in DRIVER_COLUMNS}
        daily[day] = sorted(latest.values(), key=lambda r: r["driver_id"])
    full = {
        day: sorted(state_as_of(cdc, cutoff(day)).values(), key=lambda r: r["driver_id"])
        for day in FULL_EXTRACT_DAYS
    }
    validate(cdc, daily, full, assignments, trip_time, zone_ids)

    counts = []
    for day in days():
        n_daily = write_csv(day_path("drivers", day), DRIVER_COLUMNS,
                            [as_text(r, DRIVER_COLUMNS) for r in daily[day]])
        n_cdc = write_csv(day_path("drivers_cdc", day), CDC_COLUMNS,
                          [as_text(r, CDC_COLUMNS) for r in cdc_by_day[day]])
        day_assign = sorted(
            (a for a in assignments if trip_time[a["trip_id"]].date() == day),
            key=lambda a: a["trip_id"],
        )
        n_assign = write_csv(day_path("assignments", day),
                             ASSIGNMENT_COLUMNS, day_assign)
        counts.append((day, n_daily, n_cdc, n_assign))
    for day, rows in full.items():
        write_csv(day_path("drivers_full", day), DRIVER_COLUMNS,
                  [as_text(r, DRIVER_COLUMNS) for r in rows])

    read_back(daily, cdc_by_day, full, assignments, trip_time)

    print("day         daily  cdc  assignments")
    for day, n_daily, n_cdc, n_assign in counts:
        print(f"{day}  {n_daily:5}  {n_cdc:3}  {n_assign:11}")
    print("totals     ", sum(c[1] for c in counts), sum(c[2] for c in counts),
          sum(c[3] for c in counts))
    for day, rows in full.items():
        print(f"full extract {day}: {len(rows)} rows")
    print("All validations passed.")


if __name__ == "__main__":
    main()

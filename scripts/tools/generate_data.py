"""Generates the LintasJatim sample datasets (deterministic, seed 2027).

    python scripts/tools/generate_data.py --out data --days 30 --trips-per-day 2000

Outputs (CSV, header row):
    data/routes.csv, data/stops.csv, data/fleet.csv, data/taps/taps_2026-11.csv
The tap file intentionally contains dirty records that the Glue ETL job must clean:
duplicates, empty card_id, unparseable tap_time, negative amount, unknown stop_id,
and IN taps without a matching OUT tap.
"""
import argparse
import csv
import os
import random
from datetime import datetime, timedelta

ROUTES = [
    ("K1", "Purabaya - Tanjung Perak", "Surabaya", 21.5),
    ("K2", "Sidoarjo - Gresik", "Sidoarjo-Gresik", 38.0),
    ("K3", "Bangkalan - Joyoboyo", "Bangkalan-Surabaya", 32.4),
    ("K4", "Mojokerto - Bungurasih", "Mojokerto-Sidoarjo", 41.8),
    ("K5", "Lamongan - Benowo", "Lamongan-Surabaya", 45.2),
]
STOP_NAMES = {
    "K1": ["Terminal Purabaya", "Bundaran Waru", "Margorejo", "Royal Plaza", "Darmo", "Urip Sumoharjo",
           "Tunjungan", "Siola", "Pasar Turi", "Jembatan Merah", "Kalimas", "Tanjung Perak"],
    "K2": ["Alun-alun Sidoarjo", "Gedangan", "Aloha", "Bandara Juanda", "Waru", "Kebraon", "Wiyung",
           "Lakarsantri", "Menganti", "Kebomas", "Pasar Gresik", "Terminal Bunder"],
    "K3": ["Terminal Bangkalan", "Burneh", "Suramadu Madura", "Suramadu Surabaya", "Kenjeran", "Kapas Krampung",
           "Tambaksari", "Gubeng", "Keputran", "Joyoboyo"],
    "K4": ["Terminal Kertajaya", "Sooko", "Trowulan", "Mojoagung", "Krian", "Balongbendo",
           "Tarik", "Taman", "Bungurasih"],
    "K5": ["Terminal Lamongan", "Deket", "Pucuk", "Duduksampeyan", "Manyar", "Kebomas Barat",
           "Romokalisari", "Benowo"],
}
CARD_TYPES = [("UMUM", 0.60, 5000), ("PELAJAR", 0.30, 2000), ("LANSIA", 0.10, 0)]
HOUR_WEIGHTS = {5: 3, 6: 10, 7: 12, 8: 8, 9: 4, 10: 3, 11: 3, 12: 4, 13: 4, 14: 4, 15: 6, 16: 10, 17: 11,
                18: 7, 19: 4, 20: 2, 21: 1}


def pick_card_type(rng):
    r, acc = rng.random(), 0.0
    for name, weight, fare in CARD_TYPES:
        acc += weight
        if r <= acc:
            return name, fare
    return CARD_TYPES[0][0], CARD_TYPES[0][2]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--trips-per-day", type=int, default=2000)
    ap.add_argument("--start", default="2026-11-01")
    args = ap.parse_args()
    rng = random.Random(2027)
    os.makedirs(os.path.join(args.out, "taps"), exist_ok=True)

    with open(os.path.join(args.out, "routes.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["route_id", "route_name", "corridor", "length_km", "headway_min"])
        for rid, name, corridor, km in ROUTES:
            w.writerow([rid, name, corridor, km, rng.choice([10, 12, 15])])

    stops = {}
    with open(os.path.join(args.out, "stops.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["stop_id", "stop_name", "route_id", "stop_sequence", "lat", "lon"])
        for rid, *_ in ROUTES:
            stops[rid] = []
            lat, lon = -7.25 + rng.uniform(-0.25, 0.1), 112.73 + rng.uniform(-0.3, 0.3)
            for seq, name in enumerate(STOP_NAMES[rid], start=1):
                sid = f"{rid}-{seq:02d}"
                lat += rng.uniform(-0.02, 0.02)
                lon += rng.uniform(-0.02, 0.02)
                stops[rid].append(sid)
                w.writerow([sid, name, rid, seq, round(lat, 6), round(lon, 6)])

    buses = []
    with open(os.path.join(args.out, "fleet.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["bus_id", "route_id", "capacity", "depot", "year"])
        for rid, *_ in ROUTES:
            for i in range(1, 7):
                bid = f"LJ-{rid}-{i:02d}"
                cap = rng.choice([40, 60, 80])
                buses.append((bid, rid))
                w.writerow([bid, rid, cap, rng.choice(["Depo Purabaya", "Depo Gresik", "Depo Bangkalan"]),
                            rng.choice([2021, 2022, 2023, 2024])])

    cards = [f"C{n:07d}" for n in range(1, 9001)]
    card_type = {c: pick_card_type(rng) for c in cards}
    hours = list(HOUR_WEIGHTS)
    weights = list(HOUR_WEIGHTS.values())
    start = datetime.strptime(args.start, "%Y-%m-%d")
    tap_no = 0
    rows = []
    for d in range(args.days):
        day = start + timedelta(days=d)
        factor = 0.55 if day.weekday() >= 5 else 1.0
        for _ in range(int(args.trips_per_day * factor)):
            rid = rng.choices([r[0] for r in ROUTES], weights=[30, 22, 18, 16, 14])[0]
            route_stops = stops[rid]
            a, b = sorted(rng.sample(range(len(route_stops)), 2))
            if rng.random() < 0.5:
                a, b = b, a
            hour = rng.choices(hours, weights=weights)[0]
            t_in = day.replace(hour=hour, minute=rng.randrange(60), second=rng.randrange(60))
            t_out = t_in + timedelta(minutes=abs(b - a) * rng.uniform(3, 6) + rng.uniform(1, 4))
            card = rng.choice(cards)
            ctype, fare = card_type[card]
            bus = rng.choice([x for x in buses if x[1] == rid])[0]
            tap_no += 1
            rows.append([f"T{tap_no:09d}", card, ctype, rid, route_stops[a], "IN",
                         t_in.strftime("%Y-%m-%d %H:%M:%S"), bus, fare])
            if rng.random() > 0.02:  # 2 % never tap out
                tap_no += 1
                rows.append([f"T{tap_no:09d}", card, ctype, rid, route_stops[b], "OUT",
                             t_out.strftime("%Y-%m-%d %H:%M:%S"), bus, 0])

    # dirty records
    for row in rng.sample(rows, int(len(rows) * 0.01)):
        rows.append(list(row))                    # exact duplicates
    for row in rng.sample(rows, int(len(rows) * 0.005)):
        row[1] = ""                               # empty card_id
    for row in rng.sample(rows, int(len(rows) * 0.003)):
        row[6] = "31/11/2026 25:61"               # unparseable time
    for row in rng.sample(rows, int(len(rows) * 0.002)):
        row[8] = -abs(int(row[8]) or 5000)        # negative amount
    for row in rng.sample(rows, int(len(rows) * 0.003)):
        row[4] = f"{row[3]}-99"                   # unknown stop
    rows.sort(key=lambda r: r[6])

    path = os.path.join(args.out, "taps", f"taps_{args.start[:7]}.csv")
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["tap_id", "card_id", "card_type", "route_id", "stop_id", "tap_type", "tap_time", "bus_id",
                    "amount"])
        w.writerows(rows)
    print(f"{len(rows)} taps written to {path}")


if __name__ == "__main__":
    main()

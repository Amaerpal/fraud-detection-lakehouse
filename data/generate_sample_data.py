"""Generate a synthetic card transaction feed with injected fraud patterns.

All data is fake. Run: python data/generate_sample_data.py --rows 50000 --out data/sample
"""
import argparse
import csv
import math
import os
import random
import uuid
from datetime import datetime, timedelta

CATEGORIES = ["grocery", "fuel", "electronics", "travel", "restaurants", "luxury", "utilities"]
CITIES = {
    "US": [(40.71, -74.00), (34.05, -118.24), (41.88, -87.63)],
    "GB": [(51.50, -0.12), (53.48, -2.24)],
    "DE": [(52.52, 13.40), (48.13, 11.58)],
    "IN": [(28.61, 77.20), (19.07, 72.87), (12.97, 77.59)],
}
CURRENCY = {"US": "USD", "GB": "GBP", "DE": "EUR", "IN": "INR"}


def build_customers(n, rng):
    customers = []
    for i in range(n):
        country = rng.choice(list(CITIES))
        customers.append(
            {"customer_id": f"C{i:05d}", "card_id": f"CARD{i:05d}", "country": country,
             "home": rng.choice(CITIES[country]), "avg": rng.uniform(15, 150)}
        )
    return customers


def jitter(point, rng, km=15):
    d = km / 111.0
    return round(point[0] + rng.uniform(-d, d), 5), round(point[1] + rng.uniform(-d, d), 5)


def generate(rows, seed=42):
    rng = random.Random(seed)
    customers = build_customers(max(200, rows // 60), rng)
    start = datetime(2026, 1, 1)
    for _ in range(rows):
        c = rng.choice(customers)
        ts = start + timedelta(seconds=rng.randint(0, 60 * 86400))
        lat, lon = jitter(c["home"], rng)
        amount = round(rng.lognormvariate(math.log(c["avg"]), 0.6), 2)
        channel = rng.choices(["POS", "ECOM", "ATM", "MOBILE"], [50, 30, 10, 10])[0]
        country, fraud = c["country"], 0
        roll = rng.random()
        if roll < 0.012:  # card testing / large spend
            amount, fraud = round(rng.uniform(2500, 9000), 2), 1
            channel = "ECOM"
        elif roll < 0.020:  # foreign, far from home
            country = rng.choice([k for k in CITIES if k != c["country"]])
            lat, lon = jitter(rng.choice(CITIES[country]), rng)
            fraud = 1
        yield {
            "transaction_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "card_id": c["card_id"], "customer_id": c["customer_id"],
            "merchant_id": f"M{rng.randint(1, 800):04d}", "merchant_category": rng.choice(CATEGORIES),
            "amount": amount, "currency": CURRENCY[c["country"]],
            "event_time": ts.strftime("%Y-%m-%d %H:%M:%S"), "channel": channel,
            "country": country, "latitude": lat, "longitude": lon, "is_fraud_label": fraud,
        }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=50000)
    p.add_argument("--out", default="data/sample")
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    path = os.path.join(a.out, "transactions.csv")
    with open(path, "w", newline="") as f:
        w = None
        for row in generate(a.rows):
            if w is None:
                w = csv.DictWriter(f, fieldnames=list(row))
                w.writeheader()
            w.writerow(row)
    print(f"wrote {a.rows} rows to {path}")


if __name__ == "__main__":
    main()

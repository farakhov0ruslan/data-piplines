import pandas as pd
import numpy as np
import os
from faker import Faker

TOTAL_ROWS = 30_000_000
CHUNK = 1_000_000
OUT = "results/data.csv"

fake = Faker("ru_RU")
Faker.seed(42)
rng = np.random.default_rng(42)

CITIES = [fake.city() for _ in range(15)]
DISTRICTS = [fake.city_suffix() + " " + fake.street_title() for _ in range(20)]
ADDRESSES = [fake.street_address() for _ in range(500)]
NAMES = [fake.name() for _ in range(300)]
PHONES = [fake.phone_number() for _ in range(300)]
STATUSES = ["продажа", "аренда", "сдано", "бронь", "снято"]
DESCRIPTIONS = [fake.paragraph(nb_sentences=5) for _ in range(1000)]

os.makedirs("results", exist_ok=True)

header = True
for start in range(0, TOTAL_ROWS, CHUNK):
    n = min(CHUNK, TOTAL_ROWS - start)
    floors = rng.integers(1, 26, size=n)
    total_floors = np.maximum(floors, rng.integers(5, 26, size=n))

    df = pd.DataFrame({
        "id": np.arange(start, start + n),
        "city": rng.choice(CITIES, n),
        "district": rng.choice(DISTRICTS, n),
        "address": rng.choice(ADDRESSES, n),
        "rooms": rng.integers(1, 6, size=n),
        "area": np.round(rng.uniform(18.0, 150.0, n), 1),
        "floor": floors,
        "total_floors": total_floors,
        "price": rng.integers(1_500_000, 30_000_000, size=n),
        "year_built": rng.integers(1960, 2025, size=n),
        "status": rng.choice(STATUSES, n),
        "description": rng.choice(DESCRIPTIONS, n),
        "seller_name": rng.choice(NAMES, n),
        "seller_phone": rng.choice(PHONES, n),
    })

    df.to_csv(OUT, mode="a", header=header, index=False)
    header = False
    done = start + n
    print(f"{done}/{TOTAL_ROWS}")

size_gb = os.path.getsize(OUT) / (1024**3)
print(f"csv готов: {size_gb:.1f} GB")

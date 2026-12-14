import csv
import random
from pathlib import Path


def generate(root: Path, rows: int = 100_000, merchants: int = 1000, seed: int = 42):
    if rows < 1 or merchants < 2:
        raise ValueError('rows must be positive; merchants must be at least two')
    root.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    with (root / 'merchants.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['merchant_id', 'category'])
        writer.writerows((i, f'category_{i % 20:02}') for i in range(merchants))
    with (root / 'payments.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['payment_id', 'merchant_id', 'day', 'amount_vnd', 'status'])
        for i in range(rows):
            merchant = 0 if rng.random() < 0.7 else rng.randrange(1, merchants)
            writer.writerow((i, merchant, rng.randrange(1, 31), rng.randrange(1, 10001)*1000,
                             'SUCCESS' if rng.random() < 0.95 else 'FAILED'))
    return {'rows': rows, 'merchants': merchants, 'seed': seed}

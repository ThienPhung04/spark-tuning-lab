import csv
import sqlite3
import statistics
from time import perf_counter

QUERY = '''SELECT COUNT(*), COALESCE(SUM(amount_vnd), 0) FROM payment
           WHERE merchant_id = ? AND day BETWEEN ? AND ? AND status = 'SUCCESS' '''
PARAMS = (1, 10, 20)


def measure(conn, repeats):
    plan = [r[3] for r in conn.execute('EXPLAIN QUERY PLAN ' + QUERY, PARAMS)]
    result = conn.execute(QUERY, PARAMS).fetchone()  # warmup
    times = []
    for _ in range(repeats):
        start = perf_counter()
        observed = conn.execute(QUERY, PARAMS).fetchone()
        times.append(perf_counter() - start)
        if observed != result:
            raise AssertionError('unstable query result')
    return {'plan': plan, 'result': list(result), 'median_seconds': statistics.median(times), 'samples_seconds': times}


def benchmark(root, repeats=5):
    if repeats < 1:
        raise ValueError('repeats must be positive')
    with sqlite3.connect(':memory:') as conn:
        conn.execute('CREATE TABLE payment(payment_id INTEGER PRIMARY KEY, merchant_id INTEGER, day INTEGER, amount_vnd INTEGER, status TEXT)')
        with (root / 'payments.csv').open(newline='', encoding='utf-8') as f:
            rows = csv.DictReader(f)
            conn.executemany('INSERT INTO payment VALUES (?,?,?,?,?)',
                             ((r['payment_id'], r['merchant_id'], r['day'], r['amount_vnd'], r['status']) for r in rows))
        count, hot = conn.execute('SELECT COUNT(*), SUM(merchant_id=0) FROM payment').fetchone()
        baseline = measure(conn, repeats)
        start = perf_counter()
        conn.execute('CREATE INDEX ix_payment_lookup ON payment(merchant_id, status, day, amount_vnd)')
        index_seconds = perf_counter() - start
        optimized = measure(conn, repeats)
        if baseline['result'] != optimized['result']:
            raise AssertionError('index changed query result')
        return {'engine': 'sqlite-memory', 'rows': count, 'hot_key_rows': hot,
                'query': QUERY.strip(), 'parameters': list(PARAMS), 'baseline': baseline,
                'optimized': optimized, 'index_build_seconds': index_seconds, 'results_equal': True,
                'speedup': baseline['median_seconds'] / optimized['median_seconds']}

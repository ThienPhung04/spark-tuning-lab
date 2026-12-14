import csv
import hashlib
import importlib.util
import pytest
from spark_tuning.data import generate
from spark_tuning.local import benchmark


def test_deterministic(tmp_path):
    a, b = tmp_path/'a', tmp_path/'b'
    generate(a, 1000, seed=5); generate(b, 1000, seed=5)
    assert hashlib.sha256((a/'payments.csv').read_bytes()).digest() == hashlib.sha256((b/'payments.csv').read_bytes()).digest()


def test_skew_and_integrity(tmp_path):
    generate(tmp_path, 10000, 100)
    with (tmp_path/'payments.csv').open() as f:
        rows = list(csv.DictReader(f))
    assert len({r['payment_id'] for r in rows}) == 10000
    assert all(0 <= int(r['merchant_id']) < 100 and int(r['amount_vnd']) > 0 for r in rows)
    assert 0.65 < sum(r['merchant_id'] == '0' for r in rows)/len(rows) < 0.75


def test_index_equivalence_and_plan(tmp_path):
    generate(tmp_path, 10000, 10)
    report = benchmark(tmp_path, 2)
    assert report['results_equal'] and report['baseline']['result'] == report['optimized']['result']
    assert 'SCAN' in ' '.join(report['baseline']['plan'])
    assert 'ix_payment_lookup' in ' '.join(report['optimized']['plan'])
    assert report['rows'] == 10000 and len(report['optimized']['samples_seconds']) == 2


@pytest.mark.parametrize('rows,merchants', [(0, 10), (-1, 10), (10, 1)])
def test_invalid_generation(tmp_path, rows, merchants):
    with pytest.raises(ValueError):
        generate(tmp_path, rows, merchants)


def test_invalid_repeats(tmp_path):
    with pytest.raises(ValueError):
        benchmark(tmp_path, 0)


@pytest.mark.skipif(importlib.util.find_spec('pyspark') is None, reason='optional Spark runtime not installed')
def test_spark_equivalence(tmp_path):
    from spark_tuning.spark_lab import compare
    generate(tmp_path, 2000, 20)
    report = compare(tmp_path, 1, 4)
    assert all(e['results_equal'] for e in report['experiments'])

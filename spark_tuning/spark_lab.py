import statistics
from pathlib import Path
from uuid import uuid4
from .event_metrics import summarize
from time import perf_counter


def compare(root, repeats=3, partitions=8):
    if repeats < 1 or partitions < 2:
        raise ValueError('repeats must be positive; partitions must be at least two')
    from pyspark.sql import SparkSession, functions as F
    log_dir=(Path(root)/"event-logs"/uuid4().hex).resolve(); log_dir.mkdir(parents=True)
    spark = (SparkSession.builder.master('local[2]').appName('spark-tuning-lab')
             .config('spark.sql.shuffle.partitions', str(partitions))
             .config('spark.sql.adaptive.enabled', 'false')
             .config('spark.sql.autoBroadcastJoinThreshold', '-1')
             .config('spark.ui.enabled', 'true').config('spark.eventLog.enabled','true')
             .config('spark.eventLog.compress','false').config('spark.eventLog.dir',log_dir.as_uri()).getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        payments = spark.read.option('header', True).schema(
            'payment_id long, merchant_id int, day int, amount_vnd long, status string').csv(str(root / 'payments.csv')).cache()
        merchants = spark.read.option('header', True).schema('merchant_id int, category string').csv(str(root / 'merchants.csv')).cache()
        count = payments.count()
        merchants.count()
        successful = payments.where(F.col('status') == 'SUCCESS')
        def joined(broadcast):
            dim = F.broadcast(merchants) if broadcast else merchants.hint('MERGE')
            return (successful.join(dim, 'merchant_id').groupBy('category')
                    .agg(F.count('*').alias('n'), F.sum('amount_vnd').alias('amount')))
        def grouped(salted):
            if not salted:
                return successful.groupBy('merchant_id').agg(F.count('*').alias('n'), F.sum('amount_vnd').alias('amount'))
            partial = (successful.withColumn('salt', F.pmod('payment_id', F.lit(partitions)))
                       .groupBy('merchant_id', 'salt').agg(F.count('*').alias('n'), F.sum('amount_vnd').alias('amount')))
            return partial.groupBy('merchant_id').agg(F.sum('n').alias('n'), F.sum('amount').alias('amount'))
        def experiment(name, factory, adaptive=False):
            spark.conf.set("spark.sql.adaptive.enabled",str(adaptive).lower())
            spark.sparkContext.setJobGroup(name+"-warmup",name)
            q = factory()
            expected = sorted(tuple(r) for r in q.collect())
            plan = q._jdf.queryExecution().executedPlan().toString()
            times = []
            for trial in range(repeats):
                spark.sparkContext.setJobGroup(f"{name}-trial-{trial}",name)
                q = factory()
                start = perf_counter()
                result = sorted(tuple(r) for r in q.collect())
                times.append(perf_counter() - start)
                if expected != result:
                    raise AssertionError(f'{name}: unstable results')
            return expected, {'name': name, 'median_seconds': statistics.median(times),
                              'samples_seconds': times, 'physical_plan': plan, 'output_rows': len(expected)}
        results = []
        for name, base, opt in [('join', lambda: joined(False), lambda: joined(True)),
                                 ('aggregation', lambda: grouped(False), lambda: grouped(True))]:
            a, baseline = experiment(name + '_baseline', base)
            b, optimized = experiment(name + '_candidate', opt)
            if a != b:
                raise AssertionError(f'{name}: result mismatch')
            results.append({'experiment': name, 'baseline': baseline, 'candidate': optimized,
                            'results_equal': True, 'speedup': baseline['median_seconds']/optimized['median_seconds']})
        a,baseline=experiment("aqe_off",lambda:joined(False),False)
        b,candidate=experiment("aqe_on",lambda:joined(False),True)
        if a!=b: raise AssertionError("AQE result mismatch")
        results.append({"experiment":"aqe","baseline":baseline,"candidate":candidate,"results_equal":True,"speedup":baseline["median_seconds"]/candidate["median_seconds"]})
        report={'engine': 'pyspark', 'spark_version': spark.version, 'rows': count,
                'shuffle_partitions': partitions, 'experiments': results, "event_log":str(log_dir)}
    finally:
        spark.stop()
    all_metrics=summarize(log_dir)
    for experiment in report["experiments"]:
        for side in ("baseline","candidate"):
            sample=experiment[side]
            sample["task_metrics"]=[all_metrics.get(f'{sample["name"]}-trial-{i}') for i in range(repeats)]
    return report

import json
from spark_tuning.event_metrics import summarize


def test_event_log_metrics(tmp_path):
    records=[{"Event":"SparkListenerJobStart","Properties":{"spark.jobGroup.id":"trial"},"Stage IDs":[1]},
      {"Event":"SparkListenerTaskEnd","Stage ID":1,"Stage Attempt ID":0,"Task Info":{"Index":0,"Launch Time":10,"Finish Time":30},"Task End Reason":{"Reason":"Success"},"Task Metrics":{"Shuffle Read Metrics":{"Remote Bytes Read":20,"Local Bytes Read":3},"Shuffle Write Metrics":{"Shuffle Bytes Written":9},"Disk Bytes Spilled":5,"Peak Execution Memory":50}}]
    (tmp_path/"events").write_text("\n".join(map(json.dumps,records)))
    m=summarize(tmp_path)["trial"]
    assert m["shuffle_read_bytes"]==23 and m["disk_spill_bytes"]==5 and m["p95_task_duration_ms"]==20

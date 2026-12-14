import json
import math
from pathlib import Path
from collections import defaultdict


def summarize(log_dir):
    """Attribute successful task attempts to job groups; shared stages may appear in several groups."""
    groups=defaultdict(set); tasks={}; failed=defaultdict(int)
    for path in sorted(Path(log_dir).rglob("*")):
        if not path.is_file() or path.name.startswith(".") or path.name.endswith(".crc"): continue
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                try: e=json.loads(line)
                except (ValueError,UnicodeError): continue
                if e.get("Event")=="SparkListenerJobStart":
                    group=(e.get("Properties") or {}).get("spark.jobGroup.id")
                    if group: groups[group].update(e.get("Stage IDs",[]))
                elif e.get("Event")=="SparkListenerTaskEnd":
                    stage=e["Stage ID"]; info=e.get("Task Info",{}); reason=e.get("Task End Reason",{}).get("Reason")
                    if reason!="Success": failed[stage]+=1; continue
                    key=(stage,e.get("Stage Attempt ID",0),info.get("Index",info.get("Task ID")))
                    tasks.setdefault(key,(info,e.get("Task Metrics") or {}))
    result={}
    for group,stages in groups.items():
        durations=[]; read=write=disk=memory=peak=0
        for (stage,attempt,index),(info,m) in tasks.items():
            if stage not in stages: continue
            durations.append(max(0,info.get("Finish Time",0)-info.get("Launch Time",0)))
            sr=m.get("Shuffle Read Metrics") or {}; sw=m.get("Shuffle Write Metrics") or {}
            read+=sr.get("Remote Bytes Read",0)+sr.get("Local Bytes Read",0)
            write+=sw.get("Shuffle Bytes Written",0); disk+=m.get("Disk Bytes Spilled",0); memory+=m.get("Memory Bytes Spilled",0); peak=max(peak,m.get("Peak Execution Memory",0))
        durations.sort()
        result[group]={"successful_task_attempts":len(durations),"failed_task_attempts":sum(failed[s] for s in stages),"shuffle_read_bytes":read,"shuffle_write_bytes":write,"disk_spill_bytes":disk,"memory_spill_bytes":memory,"max_task_peak_execution_memory_bytes":peak,"p95_task_duration_ms":durations[math.ceil(.95*len(durations))-1] if durations else None,"max_task_duration_ms":max(durations,default=None)}
    return result

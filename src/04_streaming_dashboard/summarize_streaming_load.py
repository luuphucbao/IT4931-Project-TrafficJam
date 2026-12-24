#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tổng hợp số đo thông lượng của job Structured Streaming chạy trên cụm, theo từng mức tốc độ phát.

Đầu vào:
  - reports/<telemetry>.json do spark_streaming_pipeline.py --mode cluster --telemetry-file ... ghi ra
    (query_progress từ StreamingQueryListener, micro_batches từ foreachBatch)
  - tệp bậc tải: mỗi dòng "rate start_ms end_ms sent" (epoch mili giây), do kịch bản phát tải ghi

Mỗi micro-batch được gán vào bậc tải có khoảng [start, end] chứa thời điểm bắt đầu của batch.

Ví dụ:
  python src/04_streaming_dashboard/summarize_streaming_load.py \\
      --telemetry reports/p04_streaming_cluster_load.json --ladder ladder.txt \\
      --out reports/p04_streaming_cluster_load_summary.json
"""
import argparse
import json
from datetime import datetime, timezone
from statistics import median
from typing import Any, Dict, List


def pct(values: List[float], q: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    k = min(len(s) - 1, max(0, round(q * (len(s) - 1))))
    return s[k]


def load_ladder(path: str) -> List[Dict[str, Any]]:
    steps = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if len(parts) < 3 or not parts[0].isdigit():
                continue
            steps.append({"rate": int(parts[0]), "start_ms": int(parts[1]), "end_ms": int(parts[2]),
                          "sent": int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else None})
    return steps


def to_ms(iso_utc: str) -> int:
    return int(datetime.strptime(iso_utc, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp() * 1000)


def summarize(telemetry: Dict[str, Any], steps: List[Dict[str, Any]]) -> Dict[str, Any]:
    batches = {b["batch_id"]: b for b in telemetry.get("micro_batches", [])}
    rows = []
    for st in steps:
        prog = [p for p in telemetry.get("query_progress", [])
                if p.get("timestamp") and st["start_ms"] <= to_ms(p["timestamp"]) <= st["end_ms"]
                and p.get("num_input_rows", 0) > 0]
        # Bỏ batch đầu của mỗi bậc tải vì còn trộn phần đuôi của bậc trước đó
        prog = prog[1:] if len(prog) > 2 else prog
        sinks = [batches[p["batch_id"]] for p in prog if p["batch_id"] in batches]
        dur_s = (st["end_ms"] - st["start_ms"]) / 1000.0
        rows.append({
            "target_rate": st["rate"],
            "achieved_send_rate": round(st["sent"] / dur_s, 1) if st["sent"] else None,
            "batches": len(prog),
            "input_rows_per_sec_median": round(median([p["input_rows_per_sec"] for p in prog]), 1) if prog else None,
            "processed_rows_per_sec_median": round(median([p["processed_rows_per_sec"] for p in prog]), 1) if prog else None,
            "rows_per_batch_median": int(median([p["num_input_rows"] for p in prog])) if prog else None,
            "trigger_execution_ms_median": int(median([p["trigger_execution_ms"] for p in prog])) if prog else None,
            "trigger_execution_ms_p95": int(pct([p["trigger_execution_ms"] for p in prog], 0.95)) if prog else None,
            "state_rows_max": max((p["state_rows_total"] for p in prog), default=None),
            "sink_sec_median": round(median([b["sink_duration_sec"] for b in sinks]), 2) if sinks else None,
            "kafka_publish_sec_median": round(median([b.get("kafka_publish_sec", 0) for b in sinks]), 2) if sinks else None,
            "data_lag_sec_p50_median": round(median([b["data_lag_sec_p50"] for b in sinks]), 1) if sinks else None,
            "data_lag_sec_p50_last": sinks[-1]["data_lag_sec_p50"] if sinks else None,
        })
    return {
        "trigger_seconds": telemetry.get("trigger_seconds"),
        "max_offsets_per_trigger": telemetry.get("max_offsets_per_trigger"),
        "rows": rows,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--telemetry", required=True)
    ap.add_argument("--ladder", required=True)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    with open(args.telemetry, encoding="utf-8") as f:
        telemetry = json.load(f)
    result = summarize(telemetry, load_ladder(args.ladder))
    for r in result["rows"]:
        print(r)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2, ensure_ascii=False)
        print(f"[+] {args.out}")


if __name__ == "__main__":
    main()

import argparse
import datetime as dt
import json
from pathlib import Path
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Tuple


AMQP_GROUPS = [
    "AMQP-experiment-2-clients",
    "AMQP-experiment-2-clients-8-batches",
    "AMQP-experiment-4-clients",
    "AMQP-experiment-8-clients",
]

GRPC_GROUPS = [
    "gRPC-experiment-2-clients",
    "gRPC-experiment-2-clients-8-batches",
    "gRPC-experiment-4-clients",
    "gRPC-experiment-8-clients",
]

AMQP_METRICS = [
    {
        "key": "per_client_latency_amqp",
        "title": "Per client latency AMQP",
        "query_template": 'rate(amqp_e2e_latency_ms_sum[1m])/rate(amqp_e2e_latency_ms_count[1m])/1000',
        "flatten_into": "latency_series",
    },
    {
        "key": "average_latency_amqp",
        "title": "Average latency AMQP",
        "query_template": 'sum(rate(amqp_e2e_latency_ms_sum[1m]))/sum(rate(amqp_e2e_latency_ms_count[1m]))/1000',
    },
    {
        "key": "mean_serialization_compress_latency_amqp",
        "title": "Mean AMQP serialization+compress latency",
        "query_template": 'rate(amqp_serialize_compress_latency_seconds_sum[1m])/rate(amqp_serialize_compress_latency_seconds_count[1m])',
    },
    {
        "key": "average_throughput_amqp",
        "title": "Average throughput AMQP (RabbitMQ outgoing bytes)",
        "query_template": 'rate(rabbitmq_connection_outgoing_bytes_total[1m]) * 8 / 1e6',
        "flatten_into": "throughput_series",
    },
    {
        "key": "node_network_transmit_bytes_total_amqp",
        "title": "Average throughput AMQP (node transmit bytes)",
        "query_template": 'rate(node_network_transmit_bytes_total{device="enp26s0"}[1m]) * 8 / 1e6',
        "flatten_into": "throughput_series",
    },
    {
        "key": "broker_packet_drop_rate_dropped_amqp",
        "title": "AMQP broker packet drop rate (dropped)",
        "query_template": 'rate(rabbitmq_channel_messages_unroutable_dropped_total[1m])',
        "flatten_into": "drop_rate_series",
    },
    {
        "key": "broker_packet_drop_rate_returned_amqp",
        "title": "AMQP broker packet drop rate (returned)",
        "query_template": 'rate(rabbitmq_channel_messages_unroutable_returned_total[1m])',
        "flatten_into": "drop_rate_series",
    },
    {
        "key": "rpi_memory_amqp",
        "title": "Rpi memory",
        "query_template": 'node_memory_Active_bytes/1e6',
        "flatten_into": "memory_series",
    },
    {
        "key": "tcp_retransmission_amqp",
        "title": "TCP level retransmission",
        "query_template": 'rate(node_netstat_Tcp_RetransSegs[1m])',
        "flatten_into": "retransmission_series",
    },
    {
        "key": "network_receive_drop_rate_amqp",
        "title": "Network receive drop rate AMQP",
        "query_template": 'sum(rate(node_network_receive_drop_total[1m])) / sum(rate(node_network_receive_packets_total[1m]))',
        "flatten_into": "drop_rate_series",
    },
]

GRPC_METRICS = [
    {
        "key": "average_latency_grpc",
        "title": "Average latency gRPC",
        "query_template": 'rate(grpc_client_handling_seconds_sum[1m])/rate(grpc_client_handling_seconds_count[1m])',
        "flatten_into": "latency_series",
    },
    {
        "key": "mean_serialization_compress_latency_grpc",
        "title": "Mean gRPC serialization+compress latency",
        "query_template": 'rate(grpc_serialize_compress_latency_seconds_sum[1m])/rate(grpc_serialize_compress_latency_seconds_count[1m])',
    },
    {
        "key": "average_throughput_grpc",
        "title": "Average throughput gRPC",
        "query_template": 'rate(node_network_transmit_bytes_total{device="enp26s0"}[1m]) * 8 / 1e6',
        "flatten_into": "throughput_series",
    },
    {
        "key": "rpi_memory_grpc",
        "title": "Rpi memory",
        "query_template": 'node_memory_Active_bytes/1e6',
        "flatten_into": "memory_series",
    },
    {
        "key": "packet_drop_rate_grpc",
        "title": "Packet-drop-rate gRPC (non-OK)",
        "query_template": 'rate(grpc_client_handled_total{grpc_code!="OK"}[1m])',
        "flatten_into": "drop_rate_series",
    },
    {
        "key": "handled_rate_grpc",
        "title": "Packet-drop-rate gRPC (handled total)",
        "query_template": 'rate(grpc_client_handled_total[1m])',
        "flatten_into": "drop_rate_series",
    },
    {
        "key": "tcp_retransmission_grpc",
        "title": "TCP level retransmission",
        "query_template": 'rate(node_netstat_Tcp_RetransSegs[1m])',
        "flatten_into": "retransmission_series",
    },
    {
        "key": "network_receive_drop_rate_grpc",
        "title": "Network receive drop rate gRPC",
        "query_template": 'sum(rate(node_network_receive_drop_total[1m])) / sum(rate(node_network_receive_packets_total[1m]))',
        "flatten_into": "drop_rate_series",
    },
]


def build_series_label(metric: Dict[str, str]) -> str:
    group = metric.get("group", "")
    job = metric.get("job", "")
    instance = metric.get("instance", "")
    if group and job and instance:
        return f"{group} | {job} ({instance})"
    if group and job:
        return f"{group} | {job}"
    if group and instance:
        return f"{group} | {instance}"
    if group:
        return group
    if job and instance:
        return f"{job} ({instance})"
    if job:
        return job
    if instance:
        return instance
    return "series"


def query_range(vm_base_url: str, query: str, start_ts: int, end_ts: int, step: str) -> List[Dict[str, Any]]:
    """Fetch a range vector from VictoriaMetrics via the Prometheus-compatible API."""
    params = urllib.parse.urlencode(
        {
            "query": query,
            "start": start_ts,
            "end": end_ts,
            "step": step,
        }
    )
    url = f"{vm_base_url.rstrip('/')}/api/v1/query_range?{params}"

    with urllib.request.urlopen(url, timeout=30) as response:
        payload = json.loads(response.read().decode("utf-8"))

    if payload.get("status") != "success":
        raise RuntimeError(f"VictoriaMetrics query failed: {payload}")

    result = payload.get("data", {}).get("result", [])
    series_list: List[Dict[str, Any]] = []
    for item in result:
        values = item.get("values", [])
        timestamps = [dt.datetime.fromtimestamp(float(ts)).isoformat() for ts, _ in values]
        series_values = [float(value) for _, value in values]
        series_list.append(
            {
                "label": build_series_label(item.get("metric", {})),
                "metric": item.get("metric", {}),
                "timestamps": timestamps,
                "values": series_values,
            }
        )

    return series_list


def parse_duration_to_seconds(duration: str) -> int:
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    if len(duration) < 2 or duration[-1] not in units:
        raise ValueError("Duration must be like 30m, 2h, or 1d")
    return int(duration[:-1]) * units[duration[-1]]


def parse_datetime_to_timestamp(value: str) -> int:
    normalized = value.strip().replace("Z", "+00:00")
    return int(dt.datetime.fromisoformat(normalized).timestamp())


def resolve_time_range(args: argparse.Namespace) -> Tuple[int, int]:
    if args.start_time and args.end_time:
        start_ts = parse_datetime_to_timestamp(args.start_time)
        end_ts = parse_datetime_to_timestamp(args.end_time)
    elif args.start_time or args.end_time:
        raise ValueError("Use both --start-time and --end-time together, or neither.")
    else:
        end_ts = int(dt.datetime.now().timestamp())
        start_ts = end_ts - parse_duration_to_seconds(args.window)

    if end_ts <= start_ts:
        raise ValueError("end time must be greater than start time")

    return start_ts, end_ts


def default_output_path(filename: str) -> Path:
    return Path(__file__).resolve().parent / "Data" / filename


def fetch_grouped_snapshot(
    vm_url: str,
    groups: List[str],
    metrics: List[Dict[str, str]],
    start_ts: int,
    end_ts: int,
    step: str,
    service_name: str,
) -> Dict[str, Any]:
    grouped_metrics: List[Dict[str, Any]] = []
    flattened_series: Dict[str, List[Dict[str, Any]]] = {
        "latency_series": [],
        "throughput_series": [],
        "drop_rate_series": [],
        "memory_series": [],
        "retransmission_series": [],
    }

    for group in groups:
        metric_payloads: Dict[str, Any] = {}
        for metric_spec in metrics:
            query = metric_spec["query_template"]
            series = query_range(vm_url, query, start_ts, end_ts, step)
            series = [item for item in series if item.get("metric", {}).get("group") in {group, ""}]
            metric_payloads[metric_spec["key"]] = {
                "title": metric_spec["title"],
                "query": query,
                "series": series,
            }
            flattened_key = metric_spec.get("flatten_into")
            if flattened_key:
                flattened_series[flattened_key].extend(series)

        grouped_metrics.append(
            {
                "group": group,
                "metrics": metric_payloads,
            }
        )

    snapshot: Dict[str, Any] = {
        "metadata": {
            "service": service_name,
            "vm_url": vm_url,
            "start_ts": start_ts,
            "end_ts": end_ts,
            "step": step,
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        },
        "groups": grouped_metrics,
    }
    snapshot.update(flattened_series)
    return snapshot


def write_snapshot(output_path: Path, snapshot: Dict[str, Any]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        json.dump(snapshot, f, indent=2)


def count_series(snapshot: Dict[str, Any]) -> int:
    total = 0
    for key in ("latency_series", "throughput_series", "drop_rate_series", "memory_series", "retransmission_series"):
        total += len(snapshot.get(key, []))
    return total


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch grouped AMQP and gRPC metrics from VictoriaMetrics and save them to JSON"
    )
    parser.add_argument("--vm-url", default="http://localhost:8428", help="VictoriaMetrics base URL")
    parser.add_argument("--window", default="30m", help="Lookback window, for example 30m, 2h, 1d")
    parser.add_argument("--start-time", default="", help="Optional ISO start time")
    parser.add_argument("--end-time", default="", help="Optional ISO end time")
    parser.add_argument("--step", default="15s", help="Query step, for example 15s or 1m")
    parser.add_argument(
        "--amqp-output",
        default=str(default_output_path("metrics_amqp_group_main.json")),
        help="Output JSON path for AMQP metrics",
    )
    parser.add_argument(
        "--grpc-output",
        default=str(default_output_path("metrics_grpc_group_main.json")),
        help="Output JSON path for gRPC metrics",
    )

    args = parser.parse_args()
    start_ts, end_ts = resolve_time_range(args)

    amqp_snapshot = fetch_grouped_snapshot(
        vm_url=args.vm_url,
        groups=AMQP_GROUPS,
        metrics=AMQP_METRICS,
        start_ts=start_ts,
        end_ts=end_ts,
        step=args.step,
        service_name="AMQP",
    )
    grpc_snapshot = fetch_grouped_snapshot(
        vm_url=args.vm_url,
        groups=GRPC_GROUPS,
        metrics=GRPC_METRICS,
        start_ts=start_ts,
        end_ts=end_ts,
        step=args.step,
        service_name="gRPC",
    )

    amqp_output = Path(args.amqp_output).expanduser().resolve()
    grpc_output = Path(args.grpc_output).expanduser().resolve()

    write_snapshot(amqp_output, amqp_snapshot)
    write_snapshot(grpc_output, grpc_snapshot)

    print(f"Saved AMQP metrics snapshot to: {amqp_output}")
    print(f"Saved gRPC metrics snapshot to: {grpc_output}")
    print(f"AMQP groups: {len(amqp_snapshot.get('groups', []))}")
    print(f"gRPC groups: {len(grpc_snapshot.get('groups', []))}")
    print(f"AMQP series total: {count_series(amqp_snapshot)}")
    print(f"gRPC series total: {count_series(grpc_snapshot)}")


if __name__ == "__main__":
    main()

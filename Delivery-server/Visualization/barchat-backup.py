import argparse
import json
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import matplotlib.pyplot as plt

MAX_STEPS = 40

AMQP_GROUP_LABELS = {
    "AMQP-experiment-2-clients": "AMQP 2 consumers",
    "AMQP-experiment-4-clients": "AMQP 4 consumers",
    "AMQP-experiment-8-clients": "AMQP 8 consumers",
    "AMQP-experiment-2-clients-8-batches": "AMQP 2 consumers - 8 batches",
}

GRPC_GROUP_LABELS = {
    "gRPC-experiment-2-clients": "gRPC 2 servers",
    "gRPC-experiment-4-clients": "gRPC 4 servers",
    "gRPC-experiment-8-clients": "gRPC 8 servers",
    "gRPC-experiment-2-clients-8-batches": "gRPC 2 servers - 8 batches",
}

GROUP_COLORS = {
    # AMQP: dark red -> orange (in bar order)
    "AMQP 2 consumers": "#7A2E1D",
    "AMQP 4 consumers": "#B5442C",
    "AMQP 8 consumers": "#E07A3F",
    "AMQP 2 consumers - 8 batches": "#F2A65A",
    # gRPC: dark blue -> light blue (in bar order)
    "gRPC 2 servers": "#123A5E",
    "gRPC 4 servers": "#24608F",
    "gRPC 8 servers": "#4C8FC7",
    "gRPC 2 servers - 8 batches": "#8AB8E0",
}

# Metrics for which RPi client series must be ignored (packet drop rate + TCP retransmission).
# Only the non-client (server/broker, e.g. localhost) series are used for these.
NO_RPI_CLIENT_METRICS = {
    "packet_drop_rate_grpc",
    "broker_packet_drop_rate_dropped_amqp",
    "broker_packet_drop_rate_returned_amqp",
    "tcp_retransmission_amqp",
    "tcp_retransmission_grpc",
}
# Instance hosts starting with one of these prefixes are treated as RPi clients.
RPI_CLIENT_HOST_PREFIXES = ("192.168.",)

DEFAULT_AMQP_INPUT = Path(__file__).resolve().parent / "Data" / "metrics_amqp_group_main.json"
DEFAULT_GRPC_INPUT = Path(__file__).resolve().parent / "Data" / "metrics_grpc_group_main.json"

# Normal panel: (amqp_metric_key or None, grpc_metric_key or None, title, ylabel)
# Difference panel: (amqp_minuend, amqp_subtrahend, grpc_minuend, grpc_subtrahend, title, ylabel)
Panel = tuple
# (legend label, average value)
BarData = List[Tuple[str, float]]


def find_latest_json(data_dir: Path) -> Path:
    files = sorted(data_dir.glob("*.json"))
    if not files:
        raise FileNotFoundError(f"No JSON snapshot files in: {data_dir}")
    return files[-1]


def load_snapshot(input_path: Path) -> Dict:
    with input_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def average_series(series_list: Sequence[Dict]) -> List[float]:
    """Average across runs/series per time step (first MAX_STEPS steps)."""
    valid = [s for s in series_list if s.get("values")]
    if not valid:
        return []
    min_len = min(min(len(s["values"]) for s in valid), MAX_STEPS)
    values = []
    for i in range(min_len):
        samples = [float(s["values"][i]) for s in valid]
        values.append(sum(samples) / len(samples))
    return values


def series_instance(series: Dict) -> str:
    """Instance (host:port) of a series, from its metric labels or, failing that, its display label."""
    instance = series.get("metric", {}).get("instance")
    if instance:
        return instance
    label = series.get("label", "")
    if label.endswith(")") and "(" in label:
        return label[label.rfind("(") + 1 : -1]
    return ""


def is_rpi_client_series(series: Dict) -> bool:
    host = series_instance(series).split(":")[0]
    return host.startswith(RPI_CLIENT_HOST_PREFIXES)


def extract_group_series(snapshot: Dict, group_name: str, metric_key: str) -> List[Dict]:
    for group_entry in snapshot.get("groups", []):
        if group_entry.get("group") == group_name:
            series = group_entry.get("metrics", {}).get(metric_key, {}).get("series", [])
            if metric_key in NO_RPI_CLIENT_METRICS:
                series = [s for s in series if not is_rpi_client_series(s)]
            return series
    return []


def mean(values: Sequence[float]) -> float:
    return sum(values) / len(values)


def build_average_data(snapshot: Dict, group_map: Dict[str, str], metric_key: Optional[str]) -> BarData:
    """One overall average per group (mean over time steps of the run-averaged series)."""
    if metric_key is None:
        return []
    data: BarData = []
    for group_name, label in group_map.items():
        values = average_series(extract_group_series(snapshot, group_name, metric_key))
        if values:
            data.append((label, mean(values)))
    return data


def build_difference_average_data(
    snapshot: Dict, group_map: Dict[str, str], minuend_key: str, subtrahend_key: str
) -> BarData:
    data: BarData = []
    for group_name, label in group_map.items():
        a = average_series(extract_group_series(snapshot, group_name, minuend_key))
        b = average_series(extract_group_series(snapshot, group_name, subtrahend_key))
        if not a or not b:
            continue
        n = min(len(a), len(b), MAX_STEPS)
        data.append((label, mean([a[i] - b[i] for i in range(n)])))
    return data


def plot_bars(axis, bar_data: BarData, title: str, ylabel: str) -> None:
    """Histogram-style bar chart: one bar per group, height = average, average shown in legend."""
    if not bar_data:
        axis.set_title(f"{title} (no data)", fontweight="bold")
        axis.spines["top"].set_visible(False)
        axis.spines["right"].set_visible(False)
        return

    x_positions = list(range(len(bar_data)))
    for x, (label, avg) in zip(x_positions, bar_data):
        axis.bar(
            x,
            avg,
            width=0.7,
            color=GROUP_COLORS.get(label),
            label=label,
        )
        axis.annotate(
            f"{avg:.4g}",
            (x, avg),
            ha="center",
            va="bottom" if avg >= 0 else "top",
            fontsize=9,
            fontweight="bold",
            xytext=(0, 3 if avg >= 0 else -3),
            textcoords="offset points",
        )

    axis.set_xticks(x_positions)
    axis.set_xticklabels([label for label, _ in bar_data], rotation=30, ha="right", fontweight="bold")
    axis.set_title(title, fontweight="bold")
    axis.set_ylabel(ylabel, fontweight="bold")
    axis.axhline(0, color="black", linewidth=0.8)
    axis.legend(loc="best", prop={"weight": "bold"}, frameon=False)
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)


EXPECTED_LABELS = list(AMQP_GROUP_LABELS.values()) + list(GRPC_GROUP_LABELS.values())


def warn_missing(title: str, bar_data: BarData, amqp_expected: bool, grpc_expected: bool) -> None:
    present = {label for label, _ in bar_data}
    expected = []
    if amqp_expected:
        expected += list(AMQP_GROUP_LABELS.values())
    if grpc_expected:
        expected += list(GRPC_GROUP_LABELS.values())
    missing = [label for label in expected if label not in present]
    if missing:
        print(f"Warning: {title} is missing data for: {', '.join(missing)}")


def build_panel_data(panel, amqp_snapshot: Dict, grpc_snapshot: Dict) -> Tuple[BarData, bool, bool]:
    """Return (bar data, amqp_expected, grpc_expected) for a normal or a difference panel."""
    if len(panel) == 6:  # difference panel
        amqp_min, amqp_sub, grpc_min, grpc_sub, _title, _ylabel = panel
        data = build_difference_average_data(amqp_snapshot, AMQP_GROUP_LABELS, amqp_min, amqp_sub)
        data += build_difference_average_data(grpc_snapshot, GRPC_GROUP_LABELS, grpc_min, grpc_sub)
        return data, True, True
    amqp_key, grpc_key, _title, _ylabel = panel
    data = build_average_data(amqp_snapshot, AMQP_GROUP_LABELS, amqp_key)
    data += build_average_data(grpc_snapshot, GRPC_GROUP_LABELS, grpc_key)
    return data, amqp_key is not None, grpc_key is not None


def save_figure(output_path: Path, panels: List, amqp_snapshot: Dict, grpc_snapshot: Dict) -> Path:
    fig, axes = plt.subplots(len(panels), 1, figsize=(14, 6 * len(panels)))
    if len(panels) == 1:
        axes = [axes]

    for axis, panel in zip(axes, panels):
        title, ylabel = panel[-2], panel[-1]
        bar_data, amqp_expected, grpc_expected = build_panel_data(panel, amqp_snapshot, grpc_snapshot)
        plot_bars(axis, bar_data, title, ylabel)
        warn_missing(title, bar_data, amqp_expected, grpc_expected)

    fig.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return output_path


def print_summary(amqp_snapshot: Dict, grpc_snapshot: Dict, panels: List) -> None:
    for panel in panels:
        data, _, _ = build_panel_data(panel, amqp_snapshot, grpc_snapshot)
        print(f"\n{panel[-2]}")
        for label, avg in data:
            print(f"  {label:<32} avg = {avg:.6g}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Plot per-group average bar charts (histogram style) for AMQP vs gRPC metrics"
    )
    parser.add_argument("--amqp-input", default=str(DEFAULT_AMQP_INPUT))
    parser.add_argument("--grpc-input", default=str(DEFAULT_GRPC_INPUT))
    parser.add_argument("--output-dir", default=str(Path(__file__).resolve().parent / "Data"))
    args = parser.parse_args()

    data_dir = Path(__file__).resolve().parent / "Data"
    amqp_input = Path(args.amqp_input).expanduser().resolve()
    grpc_input = Path(args.grpc_input).expanduser().resolve()
    if not amqp_input.exists():
        amqp_input = find_latest_json(data_dir)
    if not grpc_input.exists():
        grpc_input = find_latest_json(data_dir)

    amqp_snapshot = load_snapshot(amqp_input)
    grpc_snapshot = load_snapshot(grpc_input)

    if not amqp_snapshot.get("groups") and not grpc_snapshot.get("groups"):
        print("No metric data in snapshots.")
        return

    output_dir = Path(args.output_dir).expanduser().resolve()

    latency_panels: List[Panel] = [
        (
            "per_client_latency_amqp",
            "mean_serialization_compress_latency_amqp",
            "average_latency_grpc",
            "mean_serialization_compress_latency_grpc",
            "Average data distribution latency",
            "Latency (seconds)",
        ),
        ("mean_serialization_compress_latency_amqp", "mean_serialization_compress_latency_grpc",
         "Serialization + Compression latency on average", "Latency (seconds)"),
    ]
    # Note: the original script mixed the AMQP/gRPC keys between these two panels,
    # so the second one always came out empty. Here each panel uses only its own protocol.
    drop_panels: List[Panel] = [
        (None, "packet_drop_rate_grpc", "gRPC client PDR", "Drops / second"),
        ("broker_packet_drop_rate_dropped_amqp", None, "AMQP Broker Packet-Drop-Rate", "Drops / second"),
    ]
    retrans_panels: List[Panel] = [
        ("tcp_retransmission_amqp", "tcp_retransmission_grpc", "TCP level retransmission on average", "Retransmits / second"),
    ]
    throughput_panels: List[Panel] = [
        ("average_throughput_amqp", "average_throughput_grpc", "Average throughput", "Throughput (Mbps)"),
    ]
    memory_panels: List[Panel] = [
        ("rpi_memory_amqp", "rpi_memory_grpc", "RPi memory consumption", "Memory (MB)"),
    ]

    paths = [
        save_figure(output_dir / "barchart_latency.png", latency_panels, amqp_snapshot, grpc_snapshot),
        save_figure(output_dir / "barchart_packet_drop_rate.png", drop_panels, amqp_snapshot, grpc_snapshot),
        save_figure(output_dir / "barchart_tcp_retransmission.png", retrans_panels, amqp_snapshot, grpc_snapshot),
        save_figure(output_dir / "barchart_throughput.png", throughput_panels, amqp_snapshot, grpc_snapshot),
        save_figure(output_dir / "barchart_memory.png", memory_panels, amqp_snapshot, grpc_snapshot),
    ]

    print_summary(
        amqp_snapshot,
        grpc_snapshot,
        latency_panels + drop_panels + retrans_panels + throughput_panels + memory_panels,
    )
    print()
    for p in paths:
        print(f"Saved plot to: {p}")
    print(f"Plotted from snapshots: {amqp_input} and {grpc_input}")


if __name__ == "__main__":
    main()
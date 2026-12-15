import argparse
import datetime as dt
import json
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

import matplotlib.pyplot as plt


AMQP_GROUP_LABELS = {
    "AMQP-experiment-2-clients": "AMQP 2 consumers",
    "AMQP-experiment-4-clients-v2": "AMQP 4 consumers",
    "AMQP-experiment-8-clients-v2": "AMQP 8 consumers",
    "AMQP-experiment-2-clients-8-batches-v2": "AMQP 2 consumers - 8 batches",
}

GRPC_GROUP_LABELS = {
    "gRPC-experiment-2-clients-v2": "gRPC 2 servers",
    "gRPC-experiment-4-clients": "gRPC 4 servers",
    "gRPC-experiment-8-clients": "gRPC 8 servers",
    "gRPC-experiment-2-clients-8-batches": "gRPC 2 servers - 8 batches",
}

GROUP_COLORS = {
    "AMQP 2 consumers": "tab:green",
    "AMQP 4 consumers": "tab:orange",
    "AMQP 8 consumers": "tab:red",
    "gRPC 2 servers": "tab:blue",
    "gRPC 4 servers": "tab:purple",
    "gRPC 8 servers": "saddlebrown",
}

DEFAULT_AMQP_INPUT = Path(__file__).resolve().parent / "Data" / "metrics_amqp_group_main.json"
DEFAULT_GRPC_INPUT = Path(__file__).resolve().parent / "Data" / "metrics_grpc_group_main.json"


def parse_timestamp_series(values: List[str]) -> List[dt.datetime]:
    return [dt.datetime.fromisoformat(value.replace("Z", "+00:00")) for value in values]


def find_latest_json(data_dir: Path) -> Path:
    files = sorted(data_dir.glob("*.json"))
    if not files:
        raise FileNotFoundError(f"No JSON snapshot files in: {data_dir}")
    return files[-1]


def load_snapshot(input_path: Path) -> Dict:
    with input_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def average_series(series_list: Sequence[Dict]) -> Tuple[List[str], List[float]]:
    valid_series = [series for series in series_list if series.get("values")]
    if not valid_series:
        return [], []

    min_len = min(len(series.get("values", [])) for series in valid_series)
    min_len = min(min_len, 40)
    if min_len <= 0:
        return [], []

    timestamps = valid_series[0].get("timestamps", [])[:min_len]
    values: List[float] = []
    for index in range(min_len):
        sample_values = [float(series.get("values", [])[index]) for series in valid_series if len(series.get("values", [])) > index]
        values.append(sum(sample_values) / len(sample_values))

    return timestamps, values


def extract_group_series(snapshot: Dict, group_name: str, metric_key: str) -> List[Dict]:
    for group_entry in snapshot.get("groups", []):
        if group_entry.get("group") != group_name:
            continue
        metrics = group_entry.get("metrics", {})
        return metrics.get(metric_key, {}).get("series", [])
    return []


def build_group_plot_data(snapshot: Dict, group_map: Dict[str, str], metric_key: str) -> List[Tuple[str, List[str], List[float]]]:
    plot_data: List[Tuple[str, List[str], List[float]]] = []
    for group_name, legend_label in group_map.items():
        series_list = extract_group_series(snapshot, group_name, metric_key)
        timestamps, values = average_series(series_list)
        if values:
            plot_data.append((legend_label, timestamps, values))
    return plot_data


def is_dotted_group_label(label: str) -> bool:
    return "8 batches" in label


def build_difference_plot_data(
    snapshot: Dict,
    group_map: Dict[str, str],
    minuend_key: str,
    subtrahend_key: str,
) -> List[Tuple[str, List[str], List[float]]]:
    plot_data: List[Tuple[str, List[str], List[float]]] = []
    for group_name, legend_label in group_map.items():
        minuend_series = extract_group_series(snapshot, group_name, minuend_key)
        subtrahend_series = extract_group_series(snapshot, group_name, subtrahend_key)
        minuend_timestamps, minuend_values = average_series(minuend_series)
        subtrahend_timestamps, subtrahend_values = average_series(subtrahend_series)
        if not minuend_values or not subtrahend_values:
            continue

        min_len = min(len(minuend_values), len(subtrahend_values), 40)
        timestamps = minuend_timestamps[:min_len] if minuend_timestamps else subtrahend_timestamps[:min_len]
        values = [minuend_values[index] - subtrahend_values[index] for index in range(min_len)]
        plot_data.append((legend_label, timestamps, values))

    return plot_data


def plot_lines(axis, series_data: List[Tuple[str, List[str], List[float]]], title: str, ylabel: str) -> None:
    for label, _timestamps, values in series_data:
        truncated_values = values[:40]
        if not truncated_values:
            continue
        x_values = list(range(len(truncated_values)))
        line_style = ":" if is_dotted_group_label(label) else ("--" if label.startswith("gRPC") else "-")
        axis.plot(
            x_values,
            truncated_values,
            linewidth=2,
            label=label,
            color=GROUP_COLORS.get(label),
            linestyle=line_style,
        )

    axis.set_title(title)
    axis.set_ylabel(ylabel)
    axis.set_xlabel("Time step")
    axis.grid(True, alpha=0.3)
    axis.set_xlim(0, 39)
    if axis.get_lines():
        axis.legend(loc="best")


def plot_metric_panel(
    axis,
    amqp_snapshot: Dict,
    grpc_snapshot: Dict,
    amqp_metric_key: str,
    grpc_metric_key: str,
    title: str,
    ylabel: str,
) -> List[str]:
    series_data = build_group_plot_data(amqp_snapshot, AMQP_GROUP_LABELS, amqp_metric_key)
    series_data.extend(build_group_plot_data(grpc_snapshot, GRPC_GROUP_LABELS, grpc_metric_key))
    plot_lines(axis, series_data, title, ylabel)

    present_labels = {label for label, _, values in series_data if values}
    expected_labels = [
        "AMQP 2 consumers",
        "AMQP 4 consumers",
        "AMQP 8 consumers",
        "AMQP 2 consumers - 8 batches",
        "gRPC 2 servers",
        "gRPC 4 servers",
        "gRPC 8 servers",
        "gRPC 2 servers - 8 batches",
    ]
    return [label for label in expected_labels if label not in present_labels]


def save_figure(
    output_path: Path,
    panels: List[Tuple[str, str, str, str]],
    amqp_snapshot: Dict,
    grpc_snapshot: Dict,
) -> Path:
    fig, axes = plt.subplots(len(panels), 1, figsize=(14, 6 * len(panels)), sharex=False)
    if len(panels) == 1:
        axes = [axes]

    for axis, (amqp_metric_key, grpc_metric_key, title, ylabel) in zip(axes, panels):
        missing_labels = plot_metric_panel(
            axis,
            amqp_snapshot,
            grpc_snapshot,
            amqp_metric_key,
            grpc_metric_key,
            title,
            ylabel,
        )
        if missing_labels:
            print(f"Warning: {title} is missing data for: {', '.join(missing_labels)}")

    fig.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return output_path


def save_two_panel_figure(
    output_path: Path,
    panels: List[Tuple[str, str, str, str]],
    amqp_snapshot: Dict,
    grpc_snapshot: Dict,
) -> Path:
    return save_figure(output_path, panels, amqp_snapshot, grpc_snapshot)


def save_difference_figure(
    output_path: Path,
    title: str,
    ylabel: str,
    amqp_snapshot: Dict,
    grpc_snapshot: Dict,
    amqp_minuend_key: str,
    amqp_subtrahend_key: str,
    grpc_minuend_key: str,
    grpc_subtrahend_key: str,
) -> Path:
    fig, axis = plt.subplots(1, 1, figsize=(14, 6))
    series_data = build_difference_plot_data(amqp_snapshot, AMQP_GROUP_LABELS, amqp_minuend_key, amqp_subtrahend_key)
    series_data.extend(build_difference_plot_data(grpc_snapshot, GRPC_GROUP_LABELS, grpc_minuend_key, grpc_subtrahend_key))
    plot_lines(axis, series_data, title, ylabel)

    present_labels = {label for label, _, values in series_data if values}
    expected_labels = [
        "AMQP 2 consumers",
        "AMQP 4 consumers",
        "AMQP 8 consumers",
        "AMQP 2 consumers - 8 batches",
        "gRPC 2 servers",
        "gRPC 4 servers",
        "gRPC 8 servers",
        "gRPC 2 servers - 8 batches",
    ]
    missing_labels = [label for label in expected_labels if label not in present_labels]
    if missing_labels:
        print(f"Warning: {title} is missing data for: {', '.join(missing_labels)}")

    fig.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load AMQP and gRPC metrics snapshots from Visualization/Data and plot them with matplotlib"
    )
    parser.add_argument("--amqp-input", default=str(DEFAULT_AMQP_INPUT), help="Path to metrics_amqp_group.json")
    parser.add_argument("--grpc-input", default=str(DEFAULT_GRPC_INPUT), help="Path to metrics_grpc_group.json")
    parser.add_argument(
        "--output-dir",
        default=str(Path(__file__).resolve().parent / "Data"),
        help="Directory where the PNG files will be written",
    )
    args = parser.parse_args()

    amqp_input = Path(args.amqp_input).expanduser().resolve()
    grpc_input = Path(args.grpc_input).expanduser().resolve()

    if not amqp_input.exists():
        amqp_input = find_latest_json(Path(__file__).resolve().parent / "Data")
    if not grpc_input.exists():
        grpc_input = find_latest_json(Path(__file__).resolve().parent / "Data")

    amqp_snapshot = load_snapshot(amqp_input)
    grpc_snapshot = load_snapshot(grpc_input)

    for snapshot in (amqp_snapshot, grpc_snapshot):
        for group_entry in snapshot.get("groups", []):
            for metric_entry in group_entry.get("metrics", {}).values():
                for series in metric_entry.get("series", []):
                    parse_timestamp_series(series.get("timestamps", []))

    if not amqp_snapshot.get("groups") and not grpc_snapshot.get("groups"):
        print("No metric data in snapshots.")
        return

    output_dir = Path(args.output_dir).expanduser().resolve()
    latency_path = save_figure(
        output_dir / "metrics_latency.png",
        [
            ("per_client_latency_amqp", "average_latency_grpc", "Average data distribution latency", "Latency (seconds)"),
            ("mean_serialization_compress_latency_amqp", "mean_serialization_compress_latency_grpc", "Serialization + Compression latency", "Latency (seconds)"),
        ],
        amqp_snapshot,
        grpc_snapshot,
    )

    packet_drop_path = save_figure(
        output_dir / "metrics_packet_drop_rate.png",
        [
            ("broker_packet_drop_rate_dropped_amqp", "packet_drop_rate_grpc", "gRPC client PDR", "Drops / second"),
            ("packet_drop_rate_grpc", "broker_packet_drop_rate_dropped_amqp", "AMQP Broker Packet-Drop-Rate", "Drops / second"),
        ],
        amqp_snapshot,
        grpc_snapshot,
    )

    retransmission_path = save_two_panel_figure(
        output_dir / "metrics_tcp_retransmission.png",
        [
            ("tcp_retransmission_amqp", "tcp_retransmission_grpc", "TCP level retransmission", "Retransmits / second"),
            (
                "network_receive_drop_rate_amqp",
                "network_receive_drop_rate_grpc",
                "Average receiver interface PDR",
                "PDR",
            ),
        ],
        amqp_snapshot,
        grpc_snapshot,
    )

    throughput_path = save_figure(
        output_dir / "metrics_throughput.png",
        [
            ("average_throughput_amqp", "average_throughput_grpc", "Throughput", "Throughput (Mbps)"),
        ],
        amqp_snapshot,
        grpc_snapshot,
    )

    latency_gap_path = save_difference_figure(
        output_dir / "metrics_latency_gap.png",
        "Average data distribution latency minus serialization+compression latency",
        "Latency gap (seconds)",
        amqp_snapshot,
        grpc_snapshot,
        "per_client_latency_amqp",
        "mean_serialization_compress_latency_amqp",
        "average_latency_grpc",
        "mean_serialization_compress_latency_grpc",
    )

    memory_path = save_figure(
        output_dir / "metrics_memory.png",
        [
            ("rpi_memory_amqp", "rpi_memory_grpc", "RPi memory consumption", "Memory (MB)"),
        ],
        amqp_snapshot,
        grpc_snapshot,
    )

    print(f"Saved plot to: {latency_path}")
    print(f"Saved plot to: {packet_drop_path}")
    print(f"Saved plot to: {retransmission_path}")
    print(f"Saved plot to: {throughput_path}")
    print(f"Saved plot to: {latency_gap_path}")
    print(f"Saved plot to: {memory_path}")
    print(f"Plotted from snapshots: {amqp_input} and {grpc_input}")


if __name__ == "__main__":
    main()

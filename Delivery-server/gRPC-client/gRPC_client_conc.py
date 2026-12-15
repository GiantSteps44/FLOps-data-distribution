import logging
import pickle
import time
import datetime
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed

import grpc
import gRPC_data_delivery_pb2
import gRPC_data_delivery_pb2_grpc
from py_grpc_prometheus.prometheus_client_interceptor import PromClientInterceptor
from prometheus_client import start_http_server, Counter, Histogram
from utils import data_batch_formatter, data_batch_finder, split_data

COMBINED_LATENCY = Histogram(
    'grpc_serialize_compress_latency_seconds',
    'Combined serialialize + compress latency',
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5)
)

NUMBER_OF_FL_CLIENTS = 2
NUMBER_OF_DATA_BATCHES = 2
server_prefix = "x.x.x.x" #target subnetwork
SERVER_TARGETS = [server_prefix+"50:50052",server_prefix+"51:50052"] # or ["localhost:50052"]
CHANNEL_OPTIONS = [
    ("grpc.max_send_message_length", 2000 * 1024 * 1024),
    ("grpc.max_receive_message_length", 2000 * 1024 * 1024),
]
CLIENT_INTERCEPTOR = PromClientInterceptor(enable_client_handling_time_histogram=True)
METRICS_PORT = 8020
CLIENT_IDS = []
REQUEST_MESSAGE = getattr(gRPC_data_delivery_pb2, "Request")
DATA_BATCH_MESSAGE = getattr(gRPC_data_delivery_pb2, "DataBatch")

GRPC_SEND_ATTEMPT_TOTAL = Counter(
"grpc_send_attempt_total",
"Total number of gRPC send attempts",
["target"],
)
GRPC_SEND_SUCCESS_TOTAL = Counter(
"grpc_send_success_total",
"Total number of successful gRPC sends",
["target"],
)
GRPC_SEND_FAIL_TOTAL = Counter(
"grpc_send_fail_total",
"Total number of failed gRPC sends",
["target"],
)

def initialize_clients():
    """Initialize gRPC client ids against all configured server targets."""
    if CLIENT_IDS:
        print(f"Clients are already initialized: {CLIENT_IDS}")
        return

    for index, target in enumerate(SERVER_TARGETS):
        fallback_client_id = f"client-{index + 1}"
        try:
            with grpc.insecure_channel(target, options=CHANNEL_OPTIONS) as channel:
                channel = grpc.intercept_channel(channel, CLIENT_INTERCEPTOR)
                stub = gRPC_data_delivery_pb2_grpc.GreeterStub(channel)
                response = stub.clientInitialization(
                    REQUEST_MESSAGE(request="initialize"),
                    timeout=30,
                )
            client_id = response.client_id or fallback_client_id
            CLIENT_IDS.append(client_id)
            print(f"Initialized gRPC client on {target}")
        except grpc.RpcError as exc:
            CLIENT_IDS.append(fallback_client_id)
            print(
                f"Client initialization failed for {target}: "
                f"{exc.code().name} - {exc.details()}"
            )


def send_to_target(target, payload_obj):
    """Send one payload to a single gRPC target."""
    try:
        t0 = time.perf_counter()
        message_bytes = pickle.dumps(payload_obj)
        message_compressed = zlib.compress(message_bytes, level=1)
        t1 = time.perf_counter()
        COMBINED_LATENCY.observe(t1-t0)
        GRPC_SEND_ATTEMPT_TOTAL.labels(target=target).inc()
        with grpc.insecure_channel(target, options=CHANNEL_OPTIONS) as channel:
            channel = grpc.intercept_channel(channel, CLIENT_INTERCEPTOR)
            stub = gRPC_data_delivery_pb2_grpc.GreeterStub(channel)
            response = stub.sendData(
                DATA_BATCH_MESSAGE(
                    data=message_compressed,
                ),
                timeout=120,
            )
        if response.status == "OK":
            GRPC_SEND_SUCCESS_TOTAL.labels(target=target).inc()
        else:
            GRPC_SEND_FAIL_TOTAL.labels(target=target).inc()

        print(
            f"ACK from gRPC server for {target}: "
            f"{response.status}"
        )
    except grpc.RpcError as exc:
        GRPC_SEND_FAIL_TOTAL.labels(target=target).inc()
        print(
            f"Upload failed for {target}: "
            f"{exc.code().name} - {exc.details()}"
        )


def send_to_targets(message):
    """Send messages to all configured gRPC targets."""
    data_batches = data_batch_finder("/Cifar-10-data")
    ml_data_list = []
    for data_batch in data_batches:
        ml_data_list.append(data_batch_formatter(data_batch))
    ml_data_list = split_data(ml_data_list, NUMBER_OF_DATA_BATCHES)

    while True:
        targets = SERVER_TARGETS[:NUMBER_OF_FL_CLIENTS]
        if len(targets) < NUMBER_OF_FL_CLIENTS:
            for index in range(len(targets), NUMBER_OF_FL_CLIENTS):
                print(f"No configured target for client index {index + 1}, skipping.")

        payloads = []
        for index, target in enumerate(targets):
            if not ml_data_list or index >= len(ml_data_list):
                payload_obj = {"message": message}
            else:
                payload_obj = ml_data_list[index]
            payloads.append((target, payload_obj))
        with ThreadPoolExecutor(max_workers=len(payloads) or 1) as executor:
            futures = [executor.submit(send_to_target, target, payload_obj) for target, payload_obj in payloads]
            for future in as_completed(futures):
                future.result()

        time.sleep(2)


def run():
    try:
        start_http_server(METRICS_PORT)
        print(
            "Client Prometheus metrics available at "
            f"http://localhost:{METRICS_PORT}/metrics"
        )
    except OSError:
        print(f"Metrics server already running on port {METRICS_PORT}")

    initialize_clients()
    send_to_targets("Test message from gRPC producer.")

if __name__ == "__main__":
    logging.basicConfig()
    run()

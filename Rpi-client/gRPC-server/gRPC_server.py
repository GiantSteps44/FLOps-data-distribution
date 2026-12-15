#! /home/ak/Työpöytä/FLOps-data-delivery/Delivery-server/venv/bin/python

import logging
import os
import pickle
import importlib
from concurrent import futures
import grpc
import gRPC_data_delivery_pb2
import gRPC_data_delivery_pb2_grpc

try:
    start_http_server = importlib.import_module("prometheus_client").start_http_server
except ModuleNotFoundError:
    def start_http_server(_port):
        return None

# gRPC server for connecting Mac server from Rpi

CHANNEL_OPTIONS = [
    ("grpc.max_send_message_length", 1000 * 1024 * 1024),
    ("grpc.max_receive_message_length", 1000 * 1024 * 1024),
]
MAX_WORKERS = 10
CLIENT_ID_MESSAGE = getattr(gRPC_data_delivery_pb2, "ClientID")
UPLOAD_ACK_MESSAGE = getattr(gRPC_data_delivery_pb2, "UploadAck")


class SampleListener(gRPC_data_delivery_pb2_grpc.GreeterServicer):
    def __init__(self, server_id=1, port=50052, prometheus_port=8021):
        #self.client_id = server_id
        self.port = port
        self.output_folder = os.path.join(os.path.dirname(__file__), "received_data")
        os.makedirs(self.output_folder, exist_ok=True)
        start_http_server(prometheus_port)

    def on_message(self, request):
        """Callback-like handler for received gRPC payloads."""
        payload = pickle.loads(request.data)
        print(payload)

        out_path = os.path.join(self.output_folder, f"data_batch-{self.client_id}.pkl")
        with open(out_path, "wb") as file_handle:
            pickle.dump(payload, file_handle)

        return out_path

    def clientInitialization(self, request, context):
        return CLIENT_ID_MESSAGE(client_id=f"client-{self.client_id}")

    def sendData(self, request, context):
        if not request.data:
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details("Empty payload")
            return UPLOAD_ACK_MESSAGE(status="ERROR", details="Empty payload")

        try:
            out_path = self.on_message(request)
        except Exception as exc:
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details(f"Invalid payload: {exc}")
            return UPLOAD_ACK_MESSAGE(status="ERROR", details="Invalid payload")

        return UPLOAD_ACK_MESSAGE(status="OK", details=out_path)

    def receive_from_target(self):
        """Start receiving messages from this gRPC target."""
        server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=MAX_WORKERS),
            options=CHANNEL_OPTIONS,
        )
        gRPC_data_delivery_pb2_grpc.add_GreeterServicer_to_server(self, server)
        server.add_insecure_port(f"0.0.0.0:{self.port}")
        server.start()

        print(f"Waiting for gRPC messages on [server-ip]:{self.port}. To exit press CTRL+C")
        try:
            server.wait_for_termination()
        except KeyboardInterrupt:
            print("\nStopping server...")
            server.stop(grace=2)

if __name__ == "__main__":
    logging.basicConfig()
    sample_listener = SampleListener()
    sample_listener.receive_from_target()

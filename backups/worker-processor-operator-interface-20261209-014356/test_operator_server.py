import os
import json
import time
import stat
import socket
import unittest

from pathlib import Path
from uuid import uuid4
from tempfile import TemporaryDirectory
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import paho.mqtt.client as mqtt

from incident_store import IncidentStore
from processing_engine import ProcessingEngine
from operator_service import OperatorService
from operator_service import OperatorRequest

from operator_server import (
    OperatorServer,
    QueuedCommand
)

from operator_cli import (
    build_parser,
    build_request,
    send_request
)

from mqtt_runtime import MQTTRuntime


class TestOperatorServer(unittest.TestCase):

    def setUp(self):

        self.temp = TemporaryDirectory()

        self.addCleanup(
            self.temp.cleanup
        )

        self.socket_path = str(
            Path(self.temp.name)
            / "run"
            / "operator.sock"
        )

        env = patch.dict(
            os.environ,
            {
                "OPERATOR_SOCKET_PATH":
                    self.socket_path,

                "OPERATOR_QUEUE_MAX_SIZE": "2",
                "OPERATOR_COMMAND_TIMEOUT": "0.5",
                "OPERATOR_SOCKET_IO_TIMEOUT": "1",
                "OPERATOR_MAX_REQUEST_BYTES": "1024",
                "MQTT_USERNAME": "test-user",
                "MQTT_PASSWORD": "test-password"
            }
        )

        env.start()

        self.addCleanup(env.stop)

        self.store = IncidentStore(
            str(
                Path(self.temp.name)
                / "test.db"
            )
        )

        self.engine = ProcessingEngine(
            self.store
        )

        self.service = OperatorService(
            self.engine,
            self.store
        )

        self.server = OperatorServer()

        self.addCleanup(
            self.shutdown_server
        )

    def shutdown_server(self):

        self.server.stop()

        if self.server.is_alive():

            self.server.join(timeout=3)

        elif self.server.listener is not None:

            self.server.listener.close()

            self.server.cleanup_socket()

    def start_server(self):

        self.server.open_socket()

        self.server.start()

    def request(self, command="list"):

        return {
            "request_id": str(uuid4()),
            "command": command
        }

    def wait_for_command(self):

        deadline = time.monotonic() + 2

        while self.server.commands.empty():

            if time.monotonic() >= deadline:

                self.fail(
                    "Operator command not received"
                )

            time.sleep(0.005)

    def exchange(self, request):

        with ThreadPoolExecutor(
            max_workers=1
        ) as executor:

            future = executor.submit(
                send_request,
                self.socket_path,
                request
            )

            self.wait_for_command()

            self.server.process_one(
                self.service
            )

            return future.result(timeout=3)

    def raw_exchange(self, payload):

        with socket.socket(
            socket.AF_UNIX,
            socket.SOCK_STREAM
        ) as connection:

            connection.settimeout(3)

            connection.connect(
                self.socket_path
            )

            connection.sendall(payload)

            with connection.makefile("rb") as stream:

                raw = stream.readline()

        return json.loads(
            raw.decode("utf-8")
        )

    def queued_command(self):

        request = OperatorRequest(
            request_id=uuid4(),
            operator_id="uid:test",
            command="stats"
        )

        return QueuedCommand(
            request=request,
            future=Future()
        )

    def test_initialization(self):

        self.assertEqual(
            self.server.commands.maxsize,
            2
        )

        self.assertEqual(
            self.server.allowed_uid,
            os.geteuid()
        )

    def test_socket_permissions(self):

        self.start_server()

        mode = stat.S_IMODE(
            os.stat(
                self.socket_path
            ).st_mode
        )

        self.assertEqual(mode, 0o600)

    def test_directory_permissions(self):

        self.start_server()

        mode = stat.S_IMODE(
            Path(
                self.socket_path
            ).parent.stat().st_mode
        )

        self.assertEqual(mode, 0o700)

    def test_real_socket_exchange(self):

        self.start_server()

        response = self.exchange(
            self.request()
        )

        self.assertTrue(response["ok"])

        self.assertEqual(
            response["result"]["incidents"],
            []
        )

    def test_peer_identity(self):

        self.start_server()

        request = self.request("stats")

        response = self.exchange(request)

        self.assertTrue(response["ok"])

        record = self.service.audit.get(
            request["request_id"]
        )

        self.assertEqual(
            record["operator_id"],
            f"uid:{os.geteuid()}"
        )

    def test_identity_spoofing_rejected(self):

        self.start_server()

        request = self.request()

        request["operator_id"] = "fake-admin"

        response = send_request(
            self.socket_path,
            request
        )

        self.assertFalse(response["ok"])

        self.assertTrue(
            self.server.commands.empty()
        )

    def test_unauthorized_uid(self):

        self.server.allowed_uid = (
            os.geteuid() + 1
        )

        self.start_server()

        response = send_request(
            self.socket_path,
            self.request()
        )

        self.assertFalse(response["ok"])

        self.assertEqual(
            response["error"],
            "Access denied"
        )

    def test_malformed_json(self):

        self.start_server()

        response = self.raw_exchange(
            b"{invalid-json}\n"
        )

        self.assertFalse(response["ok"])

    def test_oversized_request(self):

        self.start_server()

        response = self.raw_exchange(
            b"x" * 2048 + b"\n"
        )

        self.assertFalse(response["ok"])

    def test_invalid_command(self):

        self.start_server()

        response = send_request(
            self.socket_path,
            self.request("force-resolve")
        )

        self.assertFalse(response["ok"])

        self.assertTrue(
            self.server.commands.empty()
        )

    def test_queue_full(self):

        for _ in range(2):

            self.server.commands.put_nowait(
                self.queued_command()
            )

        self.start_server()

        response = send_request(
            self.socket_path,
            self.request()
        )

        self.assertFalse(response["ok"])

        self.assertEqual(
            response["error"],
            "Operator queue full"
        )

    def test_timeout_cancels_pending_command(self):

        self.start_server()

        response = send_request(
            self.socket_path,
            self.request()
        )

        self.assertFalse(response["ok"])

        self.assertIn(
            "cancelled",
            response["error"]
        )

        command = (
            self.server.commands.get_nowait()
        )

        try:

            self.assertTrue(
                command.future.cancelled()
            )

        finally:

            self.server.commands.task_done()

    def test_cancelled_command_not_executed(self):

        command = self.queued_command()

        command.future.cancel()

        self.server.commands.put_nowait(
            command
        )

        service = Mock()

        self.server.process_one(service)

        service.execute.assert_not_called()

    def test_command_failure_propagation(self):

        command = self.queued_command()

        self.server.commands.put_nowait(
            command
        )

        service = Mock()

        service.execute.side_effect = (
            RuntimeError("Database failure")
        )

        with self.assertRaises(RuntimeError):

            self.server.process_one(
                service
            )

        self.assertTrue(
            command.future.done()
        )

        with self.assertRaises(RuntimeError):

            command.future.result()

    def test_socket_cleanup(self):

        self.start_server()

        self.server.stop()

        self.server.join(timeout=3)

        self.assertFalse(
            self.server.is_alive()
        )

        self.assertFalse(
            os.path.lexists(
                self.socket_path
            )
        )

    def test_active_socket_protection(self):

        self.start_server()

        second = OperatorServer()

        with self.assertRaises(RuntimeError):

            second.open_socket()

        self.assertTrue(
            os.path.exists(
                self.socket_path
            )
        )

    def test_cli_list_request(self):

        args = build_parser().parse_args(
            ["list"]
        )

        request = build_request(args)

        self.assertEqual(
            request["command"],
            "list"
        )

        self.assertIn(
            "request_id",
            request
        )

        self.assertNotIn(
            "operator_id",
            request
        )

    def test_cli_resolution_validation(self):

        parser = build_parser()

        with self.assertRaises(SystemExit):

            parser.parse_args([
                "resolve",
                str(uuid4())
            ])

        args = parser.parse_args([
            "resolve",
            str(uuid4()),
            "--verified",
            "--note",
            "Simulated recovery verified"
        ])

        request = build_request(args)

        self.assertTrue(
            request["verified_recovery"]
        )

        self.assertEqual(
            request["note"],
            "Simulated recovery verified"
        )

    def test_cli_request_id_reuse(self):

        request_id = str(uuid4())

        args = build_parser().parse_args([
            "--request-id",
            request_id,
            "stats"
        ])

        first = build_request(args)

        second = build_request(args)

        self.assertEqual(
            first,
            second
        )

    def test_runtime_processes_operator_command(self):

        runtime = MQTTRuntime(
            self.engine,
            self.store
        )

        command = self.queued_command()

        runtime.operator_server.commands.put_nowait(
            command
        )

        self.assertTrue(
            runtime.messages.empty()
        )

        original = (
            runtime.operator_server.process_one
        )

        def process_and_stop(service):

            try:

                return original(service)

            finally:

                runtime.request_stop()

        with patch.object(
            runtime.operator_server,
            "process_one",
            side_effect=process_and_stop
        ):

            runtime.processing_loop()

        response = command.future.result(
            timeout=1
        )

        self.assertTrue(response["ok"])

        self.assertEqual(
            response["result"]["active_incidents"],
            0
        )


if __name__ == "__main__":

    unittest.main()

import os
import json
import math
import stat
import queue
import socket
import struct
import logging
import threading

from pathlib import Path
from dataclasses import dataclass
from concurrent.futures import Future
from concurrent.futures import TimeoutError

from pydantic import ValidationError

from operator_service import OperatorRequest


logger = logging.getLogger(__name__)


@dataclass
class QueuedCommand:

    request: OperatorRequest
    future: Future


class OperatorServer(threading.Thread):

    def __init__(self):

        super().__init__(
            name="operator-server",
            daemon=True
        )

        self.socket_path = Path(
            os.getenv(
                "OPERATOR_SOCKET_PATH",
                "/app/run/operator.sock"
            )
        )

        self.command_timeout = float(
            os.getenv(
                "OPERATOR_COMMAND_TIMEOUT",
                "10"
            )
        )

        self.io_timeout = float(
            os.getenv(
                "OPERATOR_SOCKET_IO_TIMEOUT",
                "3"
            )
        )

        self.max_request_bytes = int(
            os.getenv(
                "OPERATOR_MAX_REQUEST_BYTES",
                "16384"
            )
        )

        self.max_response_bytes = int(
            os.getenv(
                "OPERATOR_MAX_RESPONSE_BYTES",
                "4194304"
            )
        )

        queue_size = int(
            os.getenv(
                "OPERATOR_QUEUE_MAX_SIZE",
                "32"
            )
        )

        if (
            queue_size < 1
            or self.max_request_bytes < 256
            or self.max_response_bytes < 1024
            or not math.isfinite(
                self.command_timeout
            )
            or not math.isfinite(
                self.io_timeout
            )
            or self.command_timeout <= 0
            or self.io_timeout <= 0
        ):

            raise ValueError(
                "Invalid operator server configuration"
            )

        self.commands = queue.Queue(
            maxsize=queue_size
        )

        self.stop_event = threading.Event()

        self.listener = None
        self.socket_identity = None

        # Only the service UID is authorized.
        self.allowed_uid = os.geteuid()

    def open_socket(self):

        directory = self.socket_path.parent

        directory.mkdir(
            parents=True,
            exist_ok=True,
            mode=0o700
        )

        info = directory.lstat()

        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):

            raise PermissionError(
                "Socket directory must be owned "
                "by the service UID with mode 0700"
            )

        if os.path.lexists(self.socket_path):

            info = self.socket_path.lstat()

            if (
                not stat.S_ISSOCK(info.st_mode)
                or info.st_uid != os.geteuid()
            ):

                raise RuntimeError(
                    "Unsafe existing socket path"
                )

            # Check whether another server is active.
            with socket.socket(
                socket.AF_UNIX,
                socket.SOCK_STREAM
            ) as probe:

                probe.settimeout(
                    self.io_timeout
                )

                try:

                    probe.connect(
                        str(self.socket_path)
                    )

                except ConnectionRefusedError:

                    self.socket_path.unlink()

                else:

                    raise RuntimeError(
                        "Operator server already running"
                    )

        listener = socket.socket(
            socket.AF_UNIX,
            socket.SOCK_STREAM
        )

        try:

            listener.bind(
                str(self.socket_path)
            )

            info = self.socket_path.lstat()

            self.socket_identity = (
                info.st_dev,
                info.st_ino
            )

            os.chmod(
                self.socket_path,
                0o600
            )

            listener.listen(16)

            listener.settimeout(0.2)

            self.listener = listener

        except Exception:

            listener.close()
            self.cleanup_socket()

            raise

    def cleanup_socket(self):

        if self.socket_identity is None:
            return

        try:

            info = self.socket_path.lstat()

            identity = (
                info.st_dev,
                info.st_ino
            )

            if (
                stat.S_ISSOCK(info.st_mode)
                and identity == self.socket_identity
            ):

                self.socket_path.unlink()

        except FileNotFoundError:

            pass

        self.socket_identity = None

    def get_peer_uid(self, connection):

        credentials = connection.getsockopt(
            socket.SOL_SOCKET,
            socket.SO_PEERCRED,
            struct.calcsize("3i")
        )

        pid, uid, gid = struct.unpack(
            "3i",
            credentials
        )

        return uid

    def receive_request(self, connection):

        with connection.makefile("rb") as stream:

            raw = stream.readline(
                self.max_request_bytes + 1
            )

        if not raw:

            raise ValueError(
                "Empty request"
            )

        if len(raw) > self.max_request_bytes:

            raise ValueError(
                "Request too large"
            )

        if not raw.endswith(b"\n"):

            raise ValueError(
                "Incomplete request"
            )

        data = json.loads(
            raw.decode("utf-8")
        )

        if not isinstance(data, dict):

            raise ValueError(
                "JSON object required"
            )

        if "operator_id" in data:

            raise ValueError(
                "Client-supplied operator identity "
                "is not allowed"
            )

        return data

    def send_response(
        self,
        connection,
        response
    ):

        payload = (
            json.dumps(
                response,
                allow_nan=False
            ).encode("utf-8")
            + b"\n"
        )

        if len(payload) > self.max_response_bytes:

            payload = (
                json.dumps({
                    "ok": False,
                    "request_id": response.get(
                        "request_id"
                    ),
                    "error": "Response too large; "
                             "use a smaller query"
                }).encode("utf-8")
                + b"\n"
            )

        connection.sendall(payload)

    def handle_connection(self, connection):

        connection.settimeout(
            self.io_timeout
        )

        try:

            uid = self.get_peer_uid(
                connection
            )

            if uid != self.allowed_uid:

                self.send_response(
                    connection,
                    {
                        "ok": False,
                        "error": "Access denied"
                    }
                )

                return

            data = self.receive_request(
                connection
            )

            data["operator_id"] = f"uid:{uid}"

            request = OperatorRequest.model_validate(
                data
            )

        except (
            ValueError,
            UnicodeError,
            ValidationError,
            OSError
        ):

            self.send_response(
                connection,
                {
                    "ok": False,
                    "error": "Invalid operator request"
                }
            )

            return

        future = Future()

        command = QueuedCommand(
            request=request,
            future=future
        )

        try:

            self.commands.put_nowait(
                command
            )

        except queue.Full:

            self.send_response(
                connection,
                {
                    "ok": False,
                    "request_id": str(
                        request.request_id
                    ),
                    "error": "Operator queue full"
                }
            )

            return

        try:

            response = future.result(
                timeout=self.command_timeout
            )

        except TimeoutError:

            cancelled = future.cancel()

            response = {
                "ok": False,
                "request_id": str(
                    request.request_id
                ),
                "error": (
                    "Command cancelled before execution"
                    if cancelled
                    else "Command outcome unknown; "
                         "inspect state or retry "
                         "with the same request ID"
                )
            }

        except Exception:

            response = {
                "ok": False,
                "request_id": str(
                    request.request_id
                ),
                "error": "Command execution failed; "
                         "inspect state before retrying"
            }

        self.send_response(
            connection,
            response
        )

    def process_one(self, service):

        # This method must only be called
        # by the main processing thread.

        try:

            command = self.commands.get_nowait()

        except queue.Empty:

            return False

        try:

            if not command.future.set_running_or_notify_cancel():

                return True

            try:

                result = service.execute(
                    command.request
                )

            except Exception as exc:

                command.future.set_exception(exc)

                # Propagate unexpected failures
                # to the main runtime.
                raise

            else:

                command.future.set_result(
                    result
                )

            return True

        finally:

            self.commands.task_done()

    def cancel_pending(self):

        while True:

            try:

                command = self.commands.get_nowait()

            except queue.Empty:

                break

            try:

                command.future.cancel()

            finally:

                self.commands.task_done()

    def stop(self):

        self.stop_event.set()

        self.cancel_pending()

    def run(self):

        if self.listener is None:

            raise RuntimeError(
                "Call open_socket() before start()"
            )

        logger.info(
            "OPERATOR SERVER READY | socket=%s",
            self.socket_path
        )

        try:

            while not self.stop_event.is_set():

                try:

                    connection, _ = (
                        self.listener.accept()
                    )

                except socket.timeout:

                    continue

                with connection:

                    if self.stop_event.is_set():
                        break

                    try:

                        self.handle_connection(
                            connection
                        )

                    except Exception:

                        logger.exception(
                            "Operator connection failed"
                        )

        finally:

            self.stop_event.set()

            self.cancel_pending()

            self.listener.close()

            self.cleanup_socket()

            logger.info(
                "OPERATOR SERVER STOPPED"
            )

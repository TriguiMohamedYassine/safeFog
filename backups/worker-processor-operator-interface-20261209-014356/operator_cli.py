import os
import sys
import json
import socket
import argparse

from uuid import UUID, uuid4


def build_parser():

    parser = argparse.ArgumentParser(
        description="SafeFog Operator CLI"
    )

    parser.add_argument(
        "--socket",
        default=os.getenv(
            "OPERATOR_SOCKET_PATH",
            "/app/run/operator.sock"
        )
    )

    parser.add_argument(
        "--request-id",
        type=UUID,
        default=None
    )

    parser.add_argument(
        "--json",
        action="store_true",
        help="Display raw JSON response"
    )

    commands = parser.add_subparsers(
        dest="command",
        required=True
    )

    commands.add_parser(
        "list",
        help="List active incidents"
    )

    commands.add_parser(
        "stats",
        help="Display system statistics"
    )

    inspect = commands.add_parser(
        "inspect",
        help="Inspect an incident"
    )

    inspect.add_argument(
        "incident_id",
        type=UUID
    )

    acknowledge = commands.add_parser(
        "acknowledge",
        help="Acknowledge an active incident"
    )

    acknowledge.add_argument(
        "incident_id",
        type=UUID
    )

    acknowledge.add_argument(
        "--note",
        default=None
    )

    resolve = commands.add_parser(
        "resolve",
        help="Confirm independently verified recovery"
    )

    resolve.add_argument(
        "incident_id",
        type=UUID
    )

    resolve.add_argument(
        "--verified",
        action="store_true",
        required=True
    )

    resolve.add_argument(
        "--note",
        required=True
    )

    audit = commands.add_parser(
        "audit",
        help="Display operator command history"
    )

    audit.add_argument(
        "--limit",
        type=int,
        default=None
    )

    return parser


def build_request(args):

    request = {
        "request_id": str(
            args.request_id or uuid4()
        ),
        "command": args.command
    }

    incident_id = getattr(
        args,
        "incident_id",
        None
    )

    if incident_id is not None:

        request["incident_id"] = str(
            incident_id
        )

    note = getattr(
        args,
        "note",
        None
    )

    if note is not None:

        request["note"] = note

    if args.command == "resolve":

        request["verified_recovery"] = (
            args.verified
        )

    limit = getattr(
        args,
        "limit",
        None
    )

    if limit is not None:

        request["limit"] = limit

    return request


def send_request(socket_path, request):

    timeout = (
        float(
            os.getenv(
                "OPERATOR_COMMAND_TIMEOUT",
                "10"
            )
        )
        + 2 * float(
            os.getenv(
                "OPERATOR_SOCKET_IO_TIMEOUT",
                "3"
            )
        )
        + 2
    )

    max_response = int(
        os.getenv(
            "OPERATOR_MAX_RESPONSE_BYTES",
            "4194304"
        )
    )

    payload = (
        json.dumps(request).encode("utf-8")
        + b"\n"
    )

    with socket.socket(
        socket.AF_UNIX,
        socket.SOCK_STREAM
    ) as connection:

        connection.settimeout(timeout)

        connection.connect(socket_path)

        connection.sendall(payload)

        with connection.makefile("rb") as stream:

            raw = stream.readline(
                max_response + 1
            )

        if (
            not raw
            or len(raw) > max_response
            or not raw.endswith(b"\n")
        ):

            raise RuntimeError(
                "Invalid or incomplete server response"
            )

        response = json.loads(
            raw.decode("utf-8")
        )

        if not isinstance(response, dict):

            raise RuntimeError(
                "Unexpected response format"
            )

        return response


def yes_no(value):

    return "Yes" if value else "No"


def display_response(
    command,
    response,
    raw_json=False
):

    if raw_json:

        print(
            json.dumps(
                response,
                indent=2,
                ensure_ascii=False
            )
        )

        return

    if not response.get("ok"):

        print(
            "COMMAND REJECTED:",
            response.get(
                "error",
                "Unknown error"
            )
        )

        return

    result = response.get(
        "result", {}
    )

    if response.get("replayed"):

        print(
            "Previously recorded result"
        )

    if command == "list":

        incidents = result["incidents"]

        print(
            f"ACTIVE INCIDENTS: {len(incidents)}"
        )

        for incident in incidents:

            print("-" * 60)

            print(
                "Incident ID:",
                incident["incident_id"]
            )

            print(
                "Event:",
                incident["event_type"]
            )

            print(
                "Severity:",
                incident["severity"].upper()
            )

            print(
                "Entity:",
                incident["entity_id"]
            )

            print(
                "Zone:",
                incident["zone"]
            )

            print(
                "Duration:",
                incident["duration_seconds"],
                "seconds"
            )

            print(
                "Acknowledged:",
                yes_no(
                    incident["acknowledged"]
                )
            )

            print(
                "Escalated:",
                yes_no(
                    incident["escalated"]
                )
            )

            print(
                "Sensor data stale:",
                yes_no(
                    incident["sensor_data_stale"]
                )
            )

            print(
                "Recovery candidate:",
                yes_no(
                    incident["recovery_candidate"]
                )
            )

    elif command == "stats":

        print("SAFEFOG STATISTICS")

        for key, value in result.items():

            print(
                f"{key.replace('_', ' ').title():25}"
                f": {value}"
            )

    elif command == "audit":

        records = result["records"]

        print(
            f"OPERATOR AUDIT: {len(records)} records"
        )

        for record in records:

            print("-" * 60)

            print(
                "Request ID:",
                record["request_id"]
            )

            print(
                "Operator:",
                record["operator_id"]
            )

            print(
                "Command:",
                record["command"]
            )

            print(
                "Outcome:",
                record["outcome"]
            )

            print(
                "Requested at:",
                record["requested_at"]
            )

            if record.get("incident_id"):

                print(
                    "Incident:",
                    record["incident_id"]
                )

    else:

        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            )
        )


def main():

    parser = build_parser()

    args = parser.parse_args()

    request = build_request(args)

    # Preserve the request ID even if the
    # connection fails after submission.
    print(
        "Request ID:",
        request["request_id"],
        file=sys.stderr
    )

    try:

        response = send_request(
            args.socket,
            request
        )

    except (
        OSError,
        ValueError,
        RuntimeError
    ) as exc:

        print(
            "Operator communication failed:",
            exc,
            file=sys.stderr
        )

        print(
            "If execution may have started, "
            "inspect state before retrying. "
            "Reuse the same request ID.",
            file=sys.stderr
        )

        return 2

    display_response(
        args.command,
        response,
        raw_json=args.json
    )

    return 0 if response.get("ok") else 1


if __name__ == "__main__":

    raise SystemExit(main())

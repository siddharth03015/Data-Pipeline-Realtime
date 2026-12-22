from __future__ import annotations

import json
import os
import socket
import time
from datetime import datetime
from typing import Any

from airflow.decorators import dag, task


DOCKER_SOCKET_PATH = os.getenv("DOCKER_SOCKET_PATH", "/var/run/docker.sock")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_CONTAINER = os.getenv("POSTGRES_CONTAINER", "realtime-postgres")
KAFKA_CONTAINER = os.getenv("KAFKA_CONTAINER", "realtime-kafka")
PRODUCER_CONTAINER = os.getenv("PRODUCER_CONTAINER", "realtime-producer")
SPARK_CONTAINER = os.getenv("SPARK_CONTAINER", "realtime-spark")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transaction-events")
POSTGRES_USER = os.getenv("POSTGRES_USER", "analytics_user")
POSTGRES_DB = os.getenv("POSTGRES_DB", "analytics")


def decode_chunked_body(body: bytes) -> bytes:
    decoded = b""
    index = 0
    while index < len(body):
        line_end = body.find(b"\r\n", index)
        if line_end == -1:
            break

        chunk_size_text = body[index:line_end].split(b";", 1)[0].strip()
        if not chunk_size_text:
            break

        chunk_size = int(chunk_size_text, 16)
        index = line_end + 2

        if chunk_size == 0:
            break

        decoded += body[index : index + chunk_size]
        index += chunk_size + 2

    return decoded


def parse_http_status_code(status_line: str) -> int:
    parts = status_line.split()
    if len(parts) < 2:
        raise RuntimeError(f"Malformed HTTP status line from Docker: {status_line!r}")
    return int(parts[1])


def docker_request(
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    timeout: int = 60,
) -> tuple[int, str, bytes]:
    encoded_body = b""
    headers = ""
    if body is not None:
        encoded_body = json.dumps(body).encode("utf-8")
        headers = "Content-Type: application/json\r\n"

    request = (
        f"{method} {path} HTTP/1.1\r\n"
        "Host: docker\r\n"
        f"{headers}"
        f"Content-Length: {len(encoded_body)}\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("utf-8") + encoded_body

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout)
        client.connect(DOCKER_SOCKET_PATH)
        client.sendall(request)
        response = b""
        while True:
            chunk = client.recv(4096)
            if not chunk:
                break
            response += chunk

    header_bytes, _, response_body = response.partition(b"\r\n\r\n")
    header_text = header_bytes.decode("utf-8", errors="replace")
    header_lines = header_text.splitlines()
    if not header_lines:
        raise RuntimeError("Empty HTTP response received from Docker daemon")

    status_line = header_lines[0]
    status_code = parse_http_status_code(status_line)
    if "transfer-encoding: chunked" in header_text.lower():
        response_body = decode_chunked_body(response_body)

    return status_code, status_line, response_body


def start_container(container_name: str) -> None:
    status_code, status_line, response_body = docker_request(
        "POST", f"/containers/{container_name}/start"
    )

    if status_code == 204:
        print(json.dumps({"container": container_name, "status": "started"}))
        return

    if status_code == 304:
        print(json.dumps({"container": container_name, "status": "already_running"}))
        return

    error_detail = response_body.decode("utf-8", errors="replace").strip()
    raise RuntimeError(
        f"Could not start {container_name}. Docker response: {status_line}. {error_detail}"
    )


def parse_docker_stream(output: bytes) -> tuple[str, str]:
    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    index = 0
    saw_frame = False

    while index + 8 <= len(output):
        stream_type = output[index]
        padding = output[index + 1 : index + 4]
        if stream_type not in (0, 1, 2) or padding != b"\x00\x00\x00":
            break

        stream_length = int.from_bytes(output[index + 4 : index + 8], byteorder="big")
        index += 8
        if index + stream_length > len(output):
            break

        saw_frame = True
        payload = output[index : index + stream_length]
        index += stream_length

        if stream_length == 0:
            continue

        if stream_type == 2:
            stderr_chunks.append(payload)
        else:
            stdout_chunks.append(payload)

    if saw_frame:
        return (
            b"".join(stdout_chunks).decode("utf-8", errors="replace"),
            b"".join(stderr_chunks).decode("utf-8", errors="replace"),
        )

    return output.decode("utf-8", errors="replace"), ""


def exec_in_container(container_name: str, command: list[str]) -> tuple[str, str]:
    create_code, create_status, create_body = docker_request(
        "POST",
        f"/containers/{container_name}/exec",
        {
            "AttachStdout": True,
            "AttachStderr": True,
            "Cmd": command,
        },
    )
    if create_code != 201:
        error_detail = create_body.decode("utf-8", errors="replace").strip()
        raise RuntimeError(
            f"Could not create exec in {container_name}. Docker response: {create_status}. {error_detail}"
        )

    exec_id = json.loads(create_body.decode("utf-8"))["Id"]
    start_code, start_status, output = docker_request(
        "POST",
        f"/exec/{exec_id}/start",
        {"Detach": False, "Tty": False},
    )
    if start_code != 200:
        error_detail = output.decode("utf-8", errors="replace").strip()
        raise RuntimeError(
            f"Could not start exec in {container_name}. Docker response: {start_status}. {error_detail}"
        )

    inspect_code, inspect_status, inspect_body = docker_request("GET", f"/exec/{exec_id}/json")
    if inspect_code != 200:
        error_detail = inspect_body.decode("utf-8", errors="replace").strip()
        raise RuntimeError(
            f"Could not inspect exec in {container_name}. Docker response: {inspect_status}. {error_detail}"
        )

    exit_code = json.loads(inspect_body.decode("utf-8"))["ExitCode"]
    stdout, stderr = parse_docker_stream(output)
    if exit_code != 0:
        combined = "\n".join(part for part in (stdout.strip(), stderr.strip()) if part)
        raise RuntimeError(
            f"Command failed in {container_name} with exit code {exit_code}: {combined}"
        )

    if stdout.strip():
        print(stdout)
    if stderr.strip():
        print(stderr)
    return stdout, stderr


def get_analytics_row_count() -> int:
    stdout, _ = exec_in_container(
        POSTGRES_CONTAINER,
        [
            "psql",
            "-U",
            POSTGRES_USER,
            "-d",
            POSTGRES_DB,
            "-t",
            "-A",
            "-c",
            "select count(*) from analytics_events;",
        ],
    )
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError("No output returned when querying analytics_events row count")
    return int(lines[-1])


@dag(
    dag_id="realtime_pipeline_dag",
    description="Start the beginner real-time pipeline services.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["beginner", "kafka", "spark", "postgres"],
)
def realtime_pipeline_dag():
    @task
    def check_postgres_ready() -> None:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                with socket.create_connection((POSTGRES_HOST, POSTGRES_PORT), timeout=5):
                    print(json.dumps({"service": "postgres", "status": "ready"}))
                    return
            except OSError:
                time.sleep(3)

        raise RuntimeError("PostgreSQL did not become ready within 60 seconds")

    @task
    def check_kafka_ready() -> None:
        exec_in_container(
            KAFKA_CONTAINER,
            ["cub", "kafka-ready", "-b", KAFKA_BOOTSTRAP_SERVERS, "1", "30"],
        )
        print(json.dumps({"service": "kafka", "status": "ready"}))

    @task
    def create_kafka_topic() -> None:
        exec_in_container(
            KAFKA_CONTAINER,
            [
                "kafka-topics",
                "--bootstrap-server",
                KAFKA_BOOTSTRAP_SERVERS,
                "--create",
                "--if-not-exists",
                "--topic",
                KAFKA_TOPIC,
                "--partitions",
                "1",
                "--replication-factor",
                "1",
            ],
        )
        print(json.dumps({"topic": KAFKA_TOPIC, "status": "created_or_already_exists"}))

    @task
    def start_producer() -> None:
        start_container(PRODUCER_CONTAINER)

    @task
    def start_spark_stream() -> None:
        start_container(SPARK_CONTAINER)

    @task
    def verify_rows_are_increasing() -> None:
        starting_count = get_analytics_row_count()
        for attempt in range(1, 19):
            time.sleep(10)
            current_count = get_analytics_row_count()
            print(
                json.dumps(
                    {
                        "attempt": attempt,
                        "starting_count": starting_count,
                        "current_count": current_count,
                    }
                )
            )
            if current_count > starting_count:
                print(json.dumps({"status": "rows_increased"}))
                return

        raise RuntimeError("analytics_events row count did not increase within 180 seconds")

    postgres_ready = check_postgres_ready()
    kafka_ready = check_kafka_ready()
    topic_ready = create_kafka_topic()
    producer_started = start_producer()
    spark_started = start_spark_stream()
    rows_verified = verify_rows_are_increasing()

    [postgres_ready, kafka_ready] >> topic_ready >> producer_started >> spark_started >> rows_verified


realtime_pipeline_dag()

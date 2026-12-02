"""Run the release server, its embedded mosquitto and fake a75s on loopback.

    uv run python -m tests.sim.run --fixture tests/fixtures/a75/interim_02.20.60 --port-base 21100

listens on HTTPS port-base, MQTT TLS port-base + 1 and the plain backend broker port-base + 2,
until SIGINT or SIGTERM. The admin password is "simulator", the protocol login is
sim@example.com with PIN 123456, and each robot's DUID and local key are printed on start.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import signal
import socket
import ssl
import tempfile
import threading
import time
from typing import Any, TypeVar

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from roborock_local_server.config import load_config, resolve_paths
from roborock_local_server.security import hash_password
from roborock_local_server.server import ReleaseSupervisor
from shared.routine_runner import _RoutineMqttClient

from .fake_robot import DEFAULT_FIXTURE, LOGGER, FakeRobot, RobotIdentity

T = TypeVar("T")

STACK_FQDN = "api-roborock.example.com"
ADMIN_PASSWORD = "simulator"
PROTOCOL_LOGIN_EMAIL = "sim@example.com"
PROTOCOL_LOGIN_PIN = "123456"
# Every robot the server knows from boot. The topic bridge reads new device records at most
# every 2 seconds, so robots added later are known up front rather than onboarded live.
ROBOT_SLOTS = 4


@dataclass(frozen=True)
class SimPorts:
    https: int
    mqtt_tls: int
    broker: int

    @classmethod
    def from_base(cls, base: int) -> SimPorts:
        return cls(https=base, mqtt_tls=base + 1, broker=base + 2)

    @classmethod
    def free(cls) -> SimPorts:
        sockets = [socket.socket() for _ in range(3)]
        try:
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            https, mqtt_tls, broker = (sock.getsockname()[1] for sock in sockets)
        finally:
            for sock in sockets:
                sock.close()
        return cls(https=https, mqtt_tls=mqtt_tls, broker=broker)


def make_certificate(common_name: str = STACK_FQDN) -> tuple[bytes, bytes]:
    """A self-signed certificate and its key, both PEM."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    now = datetime.now(timezone.utc)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(common_name)]), critical=False)
        .sign(private_key=key, algorithm=hashes.SHA256())
    )
    key_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()
    )
    return cert.public_bytes(serialization.Encoding.PEM), key_pem


def certificate_der(cert_pem: bytes) -> bytes:
    return x509.load_pem_x509_certificate(cert_pem).public_bytes(serialization.Encoding.DER)


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError(f"condition not met within {timeout}s")
        await asyncio.sleep(0.02)


def _config_toml(ports: SimPorts) -> str:
    return f"""
[network]
stack_fqdn = "{STACK_FQDN}"
bind_host = "127.0.0.1"
https_port = {ports.https}
mqtt_tls_port = {ports.mqtt_tls}

[broker]
mode = "embedded"
port = {ports.broker}
enable_topic_bridge = true

[storage]
data_dir = "data"

[tls]
mode = "provided"
cert_file = "certs/fullchain.pem"
key_file = "certs/privkey.pem"

[admin]
password_hash = "{hash_password(ADMIN_PASSWORD, iterations=10_000)}"
session_secret = "simulator-session-secret-0123456789"
protocol_login_email = "{PROTOCOL_LOGIN_EMAIL}"
protocol_login_pin_hash = "{hash_password(PROTOCOL_LOGIN_PIN, iterations=10_000)}"
"""


def _credentials_json(identities: list[RobotIdentity]) -> str:
    devices = [
        {
            "did": identity.did,
            "duid": identity.duid,
            "name": identity.name,
            "model": identity.model,
            "localkey": identity.local_key,
            "local_key_source": "simulator",
            "device_mqtt_usr": identity.mqtt_user,
            "device_mqtt_pass": identity.mqtt_password,
        }
        for identity in identities
    ]
    return json.dumps({"schema_version": 2, "devices": devices}, indent=2) + "\n"


class Simulator:
    """A ReleaseSupervisor with its embedded mosquitto and fake a75s, run on its own event-loop thread.

    Every public method blocks until the work is done on that loop, so tests and the CLI drive it alike.
    """

    def __init__(self, workdir: Path, *, ports: SimPorts, fixture_dir: Path = DEFAULT_FIXTURE) -> None:
        self.workdir = workdir
        self.ports = ports
        self.fixture_dir = fixture_dir
        self.identities = [RobotIdentity.numbered(number) for number in range(1, ROBOT_SLOTS + 1)]
        self.robots: list[FakeRobot] = []
        self.supervisor: ReleaseSupervisor | None = None
        self.boot_seconds: float | None = None
        self._app_clients: dict[str, _RoutineMqttClient] = {}
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="sim-a75-loop", daemon=True)

    @property
    def robot(self) -> FakeRobot:
        return self.robots[0]

    @property
    def https_url(self) -> str:
        return f"https://127.0.0.1:{self.ports.https}"

    def call(self, coro: Coroutine[Any, Any, T], timeout: float = 30.0) -> T:
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout)

    def start(self, robots: int = 1) -> None:
        started = time.monotonic()
        self._thread.start()
        try:
            self.call(self._start(robots))
        except BaseException:
            self.stop()
            raise
        self.boot_seconds = time.monotonic() - started

    def stop(self) -> None:
        if not self._thread.is_alive():
            return
        try:
            self.call(self._stop())
            self.call(self._loop.shutdown_default_executor())
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=10)
            self._loop.close()

    def add_robot(self) -> FakeRobot:
        return self.call(self._add_robot())

    def restart_robot(self, robot: FakeRobot) -> None:
        self.call(robot.stop())
        self.call(robot.start())

    def command(self, method: str, params: Any = None, *, robot: FakeRobot | None = None, timeout: float = 5.0) -> Any:
        """Send one RPC as the server's app client does, through mosquitto, the topic bridge and the TLS proxy."""
        return self.call(self._command(robot or self.robot, method, params, timeout), timeout + 5)

    def reload_tls(self) -> bytes:
        """Write a new certificate pair, reload the running listeners, and return the new certificate (DER)."""
        return self.call(self._reload_tls())

    def served_certificate(self) -> bytes:
        """The certificate (DER) a new TLS client of the MQTT listener receives."""
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        with socket.create_connection(("127.0.0.1", self.ports.mqtt_tls), timeout=5) as raw:
            with context.wrap_socket(raw) as tls:
                return tls.getpeercert(binary_form=True)

    def _write_files(self) -> Path:
        config_file = self.workdir / "config.toml"
        (self.workdir / "certs").mkdir(parents=True, exist_ok=True)
        config_file.write_text(_config_toml(self.ports), encoding="utf-8")
        cert, key = make_certificate()
        (self.workdir / "certs" / "fullchain.pem").write_bytes(cert)
        (self.workdir / "certs" / "privkey.pem").write_bytes(key)
        config = load_config(config_file)
        paths = resolve_paths(config_file, config)
        paths.runtime_dir.mkdir(parents=True, exist_ok=True)
        paths.runtime_credentials_path.write_text(_credentials_json(self.identities), encoding="utf-8")
        return config_file

    async def _start(self, robots: int) -> None:
        config_file = self._write_files()
        config = load_config(config_file)
        self.supervisor = ReleaseSupervisor(config=config, paths=resolve_paths(config_file, config))
        await self.supervisor.start()
        for _ in range(robots):
            await self._add_robot()

    async def _stop(self) -> None:
        for client in self._app_clients.values():
            await client.close()
        self._app_clients.clear()
        for robot in self.robots:
            await robot.stop()
        if self.supervisor is not None:
            try:
                # A connection that closes after the proxy stops would restart its trace worker thread.
                await wait_until(lambda: self.supervisor.runtime_state.health_snapshot()["active_mqtt_connections"] == 0)
            except TimeoutError:
                pass
            finally:
                await self.supervisor.stop()

    async def _add_robot(self) -> FakeRobot:
        identity = self.identities[len(self.robots)]
        robot = FakeRobot(identity, host="127.0.0.1", port=self.ports.mqtt_tls, fixture_dir=self.fixture_dir)
        await robot.start()
        self.robots.append(robot)
        return robot

    async def _command(self, robot: FakeRobot, method: str, params: Any, timeout: float) -> Any:
        duid = robot.identity.duid
        client = self._app_clients.get(duid)
        if client is None:
            device = self.supervisor.runtime_credentials.resolve_device(duid=duid)
            client = _RoutineMqttClient(self.supervisor.context, device, LOGGER)
            await client.connect()
            self._app_clients[duid] = client
        return await asyncio.wait_for(client.send_command(method, params), timeout)

    async def _reload_tls(self) -> bytes:
        cert, key = make_certificate()
        paths = self.supervisor.paths
        paths.cert_file.write_bytes(cert)
        paths.key_file.write_bytes(key)
        await self.supervisor.reload_tls_services()
        return certificate_der(cert)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fixture", type=Path, default=DEFAULT_FIXTURE, help="capture directory the robots answer from")
    parser.add_argument("--port-base", type=int, help="first of three consecutive ports; free ports when omitted")
    parser.add_argument("--robots", type=int, default=1, choices=range(1, ROBOT_SLOTS + 1))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    ports = SimPorts.from_base(args.port_base) if args.port_base is not None else SimPorts.free()
    with tempfile.TemporaryDirectory(prefix="sim-a75-") as workdir:
        sim = Simulator(Path(workdir), ports=ports, fixture_dir=args.fixture)
        sim.start(robots=args.robots)
        try:
            print(f"https {sim.https_url}  mqtt tls 127.0.0.1:{ports.mqtt_tls}  broker 127.0.0.1:{ports.broker}", flush=True)
            for robot in sim.robots:
                print(f"robot duid={robot.identity.duid} did={robot.identity.did} local_key={robot.identity.local_key}", flush=True)
            stop.wait()
        finally:
            sim.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

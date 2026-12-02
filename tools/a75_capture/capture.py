"""Record a Roborock a75's answers to read-only RPCs, and decode the app traffic the server traced.

Three modes share one output format and the anonymizer:

* default: connect to the server's MQTT broker as an app client, the way the routine runner
  does, send each read-only method once, and write one JSON file per answered method under --out.
* --decode TRACE: read a decompiled_mqtt.jsonl the server wrote and write the RPC exchanges
  it holds to the --out file.
* --record: remember where the server's live trace ends, wait for Enter, then decode only
  what the server traced in between.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, fields
import json
import logging
from pathlib import Path
import sys
import time
from typing import Any

from roborock.data.code_mappings import RoborockProductNickname
from roborock.device_features import DeviceFeatures
from roborock.exceptions import RoborockException
from roborock.protocols.v1_protocol import RequestMessage, create_map_response_decoder
from roborock.roborock_message import RoborockMessageProtocol
from roborock.roborock_typing import RoborockCommand

from roborock_local_server.bundled_backend.shared.context import ServerContext
from roborock_local_server.bundled_backend.shared.routine_runner import _RoutineMqttClient
from roborock_local_server.bundled_backend.shared.runtime_credentials import RuntimeCredentialsStore
from roborock_local_server.config import AppPaths, load_config, resolve_paths

from .anonymize import Kind, anonymize, dump_json, write_text_atomic

ALLOWLIST: tuple[RoborockCommand, ...] = (
    RoborockCommand.GET_STATUS,
    RoborockCommand.APP_GET_INIT_STATUS,
    RoborockCommand.GET_ROOM_MAPPING,
    RoborockCommand.GET_MAP_V1,
    RoborockCommand.GET_MULTI_MAPS_LIST,
    RoborockCommand.GET_CONSUMABLE,
    RoborockCommand.GET_CLEAN_SUMMARY,
    RoborockCommand.GET_TIMER,
    RoborockCommand.GET_CUSTOMIZE_CLEAN_MODE,
    RoborockCommand.GET_CARPET_MODE,
    RoborockCommand.GET_COLLISION_AVOID_STATUS,
    RoborockCommand.APP_GET_CARPET_DEEP_CLEAN_STATUS,
    RoborockCommand.GET_WASH_TOWEL_MODE,
    RoborockCommand.GET_SMART_WASH_PARAMS,
    RoborockCommand.APP_GET_DRYER_SETTING,
    RoborockCommand.GET_DND_TIMER,
    RoborockCommand.GET_NETWORK_INFO,
    RoborockCommand.GET_CHILD_LOCK_STATUS,
    RoborockCommand.GET_VALLEY_ELECTRICITY_TIMER,
    RoborockCommand.GET_SOUND_VOLUME,
    RoborockCommand.GET_DUST_COLLECTION_MODE,
    RoborockCommand.GET_HANDLE_LEAK_WATER_STATUS,
)

MAP_METHODS = frozenset({RoborockCommand.GET_MAP_V1})

DEFAULT_TIMEOUT_SECONDS = 10.0

# python-roborock's a75 home data (commit d2cda89, firmware 02.20.60), the baseline feature_diff.md
# compares a capture against. tests/fixtures/a75/interim_02.20.60 holds the file these come from.
BASELINE_FIRMWARE = "02.20.60"
BASELINE_NEW_FEATURE_INFO = 2238601361260543
BASELINE_NEW_FEATURE_INFO_STR = "100A80505EDEFFFE"

# A request's answer: the robot's RPC object without its random id, or a map upload.
Answer = dict[str, Any] | bytes


class TraceError(ValueError):
    """The trace cannot be decoded into a capture."""


class _CaptureClient(_RoutineMqttClient):
    """The routine runner's app client, resolving each request with the robot's raw answer."""

    def __init__(self, context: ServerContext, device: dict[str, str], logger: logging.Logger) -> None:
        super().__init__(context, device, logger)
        self._decode_map = create_map_response_decoder(self._security_data)
        self._map_requests: set[int] = set()

    def _on_message(self, payload: bytes) -> None:
        try:
            messages = self._decoder(payload)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("Failed to decode capture MQTT payload: %s", exc)
            return
        for message in messages:
            protocol = int(getattr(message.protocol, "value", message.protocol))
            if protocol == RoborockMessageProtocol.MAP_RESPONSE.value:
                try:
                    upload = self._decode_map(message)
                except (RoborockException, UnicodeDecodeError) as exc:
                    self._logger.warning("Failed to decode map upload: %s", exc)
                    continue
                if upload is not None:
                    self._resolve(upload.request_id, upload.data)
            elif protocol == RoborockMessageProtocol.RPC_RESPONSE.value:
                rpc = _rpc_object(message.payload)
                if rpc is None or not isinstance(rpc.get("id"), int):
                    continue
                request_id = rpc.pop("id")
                # A map request is answered by the upload; an RPC answer to it counts only as an error.
                if request_id not in self._map_requests or "error" in rpc:
                    self._resolve(request_id, rpc)

    def _resolve(self, request_id: int, answer: Answer) -> None:
        future = self._pending.pop(request_id, None)
        if future is not None and not future.done():
            future.set_result(answer)

    async def request(self, method: RoborockCommand, timeout: float) -> Answer | None:
        """Send one parameterless request and return its answer, or None on timeout."""
        request = RequestMessage(method=method, params=[])
        future = asyncio.get_running_loop().create_future()
        self._pending[request.request_id] = future
        if method in MAP_METHODS:
            self._map_requests.add(request.request_id)
        message = request.encode_message(RoborockMessageProtocol.RPC_REQUEST, security_data=self._security_data)
        try:
            await self._session.publish(self._publish_topic, self._encoder(message))
            return await asyncio.wait_for(future, timeout)
        except TimeoutError:
            return None
        finally:
            self._pending.pop(request.request_id, None)
            self._map_requests.discard(request.request_id)


def _rpc_object(payload: bytes | None) -> dict[str, Any] | None:
    try:
        rpc = json.loads(json.loads(payload or b"")["dps"]["102"])
    except (KeyError, TypeError, ValueError):
        return None
    return rpc if isinstance(rpc, dict) else None


@dataclass(frozen=True)
class Captured:
    method: RoborockCommand
    elapsed_ms: float
    answer: Answer | None

    def fixture(self) -> dict[str, Any]:
        if isinstance(self.answer, bytes):
            return {
                "method": self.method.value,
                "map_bytes": len(self.answer),
                "map_base64": base64.b64encode(self.answer).decode("ascii"),
            }
        return {"method": self.method.value, "response": self.answer}

    def summary(self) -> str:
        if self.answer is None:
            outcome = "timeout"
        elif isinstance(self.answer, bytes):
            outcome = f"map {len(self.answer)} B"
        elif "error" in self.answer:
            outcome = "error answer"
        else:
            outcome = "answered"
        return f"{self.method.value:34} {outcome:14} {self.elapsed_ms:8.1f} ms"


def load_server_context(config_file: Path) -> tuple[ServerContext, AppPaths]:
    """Build the context the routine runner gets, read-only, from the server's config."""
    config = load_config(config_file)
    paths = resolve_paths(config_file, config)
    credentials = RuntimeCredentialsStore(paths.runtime_credentials_path)
    context = ServerContext(
        api_host=config.network.stack_fqdn,
        mqtt_host=config.network.stack_fqdn,
        wood_host=config.network.stack_fqdn,
        region=config.network.region,
        protocol_login_email=config.admin.protocol_login_email,
        localkey=str(credentials.bootstrap_value("localkey", "") or ""),
        duid=str(credentials.bootstrap_value("duid", "") or ""),
        mqtt_usr=str(credentials.bootstrap_value("mqtt_usr", "") or ""),
        mqtt_passwd=str(credentials.bootstrap_value("mqtt_passwd", "") or ""),
        mqtt_clientid=str(credentials.bootstrap_value("mqtt_clientid", "") or ""),
        https_port=config.network.advertised_https_port,
        mqtt_tls_port=config.network.advertised_mqtt_tls_port,
        http_jsonl=paths.http_jsonl_path,
        mqtt_jsonl=paths.mqtt_jsonl_path,
        loggers={},
        bootstrap_encryption_enabled=False,
        runtime_credentials=credentials,
    )
    return context, paths


def server_secrets(context: ServerContext, device: dict[str, str] | None = None) -> list[tuple[Kind, str]]:
    seeds = [(Kind.TOKEN, context.mqtt_usr), (Kind.TOKEN, context.mqtt_passwd)]
    devices = [device] if device is not None else context.runtime_credentials.devices()
    for record in devices:
        seeds += [
            (Kind.DUID, record.get("duid", "")),
            (Kind.DID, record.get("did", "")),
            (Kind.LOCAL_KEY, record.get("localkey", "")),
            (Kind.TOKEN, record.get("device_mqtt_usr", "")),
            (Kind.TOKEN, record.get("device_mqtt_pass", "")),
        ]
    return seeds


def feature_diff(init_status: dict[str, Any]) -> str:
    """Compare an app_get_init_status answer's feature bits with python-roborock's a75 baseline.

    The baseline home data has no feature_info list, so both sides use the captured one and
    only the two feature bitfields can differ.
    """
    result = init_status["result"]
    status = result[0] if isinstance(result, list) else result
    feature_info = status.get("feature_info") or []
    sides = {
        "baseline": (BASELINE_NEW_FEATURE_INFO, BASELINE_NEW_FEATURE_INFO_STR),
        "captured": (int(status["new_feature_info"]), str(status.get("new_feature_info_str") or "")),
    }
    flags = {
        name: asdict(DeviceFeatures.from_feature_flags(bits, bits_str, feature_info, RoborockProductNickname.PEARL))
        for name, (bits, bits_str) in sides.items()
    }
    changed = [
        field.name
        for field in fields(DeviceFeatures)
        if isinstance(flags["baseline"][field.name], bool) and flags["baseline"][field.name] != flags["captured"][field.name]
    ]
    lines = [
        f"# a75 feature bits, capture against python-roborock {BASELINE_FIRMWARE}",
        "",
        f"| Field | python-roborock {BASELINE_FIRMWARE} | captured |",
        "| --- | --- | --- |",
        f"| new_feature_info | {sides['baseline'][0]} | {sides['captured'][0]} |",
        f"| new_feature_info_str | {sides['baseline'][1]} | {sides['captured'][1]} |",
        "",
        "Both sides use the captured feature_info list, because the baseline home data has none.",
        "",
        f"{len(changed)} feature flag(s) differ.",
    ]
    if changed:
        lines += ["", f"| Flag | {BASELINE_FIRMWARE} | captured |", "| --- | --- | --- |"]
        lines += [f"| {name} | {flags['baseline'][name]} | {flags['captured'][name]} |" for name in changed]
    return "\n".join(lines) + "\n"


def write_capture(out_dir: Path, captured: list[Captured], seeds: Iterable[tuple[Kind, str]]) -> None:
    """Write one file per answered method, plus feature_diff.md when app_get_init_status answered."""
    answered = [item for item in captured if item.answer is not None]
    documents = anonymize([item.fixture() for item in answered], seeds)
    files = {out_dir / f"{item.method.value}.json": dump_json(document) for item, document in zip(answered, documents)}
    init_status = next((d for d in documents if d["method"] == RoborockCommand.APP_GET_INIT_STATUS.value), None)
    if init_status is not None and "result" in init_status["response"]:
        files[out_dir / "feature_diff.md"] = feature_diff(init_status["response"])
    for path, text in files.items():
        write_text_atomic(path, text)


async def run_capture(context: ServerContext, device: dict[str, str], out_dir: Path, timeout: float) -> int:
    """Ask the robot each allowlisted method once, print one line per method, and write the answers."""
    client = _CaptureClient(context, device, logging.getLogger(__name__))
    captured = []
    started = time.monotonic()
    await client.connect()
    try:
        for method in ALLOWLIST:
            asked = time.monotonic()
            answer = await client.request(method, timeout)
            captured.append(Captured(method, (time.monotonic() - asked) * 1000, answer))
    finally:
        await client.close()
    total_s = time.monotonic() - started
    for item in captured:
        print(item.summary())
    write_capture(out_dir, captured, server_secrets(context, device))
    answered = sum(item.answer is not None for item in captured)
    slowest = max(captured, key=lambda item: item.elapsed_ms)
    print(f"{answered}/{len(captured)} methods captured in {total_s:.1f} s, slowest {slowest.method.value} {slowest.elapsed_ms:.1f} ms")
    return 0 if answered == len(captured) else 1


def read_trace(data: bytes) -> list[dict[str, Any]]:
    """Parse a decompiled_mqtt.jsonl, naming the line and byte offset of the first bad line."""
    entries = []
    offset = 0
    for number, line in enumerate(data.splitlines(keepends=True), start=1):
        if line.strip():
            try:
                entry = json.loads(line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                reason = exc.msg if isinstance(exc, json.JSONDecodeError) else exc.reason
                raise TraceError(f"line {number} at byte {offset} is not a complete JSON object: {reason}") from exc
            if not isinstance(entry, dict):
                raise TraceError(f"line {number} at byte {offset} is not a JSON object")
            entries.append(entry)
        offset += len(line)
    return entries


def _map_request_id(message: dict[str, Any]) -> int | None:
    header = bytes.fromhex(str(message.get("payload_hex") or ""))[:24]
    return int.from_bytes(header[16:18], "little") if len(header) == 24 else None


def decode_trace(entries: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Pair the RPC requests and answers the server traced, in request order.

    The server's trace already pairs each answer with its request (``response_to``). A
    request appears once per hop, so it is kept once by id. A map upload answers by the
    request id in its header and is recorded by its encrypted size, since only the requester
    can decrypt it.
    """
    exchanges: dict[int, dict[str, Any]] = {}
    undecoded = 0
    for entry in entries:
        undecoded += "decode_error" in entry
        for message in entry.get("decoded_messages") or []:
            rpc = message.get("rpc") or {}
            answer = message.get("response_to")
            if answer is not None:
                exchange = exchanges.setdefault(
                    answer["request_id"],
                    {"method": answer.get("request_method"), "params": answer.get("request_params"), "response": None},
                )
                exchange["response"] = {key: answer[key] for key in ("result", "error") if answer.get(key) is not None}
            elif isinstance(rpc.get("id"), int) and "method" in rpc:
                exchanges.setdefault(rpc["id"], {"method": rpc["method"], "params": rpc.get("params"), "response": None})
            elif message.get("protocol_value") == RoborockMessageProtocol.MAP_RESPONSE.value:
                request_id = _map_request_id(message)
                if request_id in exchanges:
                    exchanges[request_id]["map_upload_bytes"] = len(message["payload_hex"]) // 2
    if not exchanges:
        raise TraceError("the trace holds no RPC request; if the robot reacted, the app reached it directly on TCP 58867")
    return {"exchanges": list(exchanges.values()), "undecoded_publishes": undecoded}


@dataclass(frozen=True)
class TraceMark:
    """Where the server's trace ended when recording started."""

    path: Path
    file_id: int
    offset: int

    @classmethod
    def at_end(cls, path: Path) -> TraceMark:
        if not path.exists():
            return cls(path, 0, 0)
        stat = path.stat()
        return cls(path, stat.st_ino, stat.st_size)

    def bytes_since(self) -> bytes:
        """Return the complete lines written since the mark, across one rotation."""
        current = self.path.stat() if self.path.exists() else None
        rotated = self.path.with_name(f"{self.path.name}.1")
        if current is not None and current.st_ino == self.file_id:
            data = _read_from(self.path, self.offset)
        elif self.file_id and rotated.exists() and rotated.stat().st_ino == self.file_id:
            data = _read_from(rotated, self.offset) + _read_from(self.path, 0)
        else:
            data = _read_from(self.path, 0)
        return data[: data.rfind(b"\n") + 1]


def _read_from(path: Path, offset: int) -> bytes:
    if not path.exists():
        return b""
    with path.open("rb") as handle:
        handle.seek(offset)
        return handle.read()


def write_decoded(out_file: Path, trace: bytes, seeds: Iterable[tuple[Kind, str]]) -> dict[str, Any]:
    """Decode a trace and write it anonymized. Nothing is written when the trace is bad."""
    [document] = anonymize([decode_trace(read_trace(trace))], seeds)
    write_text_atomic(out_file, dump_json(document))
    return document


def _decode_to(out_file: Path, source: str, trace: Callable[[], bytes], seeds: list[tuple[Kind, str]]) -> int:
    try:
        document = write_decoded(out_file, trace(), seeds)
    except (OSError, TraceError) as exc:
        print(f"error: {source}: {exc}; nothing written", file=sys.stderr)
        return 2
    exchanges = document["exchanges"]
    unanswered = sum(item["response"] is None and "map_upload_bytes" not in item for item in exchanges)
    print(f"{len(exchanges)} RPC exchange(s), {unanswered} unanswered, written to {out_file}")
    if document["undecoded_publishes"]:
        print(f"warning: the server could not decode {document['undecoded_publishes']} publish(es) in this trace")
    return 0


def _select_device(context: ServerContext, selector: str) -> dict[str, str]:
    device = context.runtime_credentials.device_for_selector(selector)
    if device is None or not device.get("duid") or not device.get("localkey"):
        raise SystemExit(f"error: no vacuum with a DUID and local key matches {selector or 'the default'!r}")
    return device


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tools.a75_capture.capture",
        description=__doc__.splitlines()[0],
        epilog="read-only allowlist: " + ", ".join(method.value for method in ALLOWLIST),
    )
    parser.add_argument("--config", type=Path, help="the server's config.toml (required except for --decode)")
    parser.add_argument("--out", type=Path, required=True, help="a folder for the capture, a .json file for --decode and --record")
    parser.add_argument("--device", default="", help="DUID, name or model of the vacuum (default: the first with a local key)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECONDS, help="seconds to wait for each answer")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--decode", type=Path, metavar="TRACE", help="decode a decompiled_mqtt.jsonl the server wrote")
    mode.add_argument("--record", action="store_true", help="decode what the server traces until you press Enter")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.config is None and args.decode is None:
        parser.error("--config is required to capture or record")
    context, paths = load_server_context(args.config) if args.config is not None else (None, None)
    seeds = server_secrets(context) if context is not None else []

    if args.decode is not None:
        return _decode_to(args.out, str(args.decode), args.decode.read_bytes, seeds)

    if args.record:
        mark = TraceMark.at_end(paths.mqtt_jsonl_path)
        input(f"Recording {paths.mqtt_jsonl_path}. Do the action in the app, then press Enter. ")
        return _decode_to(args.out, str(paths.mqtt_jsonl_path), mark.bytes_since, seeds)

    device = _select_device(context, args.device)
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        return asyncio.run(run_capture(context, device, args.out, args.timeout))
    except RoborockException as exc:
        print(f"error: cannot reach the server's MQTT broker: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

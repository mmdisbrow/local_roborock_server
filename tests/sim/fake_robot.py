"""A simulated Roborock Q Revo (a75) that answers V1 RPCs over the server's MQTT TLS listener.

It logs in with its own device MQTT credentials, listens on rr/d/o/<did>/<mqtt user>, and
answers on rr/d/i/<did>/<mqtt user> from a capture fixture directory. Writes change its
in-memory state, so a later read returns them.
"""

from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
from enum import StrEnum
import gzip
import hashlib
import json
import logging
from pathlib import Path
import ssl
import struct
import time
from typing import Any

import aiomqtt
from roborock.protocol import Utils, create_mqtt_decoder, create_mqtt_encoder
from roborock.roborock_message import RoborockMessage, RoborockMessageProtocol

LOGGER = logging.getLogger("tests.sim")
LOGGER.setLevel(logging.INFO)

DEFAULT_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "a75" / "interim_02.20.60"
FIRMWARE_VERSION = "02.20.60"
_FIRMWARE_REPORT_PROTOCOL = 203
_RECONNECT_DELAY_SECONDS = 0.2

OK: Any = ["ok"]
# python-roborock reads this result as RoborockUnsupportedFeature, the way Roborock firmware refuses a method.
UNKNOWN_METHOD = {"result": "unknown_method"}
INVALID_PARAMETER = {"error": {"code": -10005, "message": "invalid parameter"}}


class Fault(StrEnum):
    INVALID_PARAMETER = "invalid_parameter"
    UNKNOWN_METHOD = "unknown_method"
    TIMEOUT = "timeout"


@dataclass(frozen=True)
class RobotIdentity:
    duid: str
    did: str
    local_key: str
    mqtt_user: str
    mqtt_password: str
    name: str
    model: str = "roborock.vacuum.a75"

    @classmethod
    def numbered(cls, number: int) -> RobotIdentity:
        """A stable identity per number, so the same robot can log in again after a restart."""
        digest = hashlib.sha256(f"fake-a75-{number}".encode()).hexdigest()
        return cls(
            duid=f"fakeA75duid{number:04d}",
            did=str(1_900_000_000 + number),
            local_key=digest[:16],
            mqtt_user=digest[16:24],
            mqtt_password=digest[24:48],
            name=f"Fake a75 {number}",
        )

    @property
    def inbox(self) -> str:
        return f"rr/d/o/{self.did}/{self.mqtt_user}"

    @property
    def outbox(self) -> str:
        return f"rr/d/i/{self.did}/{self.mqtt_user}"


@dataclass(frozen=True)
class RpcCall:
    method: str
    params: Any
    ts: float


# Each write and the get_status fields it changes.
_STATUS_SETTERS = {
    "set_custom_mode": "fan_power",
    "set_water_box_custom_mode": "water_box_mode",
    "set_mop_mode": "mop_mode",
    "set_clean_repeat_times": "repeat",
}
_START = {"state": 5, "in_cleaning": 1}
_SEGMENT_START = {"state": 18, "in_cleaning": 3}
_ZONE_START = {"state": 17, "in_cleaning": 2}
_STATUS_ACTIONS = {
    "app_start": _START,
    "do_scenes_app_start": _START,
    "server_scheduled_start": _START,
    "app_segment_clean": _SEGMENT_START,
    "do_scenes_segments": _SEGMENT_START,
    "do_scenes_zones": _ZONE_START,
    "app_pause": {"state": 10},
    "app_stop": {"state": 3, "in_cleaning": 0},
    "app_charge": {"state": 8, "in_cleaning": 0, "in_returning": 0},
}
# Each write whose dict params merge into the dict a getter answers.
_MERGED_SETTERS = {
    "set_carpet_clean_mode": "get_carpet_clean_mode",
    "set_collision_avoid_status": "get_collision_avoid_status",
    "app_set_carpet_deep_clean_status": "app_get_carpet_deep_clean_status",
    "set_wash_towel_mode": "get_wash_towel_mode",
    "set_smart_wash_params": "get_smart_wash_params",
    "app_set_dryer_setting": "app_get_dryer_setting",
    "set_child_lock_status": "get_child_lock_status",
}
_FAULT_ANSWERS = {Fault.INVALID_PARAMETER: INVALID_PARAMETER, Fault.UNKNOWN_METHOD: UNKNOWN_METHOD}


def load_fixture(fixture_dir: Path) -> tuple[dict[str, dict[str, Any]], dict[str, bytes]]:
    """Read a capture directory into RPC answers and map uploads, keyed by method."""
    if not fixture_dir.is_dir():
        raise FileNotFoundError(f"fixture directory does not exist: {fixture_dir}")
    answers: dict[str, dict[str, Any]] = {"get_server_timer": {"result": []}}
    maps: dict[str, bytes] = {}
    for path in sorted(fixture_dir.glob("*.json")):
        fixture = json.loads(path.read_text(encoding="utf-8"))
        method = fixture.get("method") if isinstance(fixture, dict) else None
        if not method:
            continue
        if "map_base64" in fixture:
            maps[method] = base64.b64decode(fixture["map_base64"])
        else:
            answers[method] = fixture["response"]
    return answers, maps


def _value(params: Any, key: str) -> Any:
    """A setter's argument, sent either as [value] or as {key: value}."""
    return params[key] if isinstance(params, dict) else params[0]


class FakeRobot:
    def __init__(self, identity: RobotIdentity, *, host: str, port: int, fixture_dir: Path = DEFAULT_FIXTURE) -> None:
        self.identity = identity
        self.host = host
        self.port = port
        self.answers, self.maps = load_fixture(fixture_dir)
        self.calls: list[RpcCall] = []
        self.faults: dict[str, Fault] = {}
        self.scenes: dict[str, dict[str, Any]] = {}
        self.saved_maps: list[Any] = []
        self.connections = 0
        self.online = asyncio.Event()
        self._encode = create_mqtt_encoder(identity.local_key)
        self._decode = create_mqtt_decoder(identity.local_key)
        self._task: asyncio.Task[None] | None = None

    @property
    def status(self) -> dict[str, Any]:
        return self.answers["get_status"]["result"][0]

    def methods(self) -> list[str]:
        return [call.method for call in self.calls]

    async def start(self, timeout: float = 5.0) -> None:
        self.online.clear()
        self._task = asyncio.create_task(self._serve(), name=f"fake-a75-{self.identity.duid}")
        try:
            await asyncio.wait_for(self.online.wait(), timeout)
        except BaseException:
            await self.stop()
            raise

    async def stop(self) -> None:
        task, self._task = self._task, None
        self.online.clear()
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def _tls_context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return context

    async def _serve(self) -> None:
        while True:
            try:
                async with aiomqtt.Client(
                    self.host,
                    self.port,
                    username=self.identity.mqtt_user,
                    password=self.identity.mqtt_password,
                    identifier=f"fake-a75-{self.identity.did}",
                    tls_context=self._tls_context(),
                    tls_insecure=True,
                ) as client:
                    await client.subscribe(self.identity.inbox)
                    await client.publish(self.identity.outbox, self._firmware_report(), qos=1, retain=True)
                    self.connections += 1
                    self.online.set()
                    LOGGER.info("fake a75 online duid=%s did=%s", self.identity.duid, self.identity.did)
                    async for message in client.messages:
                        for reply in self.replies(bytes(message.payload)):
                            await client.publish(self.identity.outbox, reply)
            except aiomqtt.MqttError as exc:
                self.online.clear()
                LOGGER.warning("fake a75 %s disconnected: %s", self.identity.duid, exc)
                await asyncio.sleep(_RECONNECT_DELAY_SECONDS)

    def _firmware_report(self) -> bytes:
        """What a vacuum publishes on its own topic after it connects; the server's bridge learns its route from it."""
        report = {"mqttOtaData": {"mqttOtaFirmwareVersion": {"version": FIRMWARE_VERSION}}}
        return self._encode(RoborockMessage(protocol=_FIRMWARE_REPORT_PROTOCOL, payload=json.dumps(report).encode()))

    def replies(self, payload: bytes) -> list[bytes]:
        """Encoded replies to one MQTT payload from the server."""
        replies: list[bytes] = []
        for message in self._decode(payload):
            if message.protocol != RoborockMessageProtocol.RPC_REQUEST:
                continue
            rpc = json.loads(json.loads(message.payload)["dps"]["101"])
            replies.extend(self._encode(reply) for reply in self._answer(rpc))
        return replies

    def _answer(self, rpc: dict[str, Any]) -> list[RoborockMessage]:
        method, params, request_id = rpc["method"], rpc.get("params"), rpc["id"]
        self.calls.append(RpcCall(method, params, time.time()))
        fault = self.faults.get(method)
        if fault is Fault.TIMEOUT:
            LOGGER.info("rpc %s dropped", method)
            return []
        if fault is not None:
            replies = [self._rpc_reply(request_id, _FAULT_ANSWERS[fault])]
        elif method in self.maps:
            replies = [self._rpc_reply(request_id, {"result": OK}), self._map_reply(rpc, self.maps[method])]
        elif method in self.answers:
            replies = [self._rpc_reply(request_id, self.answers[method])]
        else:
            result = self._apply(method, params)
            replies = [self._rpc_reply(request_id, UNKNOWN_METHOD if result is None else {"result": result})]
        LOGGER.info("rpc %s answered", method)
        return replies

    def _apply(self, method: str, params: Any) -> Any:
        """Apply a write to the robot's state and return its result, or None for a method it does not know."""
        if field := _STATUS_SETTERS.get(method):
            self.status[field] = _value(params, field)
        elif patch := _STATUS_ACTIONS.get(method):
            self.status.update(patch)
        elif getter := _MERGED_SETTERS.get(method):
            self.answers.setdefault(getter, {"result": {}})["result"].update(params)
        elif method == "set_carpet_mode":
            [current] = self.answers["get_carpet_mode"]["result"]
            current.update(params[0])
        elif method == "set_dnd_timer":
            start_hour, start_minute, end_hour, end_minute = params
            self.answers["get_dnd_timer"] = {
                "result": [{"start_hour": start_hour, "start_minute": start_minute,
                            "end_hour": end_hour, "end_minute": end_minute, "enabled": 1}]
            }
        elif method == "change_sound_volume":
            self.answers["get_sound_volume"] = {"result": [params[0]]}
        elif method in ("set_scenes_segments", "set_scenes_zones"):
            return [self._save_scene(entry) for entry in params["data"]]
        elif method == "upd_server_timer":
            for entry_id, state in params:
                for timer in self.answers["get_server_timer"]["result"]:
                    if timer[0] == entry_id:
                        timer[1] = state
        elif method == "save_map":
            self.saved_maps.append(params)
        elif method != "reunion_scenes":
            return None
        return OK

    def _save_scene(self, entry: dict[str, Any]) -> dict[str, Any]:
        tid = entry.get("tid") or str(1_800_000_000_000 + len(self.scenes) + 1)
        scene = {**entry, "tid": tid}
        if "zones" in entry:
            scene["zones"] = [{**zone, "zid": zone.get("zid", index)} for index, zone in enumerate(entry["zones"], 1)]
        self.scenes[tid] = scene
        return scene

    @staticmethod
    def _rpc_reply(request_id: int, body: dict[str, Any]) -> RoborockMessage:
        rpc = json.dumps({"id": request_id, **body})
        payload = json.dumps({"dps": {str(RoborockMessageProtocol.RPC_RESPONSE.value): rpc}, "t": int(time.time())})
        return RoborockMessage(protocol=RoborockMessageProtocol.RPC_RESPONSE, payload=payload.encode())

    @staticmethod
    def _map_reply(rpc: dict[str, Any], map_bytes: bytes) -> RoborockMessage:
        security = rpc["security"]
        header = struct.pack("<8s8sH6s", security["endpoint"].encode(), b"", rpc["id"], b"")
        body = Utils.encrypt_cbc(gzip.compress(map_bytes), bytes.fromhex(security["nonce"]))
        return RoborockMessage(protocol=RoborockMessageProtocol.MAP_RESPONSE, payload=header + body)

import asyncio
import base64
import builtins
import gzip
import json
import logging
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys

import pytest
from roborock.data import (
    AppInitStatus,
    ChildLockStatus,
    CleanSummary,
    Consumable,
    DnDTimer,
    DustCollectionMode,
    MultiMapsList,
    NetworkInfo,
    SmartWashParams,
    StatusV2,
    ValleyElectricityTimer,
    WashTowelMode,
)
from roborock.map.map_parser import MapParser, MapParserConfig
from roborock.protocol import Utils, create_mqtt_decoder, create_mqtt_encoder
from roborock.protocols.v1_protocol import RequestMessage
from roborock.roborock_message import RoborockMessage, RoborockMessageProtocol

from conftest import write_release_config
from roborock_local_server.backend import MqttTlsProxy
from roborock_local_server.bundled_backend.shared import routine_runner
from tools.a75_capture import capture
from tools.a75_capture.anonymize import Kind, anonymize, anonymize_files, dump_json
from tools.a75_capture.anonymize import main as anonymize_main

ROOT = Path(__file__).resolve().parents[1]
INTERIM = ROOT / "tests" / "fixtures" / "a75" / "interim_02.20.60"

PLAN_METHODS = {
    "get_status", "app_get_init_status", "get_room_mapping", "get_map_v1", "get_multi_maps_list",
    "get_consumable", "get_clean_summary", "get_timer", "get_customize_clean_mode", "get_carpet_mode",
    "get_collision_avoid_status", "app_get_carpet_deep_clean_status", "get_wash_towel_mode",
    "get_smart_wash_params", "app_get_dryer_setting", "get_dnd_timer", "get_network_info",
}
WRITE_PREFIXES = ("set_", "app_set_", "app_start", "app_segment", "save_", "del_")

DUID = "stand-in-a75-duid"
DID = "1000000001"
LOCAL_KEY = "standinlocalkey1"
ROBOT_INBOX = f"rr/d/o/{DID}/0123abcd"
ROBOT_OUTBOX = f"rr/d/i/{DID}/0123abcd"


def _interim_answers() -> dict[str, dict]:
    return {path.stem: json.loads(path.read_text(encoding="utf-8")) for path in INTERIM.glob("*.json")}


def _publish_packet(topic: str, payload: bytes) -> bytes:
    body = len(topic).to_bytes(2, "big") + topic.encode() + payload
    length, encoded = len(body), bytearray()
    while True:
        length, byte = divmod(length, 128)
        encoded.append(byte | (0x80 if length else 0))
        if not length:
            return bytes([0x30]) + bytes(encoded) + body


class StandInRobot:
    """The broker and an a75 answering from the interim fixtures, traced by the server's MQTT proxy.

    With answers None the robot stays silent. A map request gets an RPC ack, then the upload.
    """

    def __init__(self, trace: Path, answers: dict[str, dict] | None) -> None:
        self._encode = create_mqtt_encoder(LOCAL_KEY)
        self._decode = create_mqtt_decoder(LOCAL_KEY)
        self._answers = answers
        self._callback = None
        self._proxy = MqttTlsProxy(
            cert_file=None,
            key_file=None,
            listen_host="127.0.0.1",
            listen_port=0,
            backend_host="127.0.0.1",
            backend_port=0,
            localkey=LOCAL_KEY,
            logger=logging.getLogger("test.a75_capture"),
            decoded_jsonl=trace,
            tls_enabled=False,
        )

    def answer(self, payload: bytes) -> list[bytes]:
        self._proxy._trace_packet("app", "b2c", _publish_packet(ROBOT_INBOX, payload))
        if self._answers is None:
            return []
        [message] = self._decode(payload)
        rpc = json.loads(json.loads(message.payload)["dps"]["101"])
        fixture = self._answers[rpc["method"]]
        if "map_base64" in fixture:
            replies = [self._rpc_reply(rpc["id"], {"result": ["ok"]}), self._map_reply(rpc, fixture["map_base64"])]
        else:
            replies = [self._rpc_reply(rpc["id"], fixture["response"])]
        encoded = [self._encode(reply) for reply in replies]
        for reply in encoded:
            self._proxy._trace_packet("robot", "c2b", _publish_packet(ROBOT_OUTBOX, reply))
        return encoded

    def exchange(self, method: str) -> None:
        request = RequestMessage(method=method, params=[]).encode_message(RoborockMessageProtocol.RPC_REQUEST)
        self.answer(self._encode(request))

    @staticmethod
    def _rpc_reply(request_id: int, response: dict) -> RoborockMessage:
        body = json.dumps({"dps": {"102": json.dumps({"id": request_id, **response})}, "t": 1700000000})
        return RoborockMessage(protocol=RoborockMessageProtocol.RPC_RESPONSE, payload=body.encode())

    @staticmethod
    def _map_reply(rpc: dict, map_base64: str) -> RoborockMessage:
        security = rpc["security"]
        header = struct.pack("<8s8sH6s", security["endpoint"].encode(), b"", rpc["id"], b"")
        body = Utils.encrypt_cbc(gzip.compress(base64.b64decode(map_base64)), bytes.fromhex(security["nonce"]))
        return RoborockMessage(protocol=RoborockMessageProtocol.MAP_RESPONSE, payload=header + body)

    async def subscribe(self, _topic, callback):
        self._callback = callback
        return lambda: None

    async def publish(self, _topic, payload: bytes) -> None:
        for reply in self.answer(payload):
            asyncio.get_running_loop().call_soon(self._callback, reply)

    async def close(self) -> None:
        pass


@pytest.fixture
def server(tmp_path, monkeypatch):
    """A server config with one a75, and a factory for the robot behind its broker."""
    config = write_release_config(tmp_path)
    runtime = tmp_path / "data" / "runtime"
    runtime.mkdir(parents=True)
    (runtime / "runtime_credentials.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "mqtt_usr": "stand-in-app-user",
                "mqtt_passwd": "stand-in-app-password",
                "devices": [{"did": DID, "duid": DUID, "name": "Q Revo", "model": "roborock.vacuum.a75", "localkey": LOCAL_KEY}],
            }
        ),
        encoding="utf-8",
    )
    trace = runtime / "decompiled_mqtt.jsonl"

    def robot(answers: dict[str, dict] | None) -> StandInRobot:
        stand_in = StandInRobot(trace, answers)

        async def session(_params):
            return stand_in

        monkeypatch.setattr(routine_runner, "create_mqtt_session", session)
        return stand_in

    return config, trace, robot


def _trace_lines(trace: Path, methods: list[str]) -> list[bytes]:
    robot = StandInRobot(trace, _interim_answers())
    for method in methods:
        robot.exchange(method)
    return trace.read_bytes().splitlines(keepends=True)


def test_allowlist_holds_only_getters_and_every_plan_method():
    methods = [method.value for method in capture.ALLOWLIST]

    assert len(methods) == len(set(methods))
    assert PLAN_METHODS <= set(methods)
    for method in methods:
        assert not method.startswith(WRITE_PREFIXES), method
        assert method.startswith(("get_", "app_get_")), method


def test_help_lists_out_decode_record_and_the_allowlist():
    result = subprocess.run(
        [sys.executable, "-m", "tools.a75_capture.capture", "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )

    for option in ("--out", "--decode", "--record", "--config", "--timeout"):
        assert option in result.stdout
    for method in capture.ALLOWLIST:
        assert method.value in result.stdout


def test_anonymize_replaces_every_identifier_with_a_stable_placeholder():
    real = {
        "duid": "6HL2zfniaoYYV01CkVuhkO",
        "localKey": "qWeRtYuIoPaSdFgH",
        "mac": "b0:4a:39:12:34:56",
        "ip": "10.20.30.40",
        "ssid": "Home Network",
        "token": "rr6a7e2f0c5d4b3a29",
    }
    first = {
        **real,
        "network": {"bssid": "B0-4A-39-12-34-57", "gateway": "tcp://10.20.30.1:1883"},
        "note": "robot 6HL2zfniaoYYV01CkVuhkO joined Home Network",
    }
    second = {"device": {"duid": real["duid"], "ip": real["ip"]}, "secret": "app-password-1"}

    cleaned = anonymize([first, second], [(Kind.TOKEN, "app-password-1")])
    text = dump_json(cleaned)

    for value in [*real.values(), "B0-4A-39-12-34-57", "10.20.30.1", "app-password-1"]:
        assert value not in text
    assert cleaned[0]["duid"] == cleaned[1]["device"]["duid"] == "DUID_1"
    assert cleaned[0]["ip"] == cleaned[1]["device"]["ip"]
    assert cleaned[0]["note"] == "robot DUID_1 joined SSID_1"
    assert cleaned[0]["network"]["gateway"].startswith("tcp://192.0.2.")
    assert cleaned[1]["secret"].startswith("TOKEN_")
    assert {cleaned[0]["localKey"], cleaned[0]["mac"], cleaned[0]["token"]} == {"LOCAL_KEY_1", "02:00:00:00:00:01", "TOKEN_2"}
    assert dump_json(anonymize(cleaned)) == text


def test_anonymize_twice_on_files_is_byte_identical(tmp_path):
    (tmp_path / "a.json").write_text(json.dumps({"duid": "abc123duid", "ip": "192.168.7.9", "ssid": "wifi"}))
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "b.json").write_text(json.dumps({"mac": "aa:bb:cc:00:11:22", "duid": "abc123duid"}))

    assert anonymize_main([str(tmp_path)]) == 0
    once = {path: path.read_bytes() for path in tmp_path.rglob("*.json")}
    assert anonymize_main([str(tmp_path)]) == 0

    assert {path: path.read_bytes() for path in tmp_path.rglob("*.json")} == once
    assert b"192.168.7.9" not in b"".join(once.values())


def test_committed_a75_fixtures_are_already_anonymized(tmp_path):
    copy = shutil.copytree(INTERIM, tmp_path / "interim")

    assert anonymize_files([copy]) == []


def _private_ids() -> list[str]:
    configured = os.environ.get("QREVO_PRIVATE_IDS")
    candidates = [Path(configured)] if configured else [parent / "private" / "private_ids.txt" for parent in ROOT.parents]
    path = next((candidate for candidate in candidates if candidate.is_file()), None)
    if path is None:
        pytest.skip("no private ID list; set QREVO_PRIVATE_IDS to run the leak check")
    lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
    return [line for line in lines if line and not line.startswith("#")]


def _spellings(secret: str) -> set[str]:
    lowered = secret.lower()
    bare = re.sub(r"[:-]", "", lowered)
    if re.fullmatch(r"[0-9a-f]{12}", bare):
        pairs = [bare[i : i + 2] for i in range(0, 12, 2)]
        return {lowered, bare, ":".join(pairs), "-".join(pairs)}
    return {lowered}


def test_no_committed_a75_file_holds_a_private_id():
    secrets = _private_ids()
    roots = [*sorted((ROOT / "tests" / "fixtures").glob("a75*")), ROOT / "tools" / "a75_capture"]
    files = [path for root in roots for path in root.rglob("*") if path.is_file() and "__pycache__" not in path.parts]
    files.append(Path(__file__))
    assert len(files) > 20

    leaks = [
        f"{path.relative_to(ROOT)} holds private ID line {index}"
        for path in files
        for index, secret in enumerate(secrets, start=1)
        if any(spelling in path.read_text(encoding="utf-8", errors="replace").lower() for spelling in _spellings(secret))
    ]
    assert leaks == []


def test_interim_fixtures_answer_every_allowlisted_method():
    methods = {path.stem for path in INTERIM.glob("*.json") if not path.stem.startswith("home_data_")}

    assert methods == {method.value for method in capture.ALLOWLIST}


@pytest.mark.parametrize(
    ("method", "container"),
    [
        ("get_status", StatusV2),
        ("app_get_init_status", AppInitStatus),
        ("get_consumable", Consumable),
        ("get_clean_summary", CleanSummary),
        ("get_dnd_timer", DnDTimer),
        ("get_valley_electricity_timer", ValleyElectricityTimer),
        ("get_network_info", NetworkInfo),
        ("get_multi_maps_list", MultiMapsList),
        ("get_smart_wash_params", SmartWashParams),
        ("get_wash_towel_mode", WashTowelMode),
        ("get_dust_collection_mode", DustCollectionMode),
        ("get_child_lock_status", ChildLockStatus),
    ],
)
def test_interim_answers_parse_with_python_roborock(method, container):
    result = _interim_answers()[method]["response"]["result"]
    document = result[0] if isinstance(result, list) else result

    parsed = container.from_dict(document)

    modeled = [name for name in document if hasattr(parsed, name)]
    assert modeled
    assert [name for name in modeled if getattr(parsed, name) is None] == []


def test_interim_map_renders_the_rooms_in_get_room_mapping():
    answers = _interim_answers()
    map_bytes = base64.b64decode(answers["get_map_v1"]["map_base64"])

    parsed = MapParser(MapParserConfig()).parse(map_bytes)

    assert len(map_bytes) == answers["get_map_v1"]["map_bytes"]
    assert parsed.image_content.startswith(b"\x89PNG")
    assert set(parsed.map_data.rooms) == {row[0] for row in answers["get_room_mapping"]["response"]["result"]}
    assert {row["segment"] for row in answers["get_customize_clean_mode"]["response"]["result"]} == set(parsed.map_data.rooms)


def test_feature_diff_baseline_is_python_roborock_a75_home_data():
    device = json.loads((INTERIM / "home_data_device_q_revo.json").read_text(encoding="utf-8"))
    product = json.loads((INTERIM / "home_data_product_a75.json").read_text(encoding="utf-8"))

    assert product["model"] == "roborock.vacuum.a75"
    assert device["fv"] == capture.BASELINE_FIRMWARE
    assert int(device["featureSet"]) == capture.BASELINE_NEW_FEATURE_INFO
    assert device["newFeatureSet"] == capture.BASELINE_NEW_FEATURE_INFO_STR


def test_feature_diff_names_each_flag_that_changed():
    status = json.loads(json.dumps(_interim_answers()["app_get_init_status"]["response"]))
    assert "0 feature flag(s) differ." in capture.feature_diff(status)

    status["result"][0]["new_feature_info_str"] = "100A80505EDEFFF6"
    report = capture.feature_diff(status)

    assert "| is_carpet_deep_clean_supported | True | False |" in report
    assert "0 feature flag(s) differ." not in report
    del status["result"][0]["new_feature_info_str"]
    assert "| is_support_clean_estimate | True | False |" in capture.feature_diff(status)


def test_capture_from_a_stand_in_a75_writes_every_method(server, tmp_path, capsys):
    config, _trace, robot = server
    robot(_interim_answers())
    out = tmp_path / "capture"

    assert capture.main(["--config", str(config), "--out", str(out), "--timeout", "5"]) == 0

    stdout = capsys.readouterr().out
    count = len(capture.ALLOWLIST)
    assert re.search(rf"^{count}/{count} methods captured in \d+\.\d s, slowest \w+ \d+\.\d ms$", stdout, re.MULTILINE)
    assert len(re.findall(r"^\w+ +(answered|map \d+ B) +\d+\.\d ms$", stdout, re.MULTILINE)) == count
    written = sorted(path.name for path in out.iterdir())
    assert written == sorted([f"{method.value}.json" for method in capture.ALLOWLIST] + ["feature_diff.md"])
    for path in out.iterdir():
        assert path.read_bytes() == (INTERIM / path.name).read_bytes(), path.name


def test_decoding_the_server_trace_matches_the_direct_capture(server, tmp_path):
    config, trace, robot = server
    robot(_interim_answers())
    direct = tmp_path / "direct"
    assert capture.main(["--config", str(config), "--out", str(direct), "--timeout", "5"]) == 0
    decoded_file = tmp_path / "decoded.json"

    assert capture.main(["--decode", str(trace), "--out", str(decoded_file)]) == 0

    decoded = json.loads(decoded_file.read_text(encoding="utf-8"))
    assert decoded["undecoded_publishes"] == 0
    assert [item["method"] for item in decoded["exchanges"]] == [method.value for method in capture.ALLOWLIST]
    for item in decoded["exchanges"]:
        fixture = json.loads((direct / f"{item['method']}.json").read_text(encoding="utf-8"))
        if "map_base64" in fixture:
            assert item["map_upload_bytes"] > 24
        else:
            assert item["response"] == fixture["response"], item["method"]


@pytest.mark.parametrize(
    ("damage", "bad_line"),
    [
        (lambda lines: lines[:-1] + [lines[-1][:-40]], 4),
        (lambda lines: [lines[0], b'{"time": "2026-12-01T00:00:00", "decoded_mess\n', *lines[2:]], 2),
        (lambda lines: [lines[0], b"\xff\xfe{}\n", *lines[2:]], 2),
    ],
    ids=["truncated", "corrupt", "not-utf8"],
)
def test_decode_rejects_a_damaged_trace_naming_the_offset(tmp_path, capsys, damage, bad_line):
    lines = damage(_trace_lines(tmp_path / "trace.jsonl", ["get_status", "get_consumable"]))
    assert len(lines) == 4
    damaged = tmp_path / "damaged.jsonl"
    damaged.write_bytes(b"".join(lines))
    out = tmp_path / "out" / "decoded.json"

    assert capture.main(["--decode", str(damaged), "--out", str(out)]) == 2

    offset = len(b"".join(lines[: bad_line - 1]))
    assert f"line {bad_line} at byte {offset} is not a complete JSON object" in capsys.readouterr().err
    assert not out.parent.exists()


def test_decode_rejects_a_trace_without_requests(tmp_path, capsys):
    trace = tmp_path / "trace.jsonl"
    trace.write_text('{"time": "2026-12-01T00:00:00", "decoded_messages": []}\n', encoding="utf-8")
    out = tmp_path / "decoded.json"

    assert capture.main(["--decode", str(trace), "--out", str(out)]) == 2

    assert "TCP 58867" in capsys.readouterr().err
    assert not out.exists()


def test_record_decodes_only_what_the_server_traced_after_start(server, tmp_path, monkeypatch):
    config, trace, _robot = server
    robot = StandInRobot(trace, _interim_answers())
    robot.exchange("get_status")

    def act_in_app(_prompt):
        robot.exchange("get_consumable")
        trace.rename(trace.with_name(f"{trace.name}.1"))
        robot.exchange("get_dnd_timer")
        return ""

    monkeypatch.setattr(builtins, "input", act_in_app)
    out = tmp_path / "app_captures" / "action.json"

    assert capture.main(["--config", str(config), "--record", "--out", str(out)]) == 0

    exchanges = json.loads(out.read_text(encoding="utf-8"))["exchanges"]
    assert [item["method"] for item in exchanges] == ["get_consumable", "get_dnd_timer"]
    assert all(item["response"] for item in exchanges)


def test_capture_of_an_offline_robot_times_out_every_method_and_writes_nothing(server, tmp_path, capsys):
    config, _trace, robot = server
    robot(None)
    out = tmp_path / "capture"

    assert capture.main(["--config", str(config), "--out", str(out), "--timeout", "0.01"]) == 1

    stdout = capsys.readouterr().out
    assert len(re.findall(r"^\w+ +timeout +\d+\.\d ms$", stdout, re.MULTILINE)) == len(capture.ALLOWLIST)
    assert f"0/{len(capture.ALLOWLIST)} methods captured" in stdout
    assert not out.exists()

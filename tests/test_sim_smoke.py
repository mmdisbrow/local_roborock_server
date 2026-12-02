"""The release server, its mosquitto and a fake a75 answering RPCs end to end."""

import json
import logging
from pathlib import Path

import pytest
from roborock.data import StatusV2
from roborock.exceptions import RoborockException, RoborockUnsupportedFeature
from roborock.roborock_typing import RoborockCommand

from tests.sim.fake_robot import DEFAULT_FIXTURE, Fault

FIXTURE_STATUS = json.loads((DEFAULT_FIXTURE / "get_status.json").read_text(encoding="utf-8"))["response"]["result"]


def _messages(records) -> list[str]:
    return [record.getMessage() for record in records if record.name == "tests.sim"]


def test_app_reads_the_fixture_status_through_the_server(sim_a75, caplog):
    status = sim_a75.command("get_status")

    assert status == FIXTURE_STATUS
    parsed = StatusV2.from_dict(status[0])
    assert (parsed.state_name, parsed.battery) == ("charging", 100)
    assert sim_a75.boot_seconds < 5.0
    assert sim_a75.robot.methods() == ["get_status"]
    assert any(message.startswith("fake a75 online") for message in _messages(caplog.get_records("setup")))
    assert "rpc get_status answered" in _messages(caplog.get_records("call"))


def test_set_custom_mode_is_read_back_by_get_status(sim_a75):
    assert sim_a75.command("set_custom_mode", [104]) == ["ok"]

    assert sim_a75.command("get_status")[0]["fan_power"] == 104


SETTERS = [
    ("set_water_box_custom_mode", [203], "get_status", [{**FIXTURE_STATUS[0], "water_box_mode": 203}]),
    ("set_mop_mode", [301], "get_status", [{**FIXTURE_STATUS[0], "water_box_mode": 203, "mop_mode": 301}]),
    ("set_clean_repeat_times", {"repeat": 2}, "get_status",
     [{**FIXTURE_STATUS[0], "water_box_mode": 203, "mop_mode": 301, "repeat": 2}]),
    ("set_carpet_mode", [{"enable": 0}], "get_carpet_mode",
     [{"enable": 0, "current_integral": 1000, "current_high": 500, "current_low": 1000, "stall_time": 10}]),
    ("set_carpet_clean_mode", {"carpet_clean_mode": 3}, "get_carpet_clean_mode", {"carpet_clean_mode": 3}),
    ("set_collision_avoid_status", {"status": 0}, "get_collision_avoid_status", {"status": 0}),
    ("app_set_carpet_deep_clean_status", {"status": 1}, "app_get_carpet_deep_clean_status", {"status": 1}),
    ("set_wash_towel_mode", {"wash_mode": 2}, "get_wash_towel_mode", {"wash_mode": 2}),
    ("set_smart_wash_params", {"smart_wash": 1, "wash_interval": 900}, "get_smart_wash_params",
     {"smart_wash": 1, "wash_interval": 900}),
    ("set_child_lock_status", {"lock_status": 1}, "get_child_lock_status", {"lock_status": 1}),
    ("change_sound_volume", [40], "get_sound_volume", [40]),
    ("set_dnd_timer", [23, 30, 7, 15], "get_dnd_timer",
     [{"start_hour": 23, "start_minute": 30, "end_hour": 7, "end_minute": 15, "enabled": 1}]),
]


def test_each_setter_is_read_back(sim_a75):
    for setter, params, getter, expected in SETTERS:
        assert sim_a75.command(setter, params) == ["ok"], setter
        assert sim_a75.command(getter) == expected, setter

    sim_a75.command("app_set_dryer_setting", {"status": 0})
    setting = sim_a75.command("app_get_dryer_setting")
    assert (setting["status"], setting["on"]["dry_time"]) == (0, 14400)


def test_actions_move_the_status(sim_a75):
    segments = [{"segments": [16, 17], "repeat": 1}]
    for action, params, state, in_cleaning in [
        ("app_start", None, 5, 1),
        ("app_pause", None, 10, 1),
        ("app_stop", None, 3, 0),
        ("app_segment_clean", segments, 18, 3),
        ("app_charge", None, 8, 0),
    ]:
        sim_a75.command(action, params)
        status = sim_a75.command("get_status")[0]
        assert (status["state"], status["in_cleaning"]) == (state, in_cleaning), action

    assert [call.params for call in sim_a75.robot.calls if call.method == "app_segment_clean"] == [segments]


def test_two_robots_each_answer_only_their_own_rpcs(sim_a75):
    first = sim_a75.robot
    second = sim_a75.add_robot()

    sim_a75.command("set_custom_mode", [105], robot=second)

    assert sim_a75.command("get_status", robot=first)[0]["fan_power"] == 103
    assert sim_a75.command("get_status", robot=second)[0]["fan_power"] == 105
    assert first.methods() == ["get_status"]
    assert second.methods() == ["set_custom_mode", "get_status"]


def test_unknown_rpc_answers_unknown_method(sim_a75):
    with pytest.raises(RoborockUnsupportedFeature):
        sim_a75.command("app_get_clean_estimate_info")

    assert sim_a75.robot.methods() == ["app_get_clean_estimate_info"]


def test_restarted_robot_reconnects_and_keeps_its_settings(sim_a75):
    sim_a75.command("set_custom_mode", [101])

    sim_a75.restart_robot(sim_a75.robot)

    assert sim_a75.command("get_status")[0]["fan_power"] == 101


def test_invalid_parameter_fault_answers_minus_10005(sim_a75):
    sim_a75.robot.faults["set_custom_mode"] = Fault.INVALID_PARAMETER

    with pytest.raises(RoborockException) as excinfo:
        sim_a75.command("set_custom_mode", [104])

    assert excinfo.value.args[0] == {"code": -10005, "message": "invalid parameter"}
    assert sim_a75.command("get_status")[0]["fan_power"] == 103


def test_unknown_method_fault_toggles_a_supported_getter(sim_a75):
    robot = sim_a75.robot
    assert sim_a75.command("get_dust_collection_mode") == {"mode": 0}

    robot.faults["get_dust_collection_mode"] = Fault.UNKNOWN_METHOD
    with pytest.raises(RoborockUnsupportedFeature):
        sim_a75.command("get_dust_collection_mode")

    del robot.faults["get_dust_collection_mode"]
    assert sim_a75.command("get_dust_collection_mode") == {"mode": 0}


def test_timeout_fault_drops_the_reply(sim_a75):
    sim_a75.robot.faults["get_status"] = Fault.TIMEOUT

    with pytest.raises(TimeoutError):
        sim_a75.command("get_status", timeout=0.5)

    assert sim_a75.robot.methods() == ["get_status"]


def test_scene_rpcs(sim_a75):
    robot = sim_a75.robot

    assert sim_a75.command("reunion_scenes", {"data": [{"tid": "1"}]}) == ["ok"]
    [segments] = sim_a75.command("set_scenes_segments", {"data": [{"segs": [{"sid": 16}, {"sid": 18}]}]})
    [zones] = sim_a75.command("set_scenes_zones", {"data": [{"zones": [{"range": [0, 0, 100, 100]}]}]})

    assert segments["tid"] != zones["tid"]
    assert robot.scenes[segments["tid"]]["segs"] == [{"sid": 16}, {"sid": 18}]
    assert zones["zones"] == [{"range": [0, 0, 100, 100], "zid": 1}]
    assert sim_a75.command("do_scenes_segments", {"data": [{"tid": segments["tid"]}]}) == ["ok"]
    assert sim_a75.command("get_status")[0]["state"] == 18

    robot.faults["do_scenes_segments"] = Fault.UNKNOWN_METHOD
    with pytest.raises(RoborockUnsupportedFeature):
        sim_a75.command("do_scenes_segments", {"data": [{"tid": segments["tid"]}]})


def test_server_timers_and_scheduled_start(sim_a75):
    entry = ["1790000001", "on", ["0 9 * * 1", ["start_clean", {"repeat": 1}]]]
    sim_a75.robot.answers["get_server_timer"]["result"].append(entry)

    sim_a75.command("upd_server_timer", [["1790000001", "off"]])
    assert sim_a75.command("get_server_timer")[0][1] == "off"

    assert sim_a75.command("server_scheduled_start", ["1790000001"]) == ["ok"]
    assert sim_a75.command("get_status")[0]["state"] == 5


def test_save_map_keeps_the_restrictions(sim_a75):
    restrictions = {"data": [[100, 1], [2, 1000, 1000, 2000, 2000]]}

    assert sim_a75.command("save_map", restrictions) == ["ok"]

    assert sim_a75.robot.saved_maps == [restrictions]


def test_map_request_gets_the_fixture_map_upload(sim_a75):
    from tools.a75_capture.capture import _CaptureClient

    async def fetch_map() -> bytes | None:
        device = sim_a75.supervisor.runtime_credentials.resolve_device(duid=sim_a75.robot.identity.duid)
        client = _CaptureClient(sim_a75.supervisor.context, device, logging.getLogger(__name__))
        await client.connect()
        try:
            return await client.request(RoborockCommand.GET_MAP_V1, timeout=5)
        finally:
            await client.close()

    assert sim_a75.call(fetch_map()) == sim_a75.robot.maps["get_map_v1"]


def test_fixture_directory_is_configurable(tmp_path: Path):
    from tests.sim.fake_robot import FakeRobot, RobotIdentity

    (tmp_path / "get_status.json").write_text(
        json.dumps({"method": "get_status", "response": {"result": [{"state": 3}]}}), encoding="utf-8"
    )
    robot = FakeRobot(RobotIdentity.numbered(9), host="127.0.0.1", port=0, fixture_dir=tmp_path)

    assert robot.status == {"state": 3}
    assert "get_room_mapping" not in robot.answers

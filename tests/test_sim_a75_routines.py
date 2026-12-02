"""Routines saved through the app's HTTPS API run on a fake a75 as the RPCs routine_runner sends."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

# tests.sim.run imports the server, which puts the bundled backend's `shared` package on sys.path.
from tests.sim.fake_robot import Fault, FakeRobot
from tests.sim.run import PROTOCOL_LOGIN_EMAIL, PROTOCOL_LOGIN_PIN, Simulator, wait_until
from shared.protocol_auth import ProtocolUserData, build_hawk_authorization

KITCHEN, HALL = 16, 18


class AppClient:
    """The official app's side of the server's HTTPS API: a code login, then Hawk-signed JSON requests."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url
        login = httpx.post(
            f"{base_url}/api/v1/loginWithCode",
            data={"email": PROTOCOL_LOGIN_EMAIL, "code": PROTOCOL_LOGIN_PIN},
            verify=False,
        )
        user = login.json()["data"]
        rriot = user["rriot"]
        self._user = ProtocolUserData(
            token=user["token"],
            rruid=user["rruid"],
            hawk_id=rriot["u"],
            hawk_session=rriot["s"],
            hawk_key=rriot["h"],
            mqtt_username="",
            mqtt_password="",
        )

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        raw = None if body is None else json.dumps(body).encode()
        headers = {"Authorization": build_hawk_authorization(user=self._user, path=path, json_body=raw)}
        if raw is not None:
            headers["Content-Type"] = "application/json"
        response = httpx.request(method, self.base_url + path, content=raw, headers=headers, verify=False, timeout=10)
        response.raise_for_status()
        payload = response.json()
        assert payload["success"], payload
        return payload["data"]


def wait_for_routines(sim: Simulator) -> None:
    """Block until every routine and scheduled run the server started has finished."""

    def idle() -> bool:
        return not any(task.get_name().startswith("routine-") for task in asyncio.all_tasks())

    sim.call(wait_until(idle, timeout=20))


@pytest.fixture
def app(sim_a75):
    return AppClient(sim_a75.https_url)


def routine(robot: FakeRobot, name: str, method: str, params: Any) -> dict[str, Any]:
    """A one-step routine in the shape the app posts: a CMD item whose param is the robot RPC, both as JSON text."""
    item = {
        "id": 1,
        "type": "CMD",
        "name": name,
        "entityId": robot.identity.duid,
        "param": json.dumps({"id": 1, "method": method, "params": params}),
    }
    return {"name": name, "param": json.dumps({"action": {"items": [item]}})}


def saved_on_robot(sim: Simulator, entry: dict[str, Any]) -> dict[str, Any]:
    """Save a room scene on the robot the way the app does before it saves the routine; the answer carries its tid."""
    [scene] = sim.command("set_scenes_segments", {"data": [entry]})
    return scene


def run(app: AppClient, sim: Simulator, scene_id: int) -> None:
    assert app.request("POST", f"/user/scene/{scene_id}/execute")["status"] == "started"
    wait_for_routines(sim)


def acted_on(robot: FakeRobot) -> list[tuple[str, Any]]:
    """The RPCs a robot without native scene support acts on; a native do_scenes_* attempt it refuses is left out."""
    return [(call.method, call.params) for call in robot.calls if not call.method.startswith("do_scenes_")]


def test_a_two_room_routine_is_created_renamed_edited_run_and_deleted(sim_a75, app):
    robot = sim_a75.robot
    robot.faults["do_scenes_segments"] = Fault.UNKNOWN_METHOD
    entry = {"segs": [{"sid": KITCHEN}, {"sid": HALL}], "repeat": 1, "fan_power": 104}
    scene = saved_on_robot(sim_a75, entry)
    edited = {"data": [{**scene, "segs": [{"sid": HALL}, {"sid": KITCHEN}], "repeat": 2,
                        "fan_power": 105, "water_box_mode": 203, "mop_mode": 301}]}
    scenes = f"/user/scene/device/{robot.identity.duid}"

    created = app.request("POST", "/v2/user/scene", routine(robot, "Kitchen and hall", "do_scenes_segments", {"data": [scene]}))
    scene_id = created["id"]
    assert app.request("PUT", f"/user/scene/{scene_id}/name", {"name": "Evening"}) is None
    assert app.request("PUT", f"/user/scene/{scene_id}/param", routine(robot, "Evening", "do_scenes_segments", edited)) is None
    assert [listed["name"] for listed in app.request("GET", scenes)] == ["Evening"]
    run(app, sim_a75, scene_id)

    assert acted_on(robot) == [
        ("set_scenes_segments", {"data": [entry]}),
        ("reunion_scenes", {"data": [{"tid": scene["tid"]}]}),
        ("set_custom_mode", [105]),
        ("set_water_box_custom_mode", [203]),
        ("set_mop_mode", [301]),
        ("app_segment_clean", [{"segments": [HALL, KITCHEN], "repeat": 2}]),
    ]
    assert app.request("DELETE", f"/user/scene/{scene_id}") is None
    assert app.request("GET", scenes) == []


def test_a_whole_home_routine_sets_its_modes_and_repeat_then_starts(sim_a75, app):
    robot = sim_a75.robot
    robot.faults["do_scenes_app_start"] = Fault.UNKNOWN_METHOD
    settings = {"fan_power": 104, "water_box_mode": 202, "mop_mode": 300, "repeat": 2}

    created = app.request("POST", "/v2/user/scene", routine(robot, "Whole home", "do_scenes_app_start", [settings]))
    run(app, sim_a75, created["id"])

    assert acted_on(robot) == [
        ("set_custom_mode", [104]),
        ("set_water_box_custom_mode", [202]),
        ("set_mop_mode", [300]),
        ("set_clean_repeat_times", {"repeat": 2}),
        ("app_start", []),
    ]


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="S6: routine_runner translates scene steps and drops per-room new_segments (PR #298)",
)
def test_a_customize_routine_reaches_the_robot_with_its_per_room_settings(sim_a75, app):
    robot = sim_a75.robot
    per_room = [
        {"sid": KITCHEN, "fan_power": 101, "water_box_mode": 201, "mop_mode": 300, "repeat": 1},
        {"sid": HALL, "fan_power": 104, "water_box_mode": 203, "mop_mode": 301, "repeat": 2},
    ]
    scene = saved_on_robot(sim_a75, {"segs": [{"sid": KITCHEN}, {"sid": HALL}], "repeat": 1, "fan_power": 106,
                                     "water_box_mode": 204, "mop_mode": 302, "new_segments": per_room})
    params = {"data": [scene]}

    created = app.request("POST", "/v2/user/scene", routine(robot, "Customize", "do_scenes_segments", params))
    run(app, sim_a75, created["id"])

    assert [call.params for call in robot.calls if call.method == "do_scenes_segments"] == [params]
    assert {"set_custom_mode", "set_water_box_custom_mode", "set_mop_mode", "app_segment_clean"}.isdisjoint(robot.methods())


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="S6: -10005 on optional preset setter aborts routine (issue #249)",
)
def test_a_refused_suction_preset_does_not_stop_the_rooms_from_being_cleaned(sim_a75, app):
    robot = sim_a75.robot
    robot.faults["do_scenes_segments"] = Fault.UNKNOWN_METHOD
    robot.faults["set_custom_mode"] = Fault.INVALID_PARAMETER
    scene = saved_on_robot(sim_a75, {"segs": [{"sid": KITCHEN}, {"sid": HALL}], "repeat": 1, "fan_power": 104,
                                     "water_box_mode": 202})

    created = app.request("POST", "/v2/user/scene", routine(robot, "Kitchen and hall", "do_scenes_segments", {"data": [scene]}))
    run(app, sim_a75, created["id"])

    assert "set_custom_mode" in robot.methods()
    assert [call.params for call in robot.calls if call.method == "app_segment_clean"] == [
        [{"segments": [KITCHEN, HALL], "repeat": 1}]
    ]

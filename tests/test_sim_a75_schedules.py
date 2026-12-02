"""Schedules saved through the app's jobs API reach a fake a75 at their local wall-clock minute.

The server's own ScheduleRunner runs on a fake clock: each test ticks it every TICK_SECONDS across the slot,
and the routine runner's dispatch deadline reads the same clock.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest

import roborock_local_server.server as server_module
from roborock_local_server.server import ReleaseSupervisor
from shared import routine_runner
from shared.schedule_runner import TICK_SECONDS, ScheduleRunner
from test_sim_a75_routines import AppClient, wait_for_routines
from tests.sim.fake_robot import Fault, FakeRobot
from tests.sim.run import Simulator, wait_until

TICK = timedelta(seconds=TICK_SECONDS)
MINUTE = timedelta(minutes=1)
SLOT = datetime(2027, 6, 15, 9, 0, tzinfo=ZoneInfo("America/New_York"))
DAILY_AT_9 = "0 9 * * *"
TWO_ROOMS = {"repeat": 2, "segments": "16,18", "fan_power": 104, "water_box_mode": 203, "mop_mode": 300}
TWO_ROOMS_CLEAN = [{"segments": [16, 18], "repeat": 2}]
WHOLE_HOME = {"repeat": 1, "segments": "0", "fan_power": 104, "water_box_mode": 203, "mop_mode": 300}
WHOLE_HOME_START = {**WHOLE_HOME, "clean_mop": 1, "map_index": -1, "source": 3}


@dataclass
class FakeClock:
    now: datetime = datetime(2027, 1, 1, tzinfo=UTC)
    runner: ScheduleRunner | None = None


@pytest.fixture(autouse=True)
def clock(monkeypatch) -> FakeClock:
    """Installed before sim_a75 boots, so the supervisor builds a ScheduleRunner that only the test ticks."""
    fake = FakeClock()

    class ClockedScheduleRunner(ScheduleRunner):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            fake.runner = self

        async def run(self, stop_event, **_: Any) -> None:
            await stop_event.wait()

    class FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fake.now.astimezone(tz)

    monkeypatch.setattr(server_module, "ScheduleRunner", ClockedScheduleRunner)
    monkeypatch.setattr(routine_runner, "datetime", FakeDatetime)
    return fake


def job_param(entry: dict[str, Any]) -> dict[str, Any]:
    return {"id": 1, "method": "server_scheduled_start", "params": [entry]}


class Scheduler:
    def __init__(self, sim: Simulator, clock: FakeClock) -> None:
        self.sim = sim
        self.clock = clock
        self.app = AppClient(sim.https_url)
        self.jobs = f"/user/devices/{sim.robot.identity.duid}/jobs"

    def create(self, cron: str, entry: dict[str, Any]) -> str:
        body = {"cron": cron, "timeZoneId": "America/New_York", "enabled": True, "param": job_param(entry)}
        return self.app.request("POST", self.jobs, body)

    def update(self, job_id: str, body: dict[str, Any]) -> None:
        assert self.app.request("PUT", f"{self.jobs}/{job_id}", body) == "done"

    def run(self, start: datetime, end: datetime) -> list[datetime]:
        """Tick the server's runner every TICK_SECONDS from start through end; return the ticks that dispatched a job."""

        async def tick() -> list[dict[str, Any]]:
            return self.clock.runner.tick(self.clock.now)

        dispatched = []
        self.clock.now = start.astimezone(UTC)
        while self.clock.now <= end:
            if self.sim.call(tick()):
                dispatched.append(self.clock.now)
                wait_for_routines(self.sim)
            self.clock.now += TICK
        return dispatched


@pytest.fixture
def scheduler(sim_a75, clock) -> Scheduler:
    return Scheduler(sim_a75, clock)


def rpcs(robot: FakeRobot) -> list[tuple[str, Any]]:
    return [(call.method, call.params) for call in robot.calls]


def segment_cleans(robot: FakeRobot) -> list[Any]:
    return [call.params for call in robot.calls if call.method == "app_segment_clean"]


class FaultsOnce(dict):
    """Robot faults that each refuse one RPC, then clear."""

    def get(self, method: str, default: Any = None) -> Any:
        return self.pop(method, default)


def restart_server(sim: Simulator) -> None:
    async def restart() -> None:
        stopped = sim.supervisor
        await stopped.stop()
        sim.supervisor = ReleaseSupervisor(config=stopped.config, paths=stopped.paths)
        await sim.supervisor.start()

    sim.call(restart())
    sim.call(wait_until(lambda: sim.robot.connections == 2, timeout=10))


def test_a_room_schedule_cleans_its_rooms_with_its_settings_at_the_scheduled_minute(scheduler, sim_a75):
    scheduler.create(DAILY_AT_9, TWO_ROOMS)

    assert scheduler.run(SLOT - MINUTE, SLOT + MINUTE) == [SLOT]

    assert rpcs(sim_a75.robot) == [
        ("get_status", []),
        ("set_custom_mode", [104]),
        ("set_water_box_custom_mode", [203]),
        ("set_mop_mode", [300]),
        ("app_segment_clean", TWO_ROOMS_CLEAN),
    ]


def test_a_schedule_linked_to_a_robot_timer_asks_the_robot_to_run_that_timer(scheduler, sim_a75):
    robot = sim_a75.robot
    entry = {**TWO_ROOMS, "name": "1790000001"}
    robot.answers["get_server_timer"]["result"].append(["1790000001", "on", [DAILY_AT_9, ["start_clean", {"repeat": 2}]]])
    scheduler.create(DAILY_AT_9, entry)

    assert scheduler.run(SLOT - MINUTE, SLOT + MINUTE) == [SLOT]

    methods = robot.methods()
    assert methods[methods.index("server_scheduled_start") - 1] == "get_server_timer"
    assert [rpc for rpc in rpcs(robot) if rpc[0] != "get_server_timer"] == [("server_scheduled_start", [entry])]


def test_a_whole_home_schedule_is_one_app_start_marked_as_a_schedule(scheduler, sim_a75):
    scheduler.create(DAILY_AT_9, WHOLE_HOME)

    assert scheduler.run(SLOT - MINUTE, SLOT + MINUTE) == [SLOT]

    assert rpcs(sim_a75.robot) == [("get_status", []), ("app_start", [WHOLE_HOME_START])]


def test_a_refused_whole_home_start_is_resent_as_separate_settings(scheduler, sim_a75):
    robot = sim_a75.robot
    robot.faults = FaultsOnce(app_start=Fault.INVALID_PARAMETER)
    scheduler.create(DAILY_AT_9, WHOLE_HOME)

    assert scheduler.run(SLOT - MINUTE, SLOT + MINUTE) == [SLOT]

    assert rpcs(robot) == [
        ("get_status", []),
        ("app_start", [WHOLE_HOME_START]),
        ("set_custom_mode", [104]),
        ("set_water_box_custom_mode", [203]),
        ("set_mop_mode", [300]),
        ("set_clean_repeat_times", {"repeat": 1}),
        ("app_start", []),
    ]


def test_a_daily_schedule_keeps_its_local_time_across_dst_changes(scheduler, sim_a75):
    scheduler.create(DAILY_AT_9, TWO_ROOMS)
    slots = [
        datetime(2027, 3, 13, 14, 0, tzinfo=UTC),  # Saturday 09:00 EST
        datetime(2027, 3, 14, 13, 0, tzinfo=UTC),  # Sunday 09:00 EDT, after clocks spring forward at 02:00
        datetime(2027, 11, 6, 13, 0, tzinfo=UTC),  # Saturday 09:00 EDT
        datetime(2027, 11, 7, 14, 0, tzinfo=UTC),  # Sunday 09:00 EST, after clocks fall back at 02:00
    ]

    dispatched = [scheduler.run(slot - 61 * MINUTE, slot + 61 * MINUTE) for slot in slots]

    assert dispatched == [[slot] for slot in slots]
    assert segment_cleans(sim_a75.robot) == [TWO_ROOMS_CLEAN] * len(slots)


def test_a_wall_clock_time_that_dst_skips_or_repeats_runs_at_most_once(scheduler):
    scheduler.create("30 1,2 * * *", TWO_ROOMS)

    spring_forward = scheduler.run(datetime(2027, 3, 14, 6, 0, tzinfo=UTC), datetime(2027, 3, 14, 8, 0, tzinfo=UTC))
    fall_back = scheduler.run(datetime(2027, 11, 7, 5, 0, tzinfo=UTC), datetime(2027, 11, 7, 8, 0, tzinfo=UTC))

    # 01:30 EST runs and 02:30 does not exist.
    assert spring_forward == [datetime(2027, 3, 14, 6, 30, tzinfo=UTC)]
    # 01:30 EDT runs, the repeated 01:30 EST does not, and 02:30 EST runs.
    assert fall_back == [datetime(2027, 11, 7, 5, 30, tzinfo=UTC), datetime(2027, 11, 7, 7, 30, tzinfo=UTC)]


def test_a_slot_missed_while_the_robot_is_offline_is_not_run_late(scheduler, sim_a75, monkeypatch):
    monkeypatch.setattr(routine_runner, "_COMMAND_TIMEOUT_SECONDS", 1.0)
    robot = sim_a75.robot
    scheduler.create(DAILY_AT_9, TWO_ROOMS)

    sim_a75.call(robot.stop())
    assert scheduler.run(SLOT - MINUTE, SLOT + timedelta(seconds=80)) == [SLOT]
    sim_a75.call(robot.start())
    assert scheduler.run(SLOT + timedelta(seconds=100), SLOT + 5 * MINUTE) == []

    assert robot.calls == []


def test_editing_a_schedules_rooms_changes_its_next_run(scheduler, sim_a75):
    job_id = scheduler.create(DAILY_AT_9, TWO_ROOMS)
    assert scheduler.run(SLOT - MINUTE, SLOT + MINUTE) == [SLOT]

    scheduler.update(job_id, {"param": job_param({**TWO_ROOMS, "segments": "17"})})
    next_day = SLOT + timedelta(days=1)

    assert scheduler.run(next_day - MINUTE, next_day + MINUTE) == [next_day]
    assert segment_cleans(sim_a75.robot) == [TWO_ROOMS_CLEAN, [{"segments": [17], "repeat": 2}]]


def test_a_disabled_schedule_sends_nothing_at_its_slot(scheduler, sim_a75):
    job_id = scheduler.create(DAILY_AT_9, TWO_ROOMS)
    scheduler.update(job_id, {"enabled": False})

    assert scheduler.run(SLOT - MINUTE, SLOT + MINUTE) == []
    assert sim_a75.robot.calls == []


def test_a_schedule_still_runs_when_the_server_restarts_before_its_slot(scheduler, sim_a75):
    scheduler.create(DAILY_AT_9, TWO_ROOMS)
    assert scheduler.run(SLOT - 5 * MINUTE, SLOT - 2 * MINUTE) == []

    restart_server(sim_a75)

    # A fresh runner's first tick only sets its baseline, so the server must be back one tick before the slot.
    assert scheduler.run(SLOT - TICK, SLOT + MINUTE) == [SLOT]
    assert segment_cleans(sim_a75.robot) == [TWO_ROOMS_CLEAN]

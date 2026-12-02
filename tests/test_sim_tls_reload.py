"""reload_tls_services swaps the certificate under a live fake a75 (issue #289, fixed by #250)."""

import threading
import time


def _status_after_reload(sim, robot=None) -> float:
    """Reload with a new pair, check new clients get it, and return the seconds until the robot answers."""
    old = sim.served_certificate()
    reloaded_at = time.monotonic()
    new = sim.reload_tls()
    assert sim.command("get_status", robot=robot)[0]["state"] == 8
    elapsed = time.monotonic() - reloaded_at
    assert new != old
    assert sim.served_certificate() == new
    return elapsed


def _stable_thread_count(reads: int = 10, timeout: float = 5.0) -> int:
    """The thread count once it has held for `reads` polls in a row, so closing connections have finished."""
    deadline = time.monotonic() + timeout
    counts = [threading.active_count()]
    while len(counts) < reads or len(set(counts[-reads:])) > 1:
        if time.monotonic() > deadline:
            raise TimeoutError(f"thread count did not stabilize within {timeout}s: {counts[-reads:]}")
        time.sleep(0.05)
        counts.append(threading.active_count())
    return counts[-1]


def _thread_count_back_to(expected: int, timeout: float = 5.0) -> int:
    deadline = time.monotonic() + timeout
    while threading.active_count() != expected and time.monotonic() < deadline:
        time.sleep(0.05)
    return threading.active_count()


def test_reload_keeps_the_connected_robot_and_serves_the_new_certificate(sim_a75):
    assert _status_after_reload(sim_a75) < 5.0

    assert sim_a75.robot.connections == 1


def test_five_reloads_in_a_row(sim_a75):
    for _ in range(5):
        assert _status_after_reload(sim_a75) < 5.0

    assert sim_a75.robot.connections == 1


def test_reload_with_two_robots_connected(sim_a75):
    second = sim_a75.add_robot()

    _status_after_reload(sim_a75)

    for robot in (sim_a75.robot, second):
        assert sim_a75.command("get_status", robot=robot)[0]["state"] == 8
        assert robot.connections == 1


def test_reload_with_no_robot_connected_accepts_a_later_connect(sim_a75):
    from tests.sim.run import wait_until

    robot = sim_a75.robot
    sim_a75.call(robot.stop())
    sim_a75.call(wait_until(lambda: sim_a75.supervisor.runtime_state.health_snapshot()["active_mqtt_connections"] == 0))

    new = sim_a75.reload_tls()
    sim_a75.call(robot.start())

    assert sim_a75.served_certificate() == new
    assert sim_a75.command("get_status")[0]["state"] == 8
    assert robot.connections == 2


def test_ten_reloads_leak_no_threads(sim_a75):
    sim_a75.command("get_status")
    sim_a75.served_certificate()
    baseline = _stable_thread_count()

    for _ in range(10):
        _status_after_reload(sim_a75)

    assert _thread_count_back_to(baseline) == baseline

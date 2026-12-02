# a75 capture

Records what a Roborock Q Revo (`roborock.vacuum.a75`) answers through this server, and
decodes the Roborock app's traffic that the server traced. Every file it writes is anonymized.

The tool sends only read-only methods, the allowlist that `--help` prints. Nothing it
sends changes the robot's settings, maps or schedules.

It connects to the server's internal MQTT broker on `127.0.0.1`, the way scheduled
routines do. Run it where the server runs: inside the container, or on the host of a
bare-metal install.

## Capture the robot's answers

Docker (the image does not ship `tools/`, so copy it in first):

```sh
docker cp tools roborock-local-server:/app/
docker exec -it -w /app roborock-local-server \
  python -m tools.a75_capture.capture --config /app/config.toml --out /data/a75_02.20.04
```

Bare metal, from the repository root:

```sh
uv run python -m tools.a75_capture.capture --config config.toml --out data/a75_02.20.04
```

Each answered method becomes `<method>.json`, and `app_get_init_status` also yields
`feature_diff.md`. That file compares the robot's feature bits with python-roborock's
a75 baseline (firmware 02.20.60). The tool prints one line per method with its time, then a
total. It exits 1 when any method went unanswered, and writes nothing when none answered.
Use `--device <duid|name|model>` when the server knows more than one robot, and
`--timeout <seconds>` (default 10) for a slow robot.

Copy the folder into `tests/fixtures/a75_02.20.04/` in this repository:

```sh
docker cp roborock-local-server:/data/a75_02.20.04 tests/fixtures/
```

## Record what the app does

The server traces every MQTT message it relays to `<data_dir>/runtime/decompiled_mqtt.jsonl`.
`--record` notes where that trace ends, waits while you act in the app, and decodes what the
server traced in between when you press Enter:

```sh
docker exec -it -w /app roborock-local-server \
  python -m tools.a75_capture.capture --config /app/config.toml --record \
  --out /data/a75_02.20.04/app_captures/<action>.json
```

Do one action per recording, and name the file after it (`set_suction_max.json`). Keep
`[logging] backup_count` at 1 or more while recording. A recording survives one rotation
of the trace, and rotation without a backup drops what was traced before it.

`--decode` reads a trace file that already exists, for example one copied off the server:

```sh
uv run python -m tools.a75_capture.capture --decode decompiled_mqtt.jsonl --out decoded.json
```

A damaged trace makes `--decode` and `--record` exit 2. The error names the line and its
byte offset, and nothing is written.

## Keep the app off the robot's LAN port

The app talks to a robot on the same network directly over TCP 58867, and that traffic
never reaches the server. Block the phone from reaching the robot on that port, so the
app's commands go through the server and land in the trace. The rule must sit where the
traffic between the two crosses: on the router, or on the access point when both are on
the same Wi-Fi.

With nftables on a Linux router (replace the addresses):

```sh
nft add rule inet filter forward ip saddr <phone-ip> ip daddr <robot-ip> tcp dport 58867 drop
```

With iptables:

```sh
iptables -I FORWARD -s <phone-ip> -d <robot-ip> -p tcp --dport 58867 -j DROP
```

Two devices on one bridge or one Wi-Fi network do not pass through `FORWARD` unless the
bridge filters (`br_netfilter`) or the access point isolates clients. If it does neither, put
the phone on another SSID or VLAN than the robot, and block TCP 58867 between them.

Check the block with a short recording. A recording with zero exchanges means the app
reached the robot directly, and the tool says so.

## Anonymize

The capture anonymizes as it writes. It replaces each DUID, DID, local key, MAC, IP address,
SSID, token, password and serial number with a placeholder (`DUID_1`, `192.0.2.1`,
`02:00:00:00:00:01`) that stays the same across files. The server's MQTT credentials and
each robot's DUID, DID and local key are replaced wherever they appear, in any field. Running the anonymizer again
changes nothing.

To anonymize files from elsewhere in place:

```sh
uv run python -m tools.a75_capture.anonymize tests/fixtures/a75_02.20.04
```

Before committing a capture, run the leak check with your own list of private values, one
per line:

```sh
QREVO_PRIVATE_IDS=/path/to/private_ids.txt uv run pytest -q tests/test_a75_capture.py
```

The test fails when a committed a75 fixture holds any of them, and names only the file and
the line of the list. Without the variable it looks for `private/private_ids.txt` in the
folders above the repository, and skips when there is none.

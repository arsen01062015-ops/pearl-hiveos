#!/usr/bin/env python3
"""Run one BPM process per Blackwell card and relay its statistics to HiveOS."""

import argparse
import csv
import fcntl
import json
import math
import os
from pathlib import Path
import re
import selectors
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit


def atomic_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            json.dump(data, output, allow_nan=False)
            output.flush()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def text_env(name):
    return os.environ.get(name, "").strip()


def config(path):
    pools = [part for part in re.split(r"[\s,]+", text_env("CUSTOM_URL")) if part]
    if not pools:
        raise ValueError("Set Pool URL in the flight sheet")
    for pool in pools:
        endpoint = urlsplit(pool if "://" in pool else f"stratum+tcp://{pool}")
        if (endpoint.scheme not in {"stratum+tcp", "stratum+ssl"} or not endpoint.hostname
                or not endpoint.port or endpoint.username is not None or endpoint.path
                or endpoint.query or endpoint.fragment):
            raise ValueError(f"Expected a Pearl Stratum host and port: {pool}")

    wallet = text_env("CUSTOM_TEMPLATE")
    if not wallet or re.search(r"\s", wallet):
        raise ValueError("Set the pool account ID or PRL address in Wallet and worker template")
    extra = json.loads(text_env("CUSTOM_USER_CONFIG") or "{}")
    if not isinstance(extra, dict) or extra.keys() - {"devices", "tune", "max_temp"}:
        raise ValueError("Extra config accepts a JSON object with devices, tune and max_temp")
    indexes = extra.get("devices")
    if indexes is not None and (not isinstance(indexes, list) or not indexes
                                or any(type(index) is not int or index < 0 for index in indexes)
                                or len(set(indexes)) != len(indexes)):
        raise ValueError("devices must be a nonempty list of distinct NVIDIA GPU indices")
    tune = extra.get("tune", "auto")
    limit = extra.get("max_temp", 85)
    if (tune != "auto" and type(tune) is not bool) or type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('tune must be "auto", true or false and max_temp must be a temperature in °C')

    atomic_json(path, {"pools": pools, "wallet": wallet, "worker": text_env("WORKER_NAME") or "rig",
                       "devices": indexes, "tune": tune, "max_temp": limit})


def nvidia(fields):
    output = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=" + fields, "--format=csv,noheader,nounits"],
        text=True, stderr=subprocess.DEVNULL, timeout=3
    )
    return csv.reader(output.splitlines(), skipinitialspace=True)


def hardware(indexes):
    cards = []
    for index, uuid, pci, capability in nvidia("index,uuid,pci.bus_id,compute_cap"):
        if capability == "12.0":
            cards.append({"index": int(index), "uuid": uuid, "bus": int(pci.split(":")[-2], 16)})
    if indexes is not None:
        by_index = {card["index"]: card for card in cards}
        missing = [str(index) for index in indexes if index not in by_index]
        if missing:
            raise ValueError("These NVIDIA indices are missing or have the wrong architecture: " + ", ".join(missing))
        cards = [by_index[index] for index in indexes]
    if not cards:
        raise ValueError("Requires an NVIDIA GPU with compute capability 12.0")
    return cards


def update_card(card, row):
    event = row.get("event")
    if event == "stats":
        rate = row.get("TMAC_wall_s", 0)
        card["hashrate"] = rate * 1e12 if math.isfinite(rate) and rate >= 0 else 0
        card["last_rate"] = time.monotonic()
        card["accepted"] = row.get("accepted", 0)
        card["rejected"] = row.get("rejected", 0)
    elif event == "share":
        card["accepted"] = row.get("accepted_total", card.get("accepted", 0))
        card["rejected"] = row.get("rejected_total", card.get("rejected", 0))
    elif event in {"disconnected", "failback", "pool_reconnect", "priority_pause", "error", "complete"}:
        card["hashrate"] = 0
    else:
        return False
    if event in {"stats", "share"} and (rate := row.get("accepted_TH_s_30m")) is not None:
        card["accepted_ths_30m"] = rate
        card["accepted_window_s"] = row.get("submitted_window_s", 0)
        card["last_accepted_sample"] = time.monotonic()
    return True


def record_event(log, card, line):
    message = line.decode("utf-8", errors="replace").rstrip()
    print(f'[GPU {card["index"]}] {message}', flush=True)
    print(f'[GPU {card["index"]}] {message}', file=log, flush=True)
    try:
        row = json.loads(message)
    except ValueError:
        return False
    return isinstance(row, dict) and update_card(card, row)


def worker_args(binary, config, card, multiple):
    worker = config["worker"]
    if multiple:
        worker += f'-gpu{card["index"]}'
    arguments = [str(binary), "--wallet=" + config["wallet"], "--worker=" + worker,
                 "--max-temp", str(config["max_temp"]), "--device", "0",
                 "--json", "--log", "/dev/null"]
    arguments.extend("--pool=" + endpoint for endpoint in config["pools"])
    if config["tune"] == "auto":
        arguments.append("--tune-if-missing")
    elif config["tune"]:
        arguments.append("--tune")
    return arguments


def run(path, log_path):
    if not path.is_file():
        raise ValueError("The Pearl flight sheet configuration is missing")
    settings = json.loads(path.read_text())
    cards = hardware(settings["devices"])
    binary = Path(__file__).resolve().with_name("bpm")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    status_path = path.with_name("stats.json")
    processes = []
    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    start = time.monotonic()
    status = {"pid": os.getpid(), "start": start, "cards": cards}
    with path.with_name("runner.lock").open("a") as lock, log_path.open("a") as log, selectors.DefaultSelector() as streams:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            for card in cards:
                proc = subprocess.Popen(
                    worker_args(binary, settings, card, len(cards) > 1),
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True,
                    env={**os.environ, "CUDA_VISIBLE_DEVICES": card["uuid"],
                         "XDG_CACHE_HOME": str(log_path.parent / "cache" / card["uuid"])},
                )
                processes.append(proc)
                streams.register(proc.stdout, selectors.EVENT_READ, (card, bytearray()))
            atomic_json(status_path, status)
            while not stopping:
                changed = False
                for key, _mask in streams.select(timeout=0.5):
                    card, pending = key.data
                    data = os.read(key.fd, 65536)
                    if not data:
                        streams.unregister(key.fileobj)
                        if pending:
                            changed |= record_event(log, card, pending)
                        continue
                    pending.extend(data)
                    lines = pending.split(b"\n")
                    pending[:] = lines.pop()
                    for line in lines:
                        changed |= record_event(log, card, line)
                if changed:
                    atomic_json(status_path, status)
                failed = next((proc.returncode for proc in processes if proc.poll() is not None), None)
                if failed is not None:
                    raise RuntimeError(f"BPM worker stopped with status {failed}")
        finally:
            for proc in processes:
                if proc.poll() is None:
                    proc.terminate()
            deadline = time.monotonic() + 8
            for proc in processes:
                try:
                    proc.wait(timeout=max(0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                proc.stdout.close()
            status_path.unlink(missing_ok=True)


def sensor_value(value):
    return int(value) if value.isdecimal() else 0


def power_value(value):
    try:
        watts = float(value)
    except ValueError:
        return None
    return watts if math.isfinite(watts) and watts >= 0 else None


def stats(path, version):
    try:
        active = json.loads(path.with_name("stats.json").read_text())
        os.kill(active["pid"], 0)
    except (OSError, ValueError, KeyError):
        print("0\tnull")
        return

    try:
        sensors = {uuid: (sensor_value(temp), sensor_value(fan), power_value(power))
                   for uuid, temp, fan, power in nvidia("uuid,temperature.gpu,fan.speed,power.draw")}
    except (OSError, subprocess.SubprocessError):
        sensors = {}
    now = time.monotonic()
    cards = active["cards"]
    # BPM emits stats every 30 seconds. Allow time for the next round and poll.
    hashrates = [card.get("hashrate", 0) if now - card.get("last_rate", 0) < 45 else 0 for card in cards]
    readings = [sensors.get(card["uuid"], (0, 0, None)) for card in cards]
    power = [watts for _, _, watts in readings]
    fresh_accepted = [now - card.get("last_accepted_sample", 0) < 45 for card in cards]
    data = {"hs": hashrates, "hs_units": "hs",
            "temp": [temp for temp, _, _ in readings], "fan": [fan for _, fan, _ in readings],
            "power_w": power,
            "efficiency_th_per_w": [round(rate / 1e12 / watts, 4) if rate > 0 and watts else None
                                     for rate, watts in zip(hashrates, power)],
            "accepted_ths_30m": [card.get("accepted_ths_30m") if fresh else None
                                 for card, fresh in zip(cards, fresh_accepted)],
            "accepted_window_s": [card.get("accepted_window_s") if fresh else None
                                  for card, fresh in zip(cards, fresh_accepted)],
            "bus_numbers": [card["bus"] for card in cards],
            "uptime": max(0, int(now - active["start"])), "ver": version, "algo": "pearlhash",
            "ar": [sum(card.get(field, 0) for card in cards) for field in ("accepted", "rejected")]}
    print(f'{sum(hashrates) / 1000:.9f}\t{json.dumps(data, separators=(",", ":"))}')


def main():
    cli = argparse.ArgumentParser()
    modes = cli.add_subparsers(required=True, dest="mode")
    modes.add_parser("config").add_argument("config", type=Path)
    run_args = modes.add_parser("run")
    run_args.add_argument("config", type=Path)
    run_args.add_argument("log", type=Path)
    stat_args = modes.add_parser("stats")
    stat_args.add_argument("config", type=Path)
    stat_args.add_argument("version")
    args = cli.parse_args()
    try:
        if args.mode == "config":
            config(args.config)
        elif args.mode == "run":
            run(args.config, args.log)
        else:
            stats(args.config, args.version)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"pearl-hiveos: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

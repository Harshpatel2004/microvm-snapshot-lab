#!/usr/bin/env python3
"""Session start compared: a container (runc), a Kata container, and a Firecracker microVM cold or from a prepared disk.

Standard library only. Three subcommands, run in this order by .github/workflows/startup-compare.yml:

    sudo python3 compare_driver.py fc         <out> <boot runs> <prep runs> <kernel> <boot.ext4> <cold.ext4> <prepared.ext4>
    python3      compare_driver.py containers <out> <boot runs> <prep runs> <runtime>[,<runtime>...] <prepare cmd>
    python3      compare_driver.py report     <out>

"boot" runs a guest or container that only says it is up. "prep" runs the workspace prepare (clone a repository,
install its dependencies), the work a session does before its agent starts. A prepared disk already holds that work, so
its run only fetches the ref and checks the install is there: the best case for a prepared disk, with no staleness.

Containers run through Docker: `runc` is Docker's default runtime, any other name is a Docker runtime the workflow
resolves to a Kata shim (io.containerd.kata-qemu.v2 runs containerd-shim-kata-qemu-v2 from PATH). Kubernetes is left out on purpose; it adds the same overhead to a runc pod and a Kata pod.

Every arm is timed from the start request (firecracker or `docker run` spawned) to the `LAB_READY` line the guest or
container prints. The per-VM copy of a Firecracker root disk is timed apart, since a host with reflinks makes it free and
this runner's ext4 does not.
"""

import json
import os
import selectors
import statistics
import subprocess
import sys
import time

IMAGE = "lab-base:1"
TIMEOUT_S = 900
VCPUS, MEM_MIB = 2, 2048
BOOT_ARGS = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw init=/init"


def ms(t0, t1):
    return round((t1 - t0) * 1000)


def until_ready(argv, kill_after):
    """Spawn argv, return (ms to the LAB_READY line or None, last output lines). Kill it after READY or wait for it."""
    t0 = time.monotonic()
    p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    sel = selectors.DefaultSelector()
    sel.register(p.stdout, selectors.EVENT_READ)
    tail, ready = [], None
    while time.monotonic() < t0 + TIMEOUT_S:
        if not sel.select(timeout=1):
            if p.poll() is not None:
                break
            continue
        line = p.stdout.readline()
        if not line:
            break
        tail = (tail + [line.rstrip()])[-30:]
        if "LAB_READY" in line:
            ready = ms(t0, time.monotonic())
            break
        if "LAB_FAILED" in line:
            break
    if kill_after or ready is None:
        p.kill()
    try:
        p.wait(timeout=120)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
    return ready, tail


# --- Firecracker -------------------------------------------------------------------------------------------------


def fc_once(out, kernel, src_disk):
    disk = os.path.join(out, "vm-disk.ext4")
    t = time.monotonic()
    subprocess.run(["cp", "--sparse=always", src_disk, disk], check=True)
    copy_ms = ms(t, time.monotonic())
    cfg = {
        "boot-source": {"kernel_image_path": kernel, "boot_args": BOOT_ARGS},
        "drives": [{"drive_id": "root", "path_on_host": disk, "is_root_device": True, "is_read_only": False}],
        "machine-config": {"vcpu_count": VCPUS, "mem_size_mib": MEM_MIB},
        "network-interfaces": [{"iface_id": "eth0", "guest_mac": "06:00:AC:10:00:02", "host_dev_name": "tap0"}],
    }
    cfg_path = os.path.join(out, "vm.json")
    with open(cfg_path, "w") as f:
        json.dump(cfg, f)
    ready, tail = until_ready(["firecracker", "--no-api", "--config-file", cfg_path], kill_after=True)
    os.remove(disk)
    return copy_ms, ready, tail


def fc(out, boot_runs, prep_runs, kernel, boot_disk, cold_disk, prepared_disk):
    # Each disk's /init runs one command, baked in when the workflow built it: `true`, the prepare, or the check.
    arms = [("boot", "Firecracker", boot_disk, boot_runs), ("prep", "Firecracker, cold", cold_disk, prep_runs),
            ("prep", "Firecracker, prepared disk", prepared_disk, prep_runs)]
    results = []
    for mode, name, disk, runs in arms:
        r = {"mode": mode, "arm": name, "ms": [], "copy_ms": [], "failed": None}
        for i in range(runs):
            copy_ms, ready, tail = fc_once(out, kernel, disk)
            print(f"{mode} {name} {i}: copy {copy_ms} ms, ready {ready} ms", flush=True)
            if ready is None:
                r["failed"] = "\n".join(tail)
                break
            r["ms"].append(ready)
            r["copy_ms"].append(copy_ms)
        results.append(r)
    save(out, "fc.json", results)


# --- Containers --------------------------------------------------------------------------------------------------


def container_once(runtime, cmd):
    argv = ["docker", "run", "--rm", f"--cpus={VCPUS}", f"--memory={MEM_MIB}m"]
    if runtime != "runc":
        argv.append(f"--runtime={runtime}")
    argv += ["--entrypoint", "sh", IMAGE, "-c", f"{cmd} && echo LAB_READY"]
    return until_ready(argv, kill_after=False)


def containers(out, boot_runs, prep_runs, runtimes, prepare):
    results = []
    for mode, cmd, runs in (("boot", "true", boot_runs), ("prep", prepare, prep_runs)):
        for rt in runtimes:
            # A Kata runtime is named as its shim, io.containerd.kata-<hypervisor>.v2.
            label = "Container (runc)" if rt == "runc" else f"Kata container ({rt.split('.')[2]})"
            r = {"mode": mode, "arm": label, "ms": [], "copy_ms": [], "failed": None}
            for i in range(runs):
                ready, tail = container_once(rt, cmd)
                print(f"{mode} {label} {i}: ready {ready} ms", flush=True)
                if ready is None:
                    r["failed"] = "\n".join(tail)
                    break
                r["ms"].append(ready)
            results.append(r)
    save(out, "containers.json", results)


# --- Report ------------------------------------------------------------------------------------------------------


def save(out, name, obj):
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, name), "w") as f:
        json.dump(obj, f, indent=2)


def row(r):
    xs = r["ms"]
    if not xs:
        return f"| {r['arm']} | failed | | | | |"
    rest = xs[1:] or xs
    copy = f"{round(statistics.median(r['copy_ms']))}" if r["copy_ms"] else ""
    return f"| {r['arm']} | {len(xs)} | {xs[0]} | {round(statistics.median(rest))} | {max(rest)} | {copy} |"


def report(out):
    results = []
    for name in ("fc.json", "containers.json"):
        p = os.path.join(out, name)
        if os.path.exists(p):
            with open(p) as f:
                results += json.load(f)
    facts = os.environ.get("LAB_HOST_FACTS", "")
    lines = ["# Session start: containers, Kata and Firecracker", "", facts, "",
             f"Every guest and container is limited to {VCPUS} vCPU and {MEM_MIB} MiB. First is the first run of the "
             "arm; median and max are over the rest. Times in ms.", ""]
    for mode, title in (("boot", "Boot only: up and reporting"), ("prep", "Boot plus workspace prepare")):
        lines += [f"## {title}", "", "| arm | n | first | median | max | disk copy (ms) |", "|---|---|---|---|---|---|"]
        lines += [row(r) for r in results if r["mode"] == mode]
        lines.append("")
    for r in results:
        if r["failed"]:
            lines += [f"### {r['mode']} {r['arm']} failed", "", "```", r["failed"][-3000:], "```", ""]
    text = "\n".join(lines)
    with open(os.path.join(out, "summary.md"), "w") as f:
        f.write(text)
    print(text)


def main():
    cmd, out = sys.argv[1], sys.argv[2]
    os.makedirs(out, exist_ok=True)
    if cmd == "fc":
        fc(out, int(sys.argv[3]), int(sys.argv[4]), *sys.argv[5:9])
    elif cmd == "containers":
        containers(out, int(sys.argv[3]), int(sys.argv[4]), sys.argv[5].split(","), sys.argv[6])
    elif cmd == "report":
        report(out)
    else:
        sys.exit(f"unknown subcommand {cmd}")


if __name__ == "__main__":
    main()

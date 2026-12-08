#!/usr/bin/env python3
"""Session start compared: a k8s pod (runc), a Kata pod, and a Firecracker microVM cold or from a prepared disk.

Standard library only. Three subcommands, run in this order by .github/workflows/startup-compare.yml:

    sudo python3 compare_driver.py fc   <out> <boot runs> <prep runs> <kernel> <boot.ext4> <cold.ext4> <prepared.ext4>
    python3      compare_driver.py pods <out> <boot runs> <prep runs> <runtime>[,<runtime>...] <prepare cmd>
    python3      compare_driver.py report <out>

"boot" runs a guest or pod that only says it is up. "prep" runs the workspace prepare (clone a repository, install its
dependencies), the work a session does before its agent starts. A prepared disk already holds that work, so its run
only fetches the ref and checks the install is there: the best case for a prepared disk, with no staleness.

Each arm is timed from the start request (firecracker spawned, `kubectl apply` returned) to the guest's or pod's
`LAB_READY`. The per-session copy of a Firecracker root disk is timed apart, since a host with reflinks makes it free and
this runner's ext4 does not.
"""

import json
import os
import selectors
import statistics
import subprocess
import sys
import time

NS = "startup-lab"
POD_IMAGE = "docker.io/library/lab-base:1"
TIMEOUT_S = 900
VCPUS, MEM_MIB = 2, 2048
BOOT_ARGS = "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw init=/init"


def ms(t0, t1):
    return round((t1 - t0) * 1000)


# --- Firecracker -------------------------------------------------------------------------------------------------


def fc_once(out, kernel, src_disk, tag):
    """Copy the disk, boot it, return (copy_ms, ready_ms or None, last console lines)."""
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
    t0 = time.monotonic()
    p = subprocess.Popen(["firecracker", "--no-api", "--config-file", cfg_path], stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True, bufsize=1)
    sel = selectors.DefaultSelector()
    sel.register(p.stdout, selectors.EVENT_READ)
    tail, ready = [], None
    deadline = t0 + TIMEOUT_S
    while time.monotonic() < deadline:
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
    p.kill()
    p.wait()
    os.remove(disk)
    print(f"fc {tag}: copy {copy_ms} ms, ready {ready} ms", flush=True)
    return copy_ms, ready, tail


def fc(out, boot_runs, prep_runs, kernel, boot_disk, cold_disk, prepared_disk):
    # Each disk's /init runs one command, baked in when the workflow built it: `true`, the prepare, or the check.
    arms = [("boot", "fc", boot_disk, boot_runs), ("prep", "fc-cold", cold_disk, prep_runs),
            ("prep", "fc-prepared-disk", prepared_disk, prep_runs)]
    results = []
    for mode, name, disk, runs in arms:
        r = {"mode": mode, "arm": name, "ms": [], "copy_ms": [], "failed": None}
        for i in range(runs):
            copy_ms, ready, tail = fc_once(out, kernel, disk, f"{name}-{i}")
            if ready is None:
                r["failed"] = "\n".join(tail)
                break
            r["ms"].append(ready)
            r["copy_ms"].append(copy_ms)
        results.append(r)
    save(out, "fc.json", results)


# --- Pods --------------------------------------------------------------------------------------------------------


def kubectl(*args, stdin=None, check=True):
    return subprocess.run(["kubectl", *args], input=stdin, text=True, capture_output=True, check=check)


def pod_manifest(name, runtime, cmd):
    spec = {
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 0,
        "containers": [{
            "name": "c", "image": POD_IMAGE, "imagePullPolicy": "IfNotPresent",
            "command": ["sh", "-c", f"{cmd} && echo LAB_READY"],
            "resources": {"limits": {"cpu": str(VCPUS), "memory": f"{MEM_MIB}Mi"}},
        }],
    }
    if runtime != "runc":
        spec["runtimeClassName"] = runtime
    return json.dumps({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": NS}, "spec": spec})


def pod_once(name, runtime, cmd):
    t0 = time.monotonic()
    kubectl("apply", "-f", "-", stdin=pod_manifest(name, runtime, cmd))
    r = kubectl("wait", "-n", NS, "--for=jsonpath={.status.phase}=Succeeded", f"pod/{name}",
                f"--timeout={TIMEOUT_S}s", check=False)
    t1 = time.monotonic()
    why = None
    if r.returncode != 0:
        why = kubectl("logs", "-n", NS, name, "--tail=20", check=False).stdout
        why += kubectl("describe", "pod", "-n", NS, name, check=False).stdout[-2000:]
    kubectl("delete", "pod", "-n", NS, name, "--grace-period=0", "--force", "--wait=true", check=False)
    print(f"pod {name}: {ms(t0, t1)} ms{' FAILED' if why else ''}", flush=True)
    return (None, why) if why else (ms(t0, t1), None)


def pods(out, boot_runs, prep_runs, runtimes, prepare):
    kubectl("create", "namespace", NS, check=False)
    results = []
    for mode, cmd, runs in (("boot", "true", boot_runs), ("prep", prepare, prep_runs)):
        for rt in runtimes:
            r = {"mode": mode, "arm": rt, "ms": [], "copy_ms": [], "failed": None}
            for i in range(runs):
                t, why = pod_once(f"{mode}-{rt}-{i}", rt, cmd)
                if t is None:
                    r["failed"] = why
                    break
                r["ms"].append(t)
            results.append(r)
    save(out, "pods.json", results)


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
    for name in ("fc.json", "pods.json"):
        p = os.path.join(out, name)
        if os.path.exists(p):
            results += json.load(open(p))
    facts = os.environ.get("LAB_HOST_FACTS", "")
    lines = ["# Session start: pods, Kata and Firecracker", "", facts, "",
             f"Every guest and pod is limited to {VCPUS} vCPU and {MEM_MIB} MiB (a Kata pod's VM gets its default on "
             "top). First is the first run of the arm; median and max are over the rest. Times in ms.", ""]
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
    elif cmd == "pods":
        pods(out, int(sys.argv[3]), int(sys.argv[4]), sys.argv[5].split(","), sys.argv[6])
    elif cmd == "report":
        report(out)
    else:
        sys.exit(f"unknown subcommand {cmd}")


if __name__ == "__main__":
    main()

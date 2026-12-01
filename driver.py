#!/usr/bin/env python3
"""Firecracker snapshot lab driver.

Boots a microVM, snapshots it after a stand-in "prepare", restores clones from
that snapshot, injects a per-session identity into each clone, and records what
the guest daemon reports when it dials out.

Run as root on a Linux host with /dev/kvm:  driver.py smoke | full
Needs in $LAB_DIR: firecracker, vmlinux, rootfs.base.ext4 (see the workflow).
"""
import http.client
import json
import mmap
import os
import queue
import secrets
import socket
import statistics
import subprocess
import sys
import threading
import time

LAB = os.environ.get("LAB_DIR", "/srv/lab")
FC = f"{LAB}/firecracker"
KERNEL = f"{LAB}/vmlinux"
BASE_ROOTFS = f"{LAB}/rootfs.base.ext4"
ROOTFS = f"{LAB}/vm/rootfs.ext4"  # the one path every VM's drive points at; each VM bind-mounts its own disk here
OUT = f"{LAB}/out"
SNAP = f"{LAB}/snap"
TAP_IP, PORT = "172.16.0.1", 9000
GUEST_MAC = "06:00:AC:10:00:02"  # the rootfs derives 172.16.0.2 from this
TAP_MAC = "02:FC:00:00:00:01"  # same in every namespace, so a clone's ARP entry stays valid
MEM_MIB, VCPUS = int(os.environ.get("LAB_MEM_MIB", "512")), 1
SECRET = "LABSECRET-" + secrets.token_hex(12)

events = queue.Queue()
pending = []
pending_lock = threading.Lock()
vms, namespaces = [], []


def sh(cmd):
    return subprocess.run(cmd, shell=True, check=True, capture_output=True, text=True).stdout.strip()


def ms(a, b):
    return round((b - a) / 1e6, 2)


def listen(ns):
    """Open the control listener inside one network namespace."""
    me = os.open("/proc/self/ns/net", os.O_RDONLY)
    target = os.open(f"/run/netns/{ns}", os.O_RDONLY)
    os.setns(target, os.CLONE_NEWNET)
    try:
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((TAP_IP, PORT))
        s.listen(64)
    finally:
        os.setns(me, os.CLONE_NEWNET)
        os.close(me)
        os.close(target)

    def loop():
        while True:
            try:
                c, _ = s.accept()
            except OSError:
                return
            t, wall = time.monotonic_ns(), time.time_ns()
            data = b""
            c.settimeout(2)
            try:
                while not data.endswith(b"\n"):
                    chunk = c.recv(65536)
                    if not chunk:
                        break
                    data += chunk
            except OSError:
                pass
            c.close()
            if data:
                ev = json.loads(data)
                ev.update(_t=t, _ns=ns, _host_wall_ns=wall)
                events.put(ev)

    threading.Thread(target=loop, daemon=True).start()


def netns_up(ns):
    sh(f"ip netns add {ns}")
    namespaces.append(ns)
    for c in (
        "ip tuntap add dev tap0 mode tap",
        f"ip link set dev tap0 address {TAP_MAC}",
        f"ip addr add {TAP_IP}/30 dev tap0",
        "ip link set tap0 up",
        "ip link set lo up",
    ):
        sh(f"ip netns exec {ns} {c}")
    listen(ns)


def wait_event(ns, kind, session=None, timeout=90):
    """Safe to call from several threads. Event times are stamped by the listener, not here."""
    end = time.monotonic() + timeout
    while True:
        with pending_lock:
            while not events.empty():
                pending.append(events.get())
            for ev in pending:
                if ev["_ns"] == ns and ev["event"] == kind and (session is None or ev.get("session") == session):
                    pending.remove(ev)
                    return ev
        if time.monotonic() > end:
            raise TimeoutError(f"no '{kind}' event from namespace {ns} (session {session})")
        time.sleep(0.0005)


class UnixConn(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost")
        self.unix_path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.connect(self.unix_path)


def api(vm, method, path, body=None):
    c = UnixConn(vm.sock)
    c.request(method, path, None if body is None else json.dumps(body),
              {"Content-Type": "application/json", "Accept": "application/json"})
    r = c.getresponse()
    data = r.read().decode()
    c.close()
    if r.status >= 300:
        raise RuntimeError(f"{vm.name}: {method} {path} -> {r.status} {data}")
    return data


def copy_disk(src, dst):
    t = time.monotonic_ns()
    sh(f"cp --sparse=always --reflink=auto {src} {dst}")
    return ms(t, time.monotonic_ns())


class VM:
    """One firecracker process in its own network namespace, with its own disk bound at ROOTFS."""

    def __init__(self, ns, name, disk):
        self.ns, self.name = ns, name
        self.sock = f"{LAB}/run/{name}.sock"
        if os.path.exists(self.sock):
            os.remove(self.sock)
        self.log = open(f"{OUT}/{name}.console.log", "wb")
        inner = f"mount --bind {disk} {ROOTFS} && exec {FC} --api-sock {self.sock}"
        self.t_spawn = time.monotonic_ns()
        # Every step execs the next, so self.p.pid is the firecracker process.
        self.p = subprocess.Popen(
            ["ip", "netns", "exec", ns, "unshare", "-m", "sh", "-c", inner],
            stdout=self.log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
        )
        vms.append(self)
        deadline = time.monotonic() + 10
        while True:
            try:
                s = socket.socket(socket.AF_UNIX)
                s.connect(self.sock)
                s.close()
                break
            except OSError:
                if self.p.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(f"{name}: firecracker did not open its API socket")
                time.sleep(0.0005)
        self.t_sock = time.monotonic_ns()

    def boot(self, mmds):
        api(self, "PUT", "/boot-source", {"kernel_image_path": KERNEL, "boot_args": "console=ttyS0 reboot=k panic=1"})
        api(self, "PUT", "/drives/rootfs",
            {"drive_id": "rootfs", "path_on_host": ROOTFS, "is_root_device": True, "is_read_only": False})
        api(self, "PUT", "/machine-config", {"vcpu_count": VCPUS, "mem_size_mib": MEM_MIB})
        api(self, "PUT", "/network-interfaces/net1",
            {"iface_id": "net1", "guest_mac": GUEST_MAC, "host_dev_name": "tap0"})
        api(self, "PUT", "/mmds/config", {"network_interfaces": ["net1"], "version": "V2"})
        api(self, "PUT", "/mmds", mmds)
        self.t_start = time.monotonic_ns()
        api(self, "PUT", "/actions", {"action_type": "InstanceStart"})

    def memory_kb(self):
        want = ("Rss", "Pss", "Private_Dirty", "Private_Clean", "Shared_Clean")
        out = {}
        with open(f"/proc/{self.p.pid}/smaps_rollup") as f:
            for line in f:
                k, _, v = line.partition(":")
                if k in want:
                    out[k] = int(v.split()[0])
        return out

    def kill(self):
        if self.p.poll() is None:
            self.p.kill()
            self.p.wait()
        self.log.close()


def cold_boot(i):
    disk = f"{LAB}/vm/cold{i}.ext4"
    copy_disk(BASE_ROOTFS, disk)
    t0 = time.monotonic_ns()
    vm = VM("cold", f"cold{i}", disk)
    vm.boot({"build_secret": SECRET, "session": {"name": f"cold-{i}", "token": "tok-cold"}})
    ready = wait_event("cold", "ready")
    reg = wait_event("cold", "registered", f"cold-{i}")
    time.sleep(1)
    rec = {
        "spawn_to_api_ms": ms(vm.t_spawn, vm.t_sock),
        "start_to_ready_ms": ms(vm.t_start, ready["_t"]),
        "total_to_registered_ms": ms(t0, reg["_t"]),
        "memory_kb": vm.memory_kb(),
        "guest_kernel": reg.get("kernel"),
    }
    vm.kill()
    os.remove(disk)
    return rec


def make_template():
    disk = f"{LAB}/vm/template.ext4"
    copy_disk(BASE_ROOTFS, disk)
    vm = VM("tmpl", "template", disk)
    vm.boot({"build_secret": SECRET})
    ready = wait_event("tmpl", "ready")
    time.sleep(2)  # let boot-time work settle before freezing
    api(vm, "PATCH", "/vm", {"state": "Paused"})
    pause_wall_ns = time.time_ns()
    t = time.monotonic_ns()
    api(vm, "PUT", "/snapshot/create",
        {"snapshot_type": "Full", "snapshot_path": f"{SNAP}/vmstate", "mem_file_path": f"{SNAP}/mem"})
    create_ms = ms(t, time.monotonic_ns())
    vm.kill()

    def size(p):
        st = os.stat(p)
        return {"apparent_mib": round(st.st_size / 2**20, 3), "on_disk_mib": round(st.st_blocks * 512 / 2**20, 3)}

    def count(path, needle):
        n, pos = 0, 0
        with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m:
            while (pos := m.find(needle, pos)) != -1:
                n, pos = n + 1, pos + 1
        return n

    return {
        "disk": disk,
        "ready": ready,
        "pause_wall_ns": pause_wall_ns,
        "report": {
            "guest_memory_mib": MEM_MIB,
            "snapshot_create_ms": create_ms,
            "memory_file": size(f"{SNAP}/mem"),
            "state_file": size(f"{SNAP}/vmstate"),
            "disk_file": size(disk),
            "secret_copies_in_memory_file": count(f"{SNAP}/mem", SECRET.encode()),
            "secret_copies_in_disk_file": count(disk, SECRET.encode()),
        },
    }


def restore(tmpl, ns, name, clock_realtime=False, precopied=False):
    """Restore one clone, give it an identity, wait for it to register. Returns (record, vm, event)."""
    disk = f"{LAB}/vm/{name}.ext4"
    copy_ms = 0 if precopied else copy_disk(tmpl["disk"], disk)
    t0 = time.monotonic_ns()
    vm = VM(ns, name, disk)
    load = {
        "snapshot_path": f"{SNAP}/vmstate",
        "mem_backend": {"backend_path": f"{SNAP}/mem", "backend_type": "File"},
        "resume_vm": False,
    }
    if clock_realtime:
        load["clock_realtime"] = True  # x86 only: advance the guest clock on load
    api(vm, "PUT", "/snapshot/load", load)
    t_loaded = time.monotonic_ns()
    store_after_load = api(vm, "GET", "/mmds").strip()
    api(vm, "PUT", "/mmds", {"session": {"name": name, "token": f"tok-{name}"}})
    api(vm, "PATCH", "/vm", {"state": "Resumed"})
    t_resumed = time.monotonic_ns()
    ev = wait_event(ns, "registered", name)
    rec = {
        "disk_copy_ms": copy_ms,
        "spawn_to_api_ms": ms(vm.t_spawn, vm.t_sock),
        "load_ms": ms(vm.t_sock, t_loaded),
        "identity_and_resume_ms": ms(t_loaded, t_resumed),
        "resume_to_registered_ms": ms(t_resumed, ev["_t"]),
        "total_to_registered_ms": ms(t0, ev["_t"]),
        "state_survived": ev["nonce"] == tmpl["ready"]["nonce"] and ev["prepared"] == tmpl["ready"]["prepared"],
        "identity_correct": ev.get("session") == name and ev.get("token") == f"tok-{name}",
        "metadata_store_after_load": store_after_load,
        "guest_clock_behind_s": round((ev["_host_wall_ns"] - ev["wall_ns"]) / 1e9, 2),
        "since_pause_s": round((ev["_host_wall_ns"] - tmpl["pause_wall_ns"]) / 1e9, 2),
    }
    return rec, vm, ev


def spread(xs):
    xs = sorted(xs)
    return {"n": len(xs), "min": xs[0], "median": round(statistics.median(xs), 2), "max": xs[-1]}


def host_facts():
    cpu = sh("grep -m1 'model name' /proc/cpuinfo | cut -d: -f2").strip()
    return {
        "cpu": cpu,
        "virt": sh("systemd-detect-virt || true"),
        "kernel": sh("uname -r"),
        "arch": sh("uname -m"),
        "cpus": os.cpu_count(),
        "mem_total_mib": int(sh("awk '/MemTotal/{print $2}' /proc/meminfo")) // 1024,
        "firecracker": sh(f"{FC} --version | head -1"),
        "guest_kernel_file": os.path.basename(os.path.realpath(KERNEL)),
    }


def main(stage):
    full = stage == "full"
    for d in (OUT, SNAP, f"{LAB}/vm", f"{LAB}/run"):
        os.makedirs(d, exist_ok=True)
    open(ROOTFS, "ab").close()  # mount point for every VM's disk
    res = {"stage": stage, "host": host_facts()}

    netns_up("cold")
    res["cold_boot"] = [cold_boot(i) for i in range(5 if full else 1)]

    netns_up("tmpl")
    tmpl = make_template()
    res["snapshot"] = tmpl["report"]

    netns_up("r")
    res["restore"] = []
    for i in range(10 if full else 1):
        rec, vm, _ = restore(tmpl, "r", f"restore-{i}")
        res["restore"].append(rec)
        vm.kill()
        os.remove(f"{LAB}/vm/restore-{i}.ext4")

    if full:
        # Two clones of one snapshot, alive together: what do they share?
        evs = []
        for i in range(2):
            netns_up(f"u{i}")
            _, _, ev = restore(tmpl, f"u{i}", f"twin-{i}")
            evs.append(ev)
        keys = ("boot_id", "machine_id", "hostname", "cached_rand", "prng_next", "kernel_rand", "fresh_uuid")
        res["twins"] = {k: {"same": evs[0][k] == evs[1][k], "a": evs[0][k], "b": evs[1][k]} for k in keys}
        for vm in list(vms):
            vm.kill()

        # Memory: N clones of one snapshot, idle.
        n = 8
        avail = lambda: int(sh("awk '/MemAvailable/{print $2}' /proc/meminfo"))
        before = avail()
        clones = []
        for i in range(n):
            netns_up(f"d{i}")
            _, vm, _ = restore(tmpl, f"d{i}", f"dense-{i}")
            clones.append(vm)
        time.sleep(3)
        per = [vm.memory_kb() for vm in clones]
        res["density"] = {
            "clones": n,
            "guest_memory_mib_each": MEM_MIB,
            "host_available_drop_mib": round((before - avail()) / 1024, 1),
            "pss_mib_each": spread([round(p["Pss"] / 1024, 1) for p in per]),
            "rss_mib_each": spread([round(p["Rss"] / 1024, 1) for p in per]),
            "private_dirty_mib_each": spread([round(p["Private_Dirty"] / 1024, 1) for p in per]),
        }

        for vm in clones:
            vm.kill()

        # Restores with the host page cache dropped first, so the memory file comes from disk.
        res["restore_cold_cache"] = []
        for i in range(3):
            sh("sync; echo 3 > /proc/sys/vm/drop_caches")
            rec, vm, _ = restore(tmpl, "r", f"coldcache-{i}")
            res["restore_cold_cache"].append(rec)
            vm.kill()

        # The same restore with the x86-only clock option.
        rec, vm, _ = restore(tmpl, "r", "clockfix", clock_realtime=True)
        res["clock_realtime"] = {"guest_clock_behind_s": rec["guest_clock_behind_s"], "since_pause_s": rec["since_pause_s"]}
        vm.kill()

        # Eight restores started at the same moment, disks copied beforehand.
        burst = []
        for i in range(n):
            netns_up(f"b{i}")
            copy_disk(tmpl["disk"], f"{LAB}/vm/burst-{i}.ext4")

        def one(i):
            burst.append(restore(tmpl, f"b{i}", f"burst-{i}", precopied=True)[0]["total_to_registered_ms"])

        t = time.monotonic_ns()
        threads = [threading.Thread(target=one, args=(i,)) for i in range(n)]
        [th.start() for th in threads]
        [th.join() for th in threads]
        res["burst"] = {"clones": n, "all_registered_ms": ms(t, time.monotonic_ns()), "each_ms": spread(burst)}

    with open(f"{OUT}/results.json", "w") as f:
        json.dump(res, f, indent=2)
    with open(f"{OUT}/summary.md", "w") as f:
        f.write(summary(res))
    print(summary(res))


def summary(r):
    h, s = r["host"], r["snapshot"]
    cold = spread([c["total_to_registered_ms"] for c in r["cold_boot"]])
    rest = spread([c["total_to_registered_ms"] for c in r["restore"]])
    lines = [
        f"## Firecracker snapshot lab ({r['stage']})",
        "",
        f"Host: {h['cpu']}, {h['cpus']} vCPU, {h['mem_total_mib']} MiB, {h['arch']}, kernel {h['kernel']}, "
        f"virtualization `{h['virt']}`. {h['firecracker']}. Guest kernel `{h['guest_kernel_file']}`, "
        f"{VCPUS} vCPU, {MEM_MIB} MiB.",
        "",
        "Timings are from a shared x86 runner under nested virtualization. They do not predict bare metal.",
        "",
        "| Measure | n | min | median | max |",
        "|---|---|---|---|---|",
        f"| Cold boot to registered (ms) | {cold['n']} | {cold['min']} | {cold['median']} | {cold['max']} |",
        f"| Restore to registered (ms) | {rest['n']} | {rest['min']} | {rest['median']} | {rest['max']} |",
    ]
    for key, label in (("spawn_to_api_ms", "process start to API ready"), ("load_ms", "snapshot load"),
                       ("identity_and_resume_ms", "identity inject and resume"),
                       ("resume_to_registered_ms", "resume to registered"), ("disk_copy_ms", "disk copy (not in total)")):
        x = spread([c[key] for c in r["restore"]])
        lines.append(f"| Restore: {label} (ms) | {x['n']} | {x['min']} | {x['median']} | {x['max']} |")
    ok = lambda k: f"{sum(1 for c in r['restore'] if c[k])} of {len(r['restore'])}"
    lines += [
        "",
        f"- State from before the snapshot survived: {ok('state_survived')} restores.",
        f"- Clone registered under its injected identity: {ok('identity_correct')} restores.",
        f"- Guest clock behind host after restore: {r['restore'][-1]['guest_clock_behind_s']} s "
        f"({r['restore'][-1]['since_pause_s']} s after the template was paused).",
        f"- Snapshot of a {s['guest_memory_mib']} MiB guest: memory file {s['memory_file']['apparent_mib']} MiB "
        f"({s['memory_file']['on_disk_mib']} MiB on disk), state file {round(s['state_file']['apparent_mib'] * 1024)} KiB, "
        f"created in {s['snapshot_create_ms']} ms.",
        f"- Build secret copies found after scrubbing: {s['secret_copies_in_memory_file']} in the memory file, "
        f"{s['secret_copies_in_disk_file']} in the disk file.",
        f"- Cold-boot VM memory: {round(r['cold_boot'][-1]['memory_kb']['Rss'] / 1024, 1)} MiB resident.",
    ]
    if "twins" in r:
        lines += ["", "| Two clones of one snapshot | Same in both? |", "|---|---|"]
        lines += [f"| `{k}` | {'SAME' if v['same'] else 'different'} |" for k, v in r["twins"].items()]
    if "density" in r:
        d = r["density"]
        lines += [
            "",
            f"- {d['clones']} idle clones of one snapshot, {d['guest_memory_mib_each']} MiB guest memory each: "
            f"host available memory fell {d['host_available_drop_mib']} MiB. Per clone, median resident "
            f"{d['rss_mib_each']['median']} MiB, proportional "
            f"memory {d['pss_mib_each']['median']} MiB, private dirty {d['private_dirty_mib_each']['median']} MiB.",
        ]
    stores = sorted({c["metadata_store_after_load"] for c in r["restore"]})
    lines.append(f"- Metadata store read back after load, before the identity write: {stores}.")
    if "restore_cold_cache" in r:
        x = spread([c["total_to_registered_ms"] for c in r["restore_cold_cache"]])
        y = spread([c["resume_to_registered_ms"] for c in r["restore_cold_cache"]])
        lines.append(f"- Restore with the host page cache dropped first (n={x['n']}): {x['min']} to {x['max']} ms to "
                     f"registered (median {x['median']}); resume to registered median {y['median']} ms.")
    if "clock_realtime" in r:
        c = r["clock_realtime"]
        lines.append(f"- With `clock_realtime` on load: guest clock behind host {c['guest_clock_behind_s']} s "
                     f"({c['since_pause_s']} s after the template was paused).")
    if "burst" in r:
        b = r["burst"]
        lines.append(f"- {b['clones']} restores started together: all registered in {b['all_registered_ms']} ms; "
                     f"each took {b['each_ms']['min']} to {b['each_ms']['max']} ms (median {b['each_ms']['median']}).")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    stage = sys.argv[1] if len(sys.argv) > 1 else "smoke"
    try:
        main(stage)
    except Exception:
        for vm in vms:
            vm.kill()
        sys.stdout.flush()
        subprocess.run(f"tail -n 25 {OUT}/*.console.log", shell=True)
        raise
    finally:
        for vm in vms:
            vm.kill()
        for ns in namespaces:
            subprocess.run(f"ip netns del {ns}", shell=True)
        subprocess.run(f"chmod -R a+rX {OUT}", shell=True)

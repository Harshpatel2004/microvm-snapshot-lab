# Firecracker snapshot lab

A small test of one idea: start a session by restoring a microVM snapshot,
give the clone its identity after the restore, and let a daemon inside the
guest dial out and register.

It needs a Linux host with `/dev/kvm`. The workflow in
`.github/workflows/lab.yml` runs it on a GitHub-hosted x86 runner.

## What it does

1. Boots a Firecracker microVM cold and times it to "registered".
2. Boots a template, lets the guest daemon do a stand-in prepare, pauses it and
   takes a full snapshot.
3. Restores clones of that snapshot, each in its own network namespace with its
   own copy of the disk. Writes a session name and token to the metadata
   service, resumes the clone, and waits for the guest daemon to register.
4. In `full` mode: runs two clones side by side and compares their identifiers
   and random numbers, then runs eight clones and reads their memory use.
5. Searches the memory file and the disk file for a build secret the guest used
   and deleted before the snapshot.

## Files

- `agent/main.go`: the guest daemon stand-in.
- `driver.py`: the host side. Python standard library only. Run as root.
- `.github/workflows/lab.yml`: fetches Firecracker v1.18.0 (checksum verified)
  and the project's CI kernel and rootfs, builds the image, runs the driver.

## Reading the results

Timings come from a shared x86 runner under nested virtualization. They do not
predict bare metal or arm64. The pass or fail checks do transfer. The guest
runs Firecracker's CI kernel (6.18 at the time of writing), which is told to
reseed its random-number generator after a restore on both x86 and arm64.
Only x86 has been run.

## Not covered

- The jailer, which production use requires.
- Outbound internet from the guest. The listener sits in the clone's own
  namespace, so no address translation is set up.
- Copy-on-write disks. Each clone gets a full copy, timed separately.
- Lazy memory loading through a page-fault handler.

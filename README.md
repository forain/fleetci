# FleetCI

A small build, test and merge-queue service for a handful of machines at home,
written in Rust. It builds [LeandrOS](https://github.com/forain/leandros)
images, boots them in QEMU, spreads the tests over every machine that can run
them, and decides which branches may merge.

One server keeps the state. One worker runs on each machine (Linux or macOS,
x86_64 or arm64) and connects out to it, so workers need no open ports.

## What it does

- **Spreads work** by measured run times: builds, test groups and image
  transfers go where they finish first, and waiting work moves to a machine
  that becomes free.
- **Reports what happened.** A verdict comes from a table with one row per
  test, never from the end of a log. A test that did not run is not a pass,
  every retry is shown, and a broken machine is not a failed test.
- **Keeps going.** The server can restart at any time; running work goes on.
- **Sends only what changed** of a disk image: blocks are matched by content.
- **Merge queue** with batches, bisection of failures and speculative trains.
  What fails on main as well, on the same machine, strikes no lane. With
  `search_culprit` the lane to blame is found with the failed commands only;
  what merges has still passed every test. In `shadow` mode it tests
  everything and moves no branch. It never pushes.
- **Limits per lane**, so that many lane runs do not hold up the merge queue,
  which goes first and may have lane work stopped and queued again. A machine
  that nobody else wants takes shards over the limit; they are stopped first.
- **Web page** (read-only) and a **command line** for everything else.

## Quick look

```sh
fleet status                                   # machines, running work, alerts
J=$(fleet run <full-sha> --suite vfs)          # build and test a commit
fleet jobs --state open                        # running: a task runs; queued: none does
fleet wait $J && fleet result $J               # exit code: 0 pass, 1 fail, 3 neither
fleet logs $J --task $J.t3 --follow
fleet logs $J --task $J.t3 --raw               # with the compiler warnings it leaves out
fleet evidence $J.t3 --out DIR                 # serial log and more of its failed commands
fleet run <full-sha> --suite vfs --keep-output # then `fleet evidence` has what passed as well
fleet run <full-sha> --suite vfs --fresh       # also what passed before (same images, same tests)
fleet perf <base> <commit> --arch x86_64 -- /bin/bench   # slower than its base?
fleet flow                                   # merges, waiting times, what the machines did
fleet queue add <lane> <full-sha> "message"
```

## Install

In short; the whole way, with updates, backups and what to do about a failure, is
in [docs/operating.md](docs/operating.md), every setting in
[docs/configuration.md](docs/configuration.md).

Binaries for Linux (static) and macOS are on the
[releases page](https://github.com/forain/fleetci/releases); `main` is usually
well ahead of them. To build from source:

```sh
cargo build --release
```

1. **Server:** copy `deploy/server.example.toml` to
   `~/.config/leandros-fleet/server.toml`, edit it, and check it with
   `fleet-server check-config`.
2. **Certificates:** `fleet-server ca init`, then `ca issue-server <address>`
   and `ca issue <machine>` for every worker.
3. **Services:** `deploy/` has systemd units, a macOS LaunchAgent and the setup
   of a work volume that shares unchanged blocks between image copies.
4. **Warm builds:** set `warm_builds = "<farm>/warm"` in the `[runner]` table of
   `worker.toml`. Builds then start from a copy of the last good tree (main's,
   if there is one of the last day) that shares its blocks (XFS with reflink,
   btrfs, APFS), always at the same path, which cargo needs. There is one place
   per architecture (`warm_places`), shared by the plain build and its variants
   (boards, kernel configs); a build waits up to `warm_wait_s` (240) for it. An
   alert tells when a host cannot make the copy, and `fleet job` shows for each
   build whether it was warm, or why not. One that fails in a copy is tried
   once more from nothing. With `warm_check_hours` in `server.toml`, main is
   also built both ways and the files are compared. What differs between any two
   builds goes into `warm_check_ignore` (whole files) or, better,
   `warm_check_mask`: a regular expression whose one group is the value to leave
   out, so that every other byte of the file still counts. It must match exactly
   once in a file. For a build time in a tag:
   `warm_check_mask = ['BUILD-TAG:[0-9a-f]{10}-([0-9]{8}T[0-9]{4}Z)\x00']`.
5. **Work volume on a loop file:** deleted images do not give all their room
   back to the host's disk. Set `trim_command` in `worker.toml` (off by
   default) and allow it with `deploy/fleet-trim.sudoers.example`, or with
   `deploy/fleet-trim.path` and `.service` where the worker may not use sudo.
   It runs when the disk still lacks room for a task after old images were
   removed, at most once an hour.

**Speed tests:** `fleet perf` builds both commits with one builder, compares the
base with itself, then boots base and commit in turn on a machine that does
nothing else. Each metric is PASS (at most 2 % slower), FAIL, or INCONCLUSIVE
when the machine was too noisy to tell. To use a Linux machine with KVM for it:
give it the role `perf-host` in `server.toml`, install
`deploy/fleet-perf-host.example.sh` with `deploy/fleet-perf.sudoers.example`,
and add the `[runner.perf]` table shown there to its `worker.toml`. A machine
with `receives_images = false` must be a builder too; one with `true` is sent
what a builder made. `speed_first = true` keeps other tests away from it while
another machine can take them. Its `artifact_cache_gb`
must hold two image sets: they stay there until the test has run. When a
`start` command fails, the test ends at once and says so. Tests for one machine
run one after the other. Work that waited while one ran goes in between, once;
the merge queue goes first for up to 30 minutes; nothing else starts there while
a speed test waits, and lane runs use another machine if one is free.

When something is slower, the same test finds out whether the code is slower or
only lies elsewhere: a change moves functions it did not touch, and that alone
can cost some percent. The builder links the base's code at the addresses of the
commit's kernel, and the commit is measured against that too. What is not slower
then passes, and the report gives the reason. This needs `placement_script` in
the `[runner]` table of the builders: a script in the repository, called with
the architecture, the kernels of the base and of the commit, and a checkout of
the base to change. Without it the first verdict stands and says so.
`artifact_cache_gb` should then hold three image sets.

Before a worker removes a task's work directory it sends the evidence of failed
commands (serial log, state of the guest, output; no images) to the server.
`[disk] evidence_gb` limits it, the oldest goes first. It can hold private data
such as addresses, so treat it like the logs. Work directories of jobs started
with `--keep` stay for `keep_hours` (72) of `worker.toml`.

Workers authenticate with their certificate (mutual TLS). The web page and the
API are plain HTTP: reading needs no login, changes need a token. Keep both on
a network you trust.

## Layout

| Crate | Purpose |
|---|---|
| `fleet-server` | API, job engine, image and log store, merge queue |
| `fleet-worker` | Runs on each machine: builds, tests, health checks |
| `fleet-cli` | The `fleet` command |
| `fleet-web` | The web pages |
| `fleet-sched`, `fleet-queue` | Scheduling and merge-queue rules, without I/O |
| `fleet-delta` | Block-level image differences |
| `fleet-perf` | Numbers of speed tests: reading them, statistics, the gate |
| `fleet-proto` | Types shared by all of them |
| `fleet-sim` | Simulates the fleet against the scheduler and the merge queue |

`cargo test --workspace` runs everything; no machine or QEMU is needed.

## Status

New. It has run on one five-machine fleet since December 2026, with its merge
queue in charge of `main`. It is shaped around LeandrOS and its test runner:
expect to change the worker's task code to use it for something else.

## License

GPL-3.0-only. See [LICENSE](LICENSE).

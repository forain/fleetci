# Operating FleetCI

For the person who runs the server and the machines. What each setting means is in
[configuration.md](configuration.md). Names such as `builder1` are examples.

- [Parts and files](#parts-and-files)
- [Install the server](#install-the-server)
- [Install a worker, or add a machine](#install-a-worker-or-add-a-machine)
- [Take a machine out of service](#take-a-machine-out-of-service)
- [Update without interrupting work](#update-without-interrupting-work)
- [Merge queue](#merge-queue)
- [Speed tests](#speed-tests)
- [Backup and recovery](#backup-and-recovery)
- [Read a failure](#read-a-failure)
- [Alerts](#alerts)

## Parts and files

| Program | Runs | Config (`~/.config/leandros-fleet/`) |
|---|---|---|
| `fleet-server` | once | `server.toml`, `ca/` |
| `fleet-worker` | on every machine, the server's too | `worker.toml`, its certificate and key |
| `fleet` | wherever you type | `cli.toml` (`url`, `token`), or `FLEET_URL` and `FLEET_TOKEN` |

`$XDG_CONFIG_HOME` is honoured for the server and for `fleet`. The configs hold paths, addresses
and tokens: keep them out of every repository.

Workers connect to the server (port 7443, mutual TLS) and need no open port. The API and the web
pages are plain HTTP (port 7080): reading needs no login, changes need a token. Bind both to the
address of a network you trust, never to `0.0.0.0`.

The server's state directory (`state_dir`, by default the directory of `db_path`) holds:

| Path | What | Lost without it |
|---|---|---|
| `fleet.db`, `-wal`, `-shm` | jobs, results, the merge queue, run times, events | everything below "Backup" |
| `queue.log` | the merge queue's log, for people | history to read |
| `logs/`, `evidence/` | task logs; files of failed commands | explanations of old failures |
| `artifacts/` | image sets for machines that receive them | nothing: they are built again |
| `fleet.reserve` | room given up when the disk is full | nothing |

## Install the server

1. Take the binaries from the releases page or run `cargo build --release`.
2. Copy `deploy/server.example.toml` to `~/.config/leandros-fleet/server.toml` and edit it: the
   two bind addresses, `db_path`, `[tls]`, one `[[tokens]]` entry per person or tool (at least 16
   characters, `head -c 32 /dev/urandom | base64`), and the `[[machines]]`. Leave
   `queue.mode = "off"` for now.
3. Certificates:

   ```sh
   fleet-server ca init                                # the private CA, valid for 10 years
   fleet-server ca issue-server fleet.example 192.0.2.10   # every name or address workers dial
   fleet-server ca issue builder1                      # once per machine
   ```

   They are written to `~/.config/leandros-fleet/ca/issued` and are valid for 825 days (`--days`).
   Note the date: a worker whose certificate has run out cannot connect. `--force` replaces one.
   `ca.key` signs new machines: it stays on the server.
4. `fleet-server check-config` reads the file, refuses unknown keys, and says what is wrong.
5. Install `deploy/fleet-server.service` as a systemd user unit (its header has the commands,
   `loginctl enable-linger` included) and look at `http://<api_bind>/` or `fleet status`.

The configuration is read at the start only. To change it: edit, `check-config`, restart the
server. A restart loses nothing; see [Update](#update-without-interrupting-work).

### The web UI as an app on a phone

The web UI is an installable app: its own icon and window, shortcuts to jobs, tests and events, and
a page that says so when the server can't be reached. It always shows the server's present state;
nothing is kept on the phone. Installing is optional, the pages are the same in a browser tab.

Chrome installs an app only from an HTTPS address with a certificate the phone trusts (or from
`localhost`); from a plain `http://` address it makes a bookmark. The server speaks HTTP, so put
something in front of it that has a certificate and passes event streams on without buffering.

**Ask for a login there.** Changes need a token, but reading does not: whoever can open the page sees
every job, log, machine name and branch description. Never publish it on the internet without one.

- **Cloudflare Tunnel:** first create an Access application for the host name that allows only your own
  mail address, then add the host name to the tunnel with the service `http://<server>:7080`.
- **Tailscale**, on the server and the phone: `tailscale serve --bg 7080`, reachable only from the
  tailnet. HTTPS certificates must be enabled once in the admin console (DNS page).

Either way the host name appears in the public certificate log.

On the phone, open that address in Chrome, then: menu, *Add to home screen*, *Install*.

## Install a worker, or add a machine

What the machine needs:

- **To test:** QEMU, Python 3 (`harness_interpreter`), and KVM or HVF for the architecture. Without
  them guests are emulated: it works, several times slower.
- **To build:** also git, a Rust toolchain on the `PATH` *of the service*, and whatever the build
  script of the project needs. A worker that finds no `cargo` gets no builds.
- **To share blocks between image copies:** XFS with reflink, btrfs or APFS for the work
  directories. On ext4, `deploy/work-volume.fstab.example` makes a volume on a file.

Steps:

1. **Server:** `fleet-server ca issue <name>`. The name is letters, digits, `-` and `_`. It is the
   machine's identity: the same in the certificate, in `server.toml` and in `worker.toml`. It need
   not be the hostname, and it is shown on the web pages.
2. **Server:** add a `[[machines]]` entry (see [roles](configuration.md#machines)). Start small:
   `max_guests = 2`, `max_parallel_builds = 1`. Put every directory that is not FleetCI's into
   `protected_paths`. `check-config`, restart the server.
3. **Machine:** copy the binary, `ca.pem`, `<name>.pem` and `<name>.key` (mode 0600) there, over a
   channel you trust. Never copy `ca.key`.
4. **Machine:** write `worker.toml`:

   ```toml
   name       = "builder1"
   server_url = "wss://fleet.example:7443/worker/v1/connect"
   ca         = "~/.config/leandros-fleet/ca.pem"
   cert       = "~/.config/leandros-fleet/builder1.pem"
   key        = "~/.config/leandros-fleet/builder1.key"
   state_dir  = "~/.local/state/leandros-fleet"
   farm_roots = ["/srv/farm"]

   [runner]                                   # without it the worker runs no builds or tests
   mirror         = "/srv/farm/siblings/leandros"   # a clone only FleetCI uses
   artifact_cache = "/srv/farm/cache"               # below a farm root
   harness        = "<path of runtests.py in the repository>"
   warm_builds    = "/srv/farm/warm"                # builders: start from the last good tree
   ```

5. **Machine:** install the service: `fleet-worker.service` (systemd, user),
   `fleet-worker-system.service` (systemd, no user session) or `org.leandros.fleet-worker.plist`
   (macOS). Keep `KillMode=process` and `AbandonProcessGroup`: they let running tasks survive a
   restart of the worker. launchd and systemd give services a short `PATH`; set it in the unit or
   in `[runner.env]`.
6. Check: `fleet machine <name>` shows it online, with its architecture, its accelerators and the
   reasons why it takes no work, if there are any. Then run something on it alone:
   `fleet run <full-sha> --suite <small suite> --arch <arch> --machine <name>`.
7. Raise `max_guests` while you watch `fleet machine <name> --history 1h`: load, memory and I/O
   pressure should stay below the limits of `[admission]`. Above them nothing starts, whatever
   `max_guests` says.

A machine that may not build but tests (`receives_images = true`) gets its images from the server;
later ones as differences. That needs an online builder of its architecture. Set `transfer_s`, and
`max_parallel_builds = 0`, and leave out the `builder-*` role.

**Changing a machine from building to receiving** needs a restart of the server only: the
worker gets its new policy when it connects again. Nothing has to be cancelled. A speed test that
measures goes on, and one that has both images there uses them; builds that waited for this machine
are cancelled and made by another builder. A placement control that had yet to be built there is
left out, and the result says so.

**A machine mainly for speed tests:** set `speed_first = true` in its `[machines.policy]`.

**Removing one:** drain it, wait until it is empty, stop its worker, delete its `[[machines]]`
entry and restart the server. Its certificate stays valid as such, but a name that is not in
`server.toml` is refused.

## Take a machine out of service

```sh
fleet drain builder1 --reason "new disk"   # nothing new starts; what runs finishes
fleet machine builder1                     # wait until nothing runs
fleet undrain builder1
```

A drain is stored and outlives restarts of the server and of the machine: remember to undo it. A
machine that disappears without a drain is no harm either: after 90 seconds without a heartbeat it is
shown offline, after about 5 minutes its tasks are given to others (that costs a try, never a
verdict), after 30 minutes there is an alert. Stopping only the worker moves nothing: its tasks go on.

Batches need both architectures. With the last tester of one of them drained the merge queue
waits; it does not fail.

## Update without interrupting work

Neither the server nor a worker needs to be idle. Tasks run in processes of their own: a restarted
worker finds them again, and results wait on the worker until the server has them.

1. Read the release notes. Back up the database ([below](#backup-and-recovery)): a new server may
   change its format, and an older server refuses a database that a newer one has opened.
2. Server first. Put the new binary beside the old one and rename it, so that the file in use is
   never written to:

   ```sh
   cp fleet-server ~/.local/bin/fleet-server.new
   ~/.local/bin/fleet-server.new check-config
   cp -p ~/.local/bin/fleet-server ~/.local/bin/fleet-server.old
   mv ~/.local/bin/fleet-server.new ~/.local/bin/fleet-server
   systemctl --user restart fleet-server
   fleet status
   ```

3. Then the workers, one after the other, in the same way. Look at `fleet status` after each: the
   machine is online with the new version, and what ran before still runs.
4. Both speak a numbered protocol. A worker with another number is refused and shown as
   `needs-upgrade`; its tasks go on and are reported once it is updated. Releases with the same
   number work together, so there is no hurry between steps 2 and 3.
5. Update `fleet` where it is used.

**Do not restart a worker during a speed test on it**: the measurement would be of the update too.

**Going back:** the old worker binary can be put back at any time. The old server only together with
the backup from step 1, which loses what happened since.

## Merge queue

`fleet queue add <lane> <full-sha> "message"` queues the branch `<lane_ref_prefix><lane>`. The sha
must be its tip. The message becomes the merge commit's.

**What happens**

1. The first *K* waiting lanes (priority, then age) are merged one after the other onto main, in
   the git directory and in no worktree. A lane that conflicts with main, or whose commits break a rule
   of `[hygiene]`, is taken out and told why. That is no strike.
2. The result is tested as a whole: every suite of `queue.suites` on both architectures, and the
   extra legs of `queue.tuning`. While it runs, the next batch is tested on top of it
   (`queue.depth`).
3. It passes: main is moved to exactly the commit that was tested. **Nothing is pushed.**
4. It fails: the failed commands run on the batch's base, on the same machines (`base_check`). What
   fails there too is main's fault: no lane gets a strike, and the event `queue.base-broken` names
   it. Otherwise the batch is halved and each half is tested, until a lane fails alone. That is a
   strike; after `max_strikes` (2) the lane is removed. New commits need `fleet queue add` again.
   The halves keep their place by priority: a waiting lane above the highest of a half goes first.
   `fleet queue` lists what is left of failed batches and why the present batch was chosen. A lane
   that is removed, or added again, no longer belongs to its half.
5. After 3 clean batches *K* doubles, up to `k_max`; after a failure it falls back to `k_min`.
   `fleet queue batch-size 6` fixes it, `auto` gives it back.

**What never counts as a pass:** a test without a result, an empty plan, one architecture only, a
skip that is not in `tasks.accepted_skips`, a machine's failure. If the machines and not the tests
fail three times in a row (`infra_retry_cap`), the queue pauses with an alert and strikes nobody.

**Rules to work by**

- Do not commit to main by hand while the queue is live. If main moves, everything under test is
  thrown away and tested again on the new main. (`fleet queue pause` first if you must.)
- With `queue.checkout`, the files of that worktree follow main. Local changes are never
  overwritten: main moves, the files stay, and an alert has the command that brings them along.
- A flaky test costs far more here than in a lane: a batch that fails by chance is tested in full
  several times. `fleet flakes` lists the candidates; `fleet flakes --days 14` shows whether it
  gets better: the failed tries per 1000 of every day, by cause and by machine.
- `fleet queue pause --reason TEXT`: running batches finish and merge, no new one starts.

**Turning it on:** run `mode = "shadow"` for some days. Everything is tested, and the event
`queue.shadow-verdict` says what would have been merged. Then set `live`.

**Pushing** is up to you:

```sh
fleet queue push-check <sha>    # attribution, forbidden paths, secrets, binaries, fsck
git push <remote> <sha>:main
fleet queue push-done <sha>     # the next check starts from here
```

## Speed tests

`fleet perf <base> <commit> --arch <arch> -- <guest command>` answers "is it more than 2 % slower?"
(`perf.limit`). The command prints its numbers; the formats known are in `fleet perf --help`, others
are named with `--lines`.

`--base-cmdline` and `--commit-cmdline` give each side its own extra kernel command line. With
different ones, base and commit may be the same sha: then one build is measured twice, an option
against its absence (`fleet perf <sha> <sha> --base-cmdline 'opt=off' --cmdline 'opt=on' ...`;
`--cmdline` is short for `--commit-cmdline`). There is no placement control for it: the images are
the same. The result, the job's note and its page name the options of both sides. Only a worker that
knows them measures such a test.

One machine builds both commits. The measuring machine is emptied, the base is booted against itself
(the control), then base and commit in turn, 15 pairs by default. Per number:

| Result | Meaning |
|---|---|
| PASS | the median is at most the limit slower, and the noise leaves no room for twice the limit |
| FAIL | the median is slower by more than the limit, and certainly slower at all |
| INCONCLUSIVE | the base differs from itself by more than the limit, or too much noise: no answer |

`fleet result` exits with 0, 1 or 3. Setting up a measuring machine: role `perf-host`,
`deploy/fleet-perf-host.example.sh` and its sudoers file (or `fleet-perf-ask.*` where the worker may
not use sudo), and `[runner.perf]`. It needs KVM, mains power, and room in the cache for two image
sets.

While a machine is emptied and measured it does nothing else, so:

- Give the role to a machine the queue can spare; to two of an architecture if you have them.
- Measure what a change can have made slower, not everything, with a command that takes seconds.
- INCONCLUSIVE again and again is the machine (heat, a running desktop session) or the command (too
  short). More `--pairs` helps against noise, not against drift.

## Tests that no batch runs

The merge queue runs only some suites, so that a merge does not take hours. With
`main_tests.every_hours` the others are run on main by themselves:

- FleetCI asks the harness for all its suites and runs those with a test that no batch runs, the
  longest untested first.
- They use machines with nothing else to do and give them back at once. A suite that has waited
  twice as long as it should also runs beside other work, one at a time.
- Suites that need something special get it from `[[main_tests.options]]`: a kernel configuration, a
  switch of the harness, only machines that have a GPU. `leave_out` names what cannot run here.
- A single suite can run every night with nothing else scheduled: leave `main_tests.every_hours` at 0
  and give the suite an `every_hours` of its own. A test that takes long needs a `limit_s` as well, and
  one with a large guest a `mem_mb`.
- A failure counts against main if the suite has passed on that machine before, or if it fails on two
  machines. Then there is an alert. Lanes and the queue are not touched.
- The alert goes when every test of the suite has passed again, in whatever job, or when the suite is
  left out. Until then the suite is run eight times as often once main has moved, and at once when its
  options change.

The page Tests and `fleet tests` show every test with the time since it last passed on main;
`fleet tests --older 7` shows what needs a look. Tests that have not passed for `alert_days` raise an
alert.

## Backup and recovery

**Going back to an older version**: while the queue looks for the lane at fault in a failed batch, a
server older than 0.2.24 cannot read the queue's state and says so. Pause the queue and let the search
end first, or go forward again. An older server also refuses settings it does not know: take
`[main_tests]`, `tasks.quick_checks` and `perf.drop_superseded` out of `server.toml` before.

**Going forward from a version with the farm scripts' locks**: the settings `[legacy_locks]` of
`server.toml` and `lock3*` of `[runner]` in `worker.toml` are gone, and a file that still has them is
refused. Take them out before the update.

**Switching on what is new**: update the server, then all workers, then set `tasks.quick_checks` and
`main_tests.every_hours`. An older worker ignores both.

**Coming from 0.2.23**: look for a batch in testing whose job has already finished. The update does not
free it; remove one of its lanes and add it again.

Back up the database, `server.toml` and `ca/`. The database can be copied while the server runs, but
never with `cp`: part of it is in `fleet.db-wal`.

```sh
sqlite3 "file:$STATE/fleet.db?mode=ro" "VACUUM INTO '$BACKUP/fleet-$(date +%F).db'"
sqlite3 "$BACKUP/fleet-$(date +%F).db" "PRAGMA integrity_check"      # ok
```

`$BACKUP` is on another disk. The copy of `ca/` can admit machines and the config holds tokens:
encrypt them, or keep them where nobody else reads.

**Restore:** stop the server; move `fleet.db`, `fleet.db-wal` and `fleet.db-shm` away *together*;
put the copy at `db_path`; start. Then:

- Workers are told to stop tasks the restored database does not want from them.
- The merge queue is as old as the copy. Before it runs, compare `fleet queue` with
  `git log main`: `fleet queue pause`, remove and add lanes as needed, `fleet queue resume`.
- Lane runs since then are gone: start them again.

**Without a backup:** start with an empty database. The machines come back by themselves from
`server.toml`. Run times are learned again; for a day estimates are poor. Queue the lanes again.

**The disk is full:** the server gives up `fleet.reserve` to go on, takes no uploads below
`disk.stop_gb` and raises `alert.server-disk`. Make room (old `logs/`, a lower `evidence_gb`), and
it continues.

**A machine is lost:** nothing to do for its tasks. A new one gets a new certificate
(`ca issue <name> --force`).

**The CA key is lost or known to others:** `ca init` in a new directory (`--ca-dir`), new
certificates for the server and all machines, and `[tls]` changed to them. All workers are offline
until they have theirs.

## Read a failure

`fleet wait <job>` returns when the job has ended, however long it was queued: 0 passed, 1 failed,
3 no verdict. `--timeout 30m` makes it give up with 3 while the job goes on.

```sh
fleet result j-000123        # the verdict and one row per command
fleet job j-000123           # legs, tasks, machines, and what a waiting job waits for
fleet logs j-000123 --task j-000123.t4
fleet evidence j-000123.t4 --out /tmp/e    # serial log, state of the guest, output
```

Of a test that passes only a summary line is kept. To read what it printed, a table of measurements for
example, start the run with `--keep-output`: then `fleet evidence <job> --out DIR` has the
`full-output.txt` of every command (the last 8 MB, compressed). Such a run takes nothing over from
earlier jobs, and `[disk] evidence_gb` limits it together with the evidence of failures.

First the **verdict**:

| Verdict | Exit | Whose fault | What to do |
|---|---|---|---|
| `pass` | 0 | | |
| `fail` | 1 | the commit's, or a flaky test's | read on |
| `infra-error` | 3 | the machines' or the harness's | see the job's note; `fleet retry <job>` |
| `inconclusive` | 3 | a noisy measuring machine | measure again |
| `cancelled` | 3 | somebody, or a batch that was thrown away | the note says who and why |

Then the **row of the command**:

- *Failed here, passed there* (flaky-ok): the re-run passed. Up to 2 re-runs, the later ones on
  another machine. It passes and is counted: `fleet flakes`. At 6 within a week the event
  `flake.chronic` is written.
- *Never retried:* the harness of the tested commit can name commands in `NO_RETRY` (a Python pattern
  in `runtests.py`), such as tests that count the lost bytes of a race. One failed attempt of such a
  command is the verdict: no re-run, no flaky-ok, no entry in `fleet flakes`, and in the queue a
  failure like any other. The plan step reads the pattern from the tree and its log lists the
  commands; there is no setting for it, and a commit without the pattern is tested as before. Only
  what the machine did is repeated: the guest never came up, the machine was lost, QEMU crashed.
  Whether main fails too is asked with the usual tries.
- *Ran into its time limit:* the worker stopped the command, or its whole task, when the time was
  over. It gets one more try, by itself and on another machine if there is one, because the machine
  may have stalled; this holds for `NO_RETRY` commands too. After the second time it has failed, and
  the job's note names the limit and the machines. If it passes, it is flaky-ok. A test that needs
  more time gets it in the harness's `HOST_TIMEOUTS` or `GUEST_TIMEOUTS`.
- *Host stall:* the detail says `host stall: …` when the disk of the machine completed nothing for
  `host_stall_s` (worker.toml), or the machine itself stood still, while the command ran. The first
  re-run is then on another machine. It is still a failed try: it counts, it is listed, and a kernel
  that reports a held lock has failed like with any other cause.
- *Failed on one kind of machine only:* a timing assumption, or the machine. `fleet flakes` has the
  numbers per machine. If a test cannot work somewhere, a `[[skip]]` with a reason keeps it off that
  machine; it still runs on the others.
- *Timeout:* the limit is 3 times its usual run time plus 15 minutes. The serial log shows whether
  the guest hung.
- *`QEMU died under its test`* in the log: the guest did not fail, its QEMU crashed. *Crashed in its
  cleanup* says that the test was over: harmless.
- *Taken over:* not run here. It passed in the job named there, with the same images and test
  files. `--fresh` runs it anyway.
- *Failed outside the plan:* a check of the harness itself failed, not a test.

Is it the commit? `fleet compare <job> --against main` runs the failed commands on main. `fleet retry <job>
--only-bad` runs only them again.

**Nothing happens?** `fleet job <job>` names the reason for each waiting task, `fleet flow` what holds
up everything. Usual ones: the lane has its two runs open already (`lanes.max_open_jobs`); a test
that runs alone waits for a machine to empty; a build comes first; the only machine with a role is
offline or drained.

## Alerts

On the start page, in `fleet status` and in `fleet events --type alert`.

| Alert | Meaning | Do |
|---|---|---|
| `alert.machine-offline` | silent for 30 minutes | look at the machine and its worker's log |
| `alert.machine-unhealthy` | its worker reports a fault, such as stuck processes | the detail names it; often a reboot |
| `alert.builder` | a build failed because of the machine; it builds nothing for an hour | read the build's log |
| `alert.warm-copy` | the machine cannot copy trees by sharing blocks | file system of `warm_builds` |
| `alert.warm-build` | a warm and a cold build of main differ | an undeclared input of the build, or a value for `warm_check_mask` |
| `alert.leg-waits` | no machine can do a part of a job | a role, a check or a board is missing or offline |
| `alert.queue` | the queue paused itself | read the reason, repair, `fleet queue resume` |
| `alert.queue-stands` | no progress for half an hour | `fleet flow` |
| `alert.queue-checkout` | main moved, the files of the checkout did not | run the command in the alert |
| `alert.server-disk` | the server's disk fills up | make room |
| `alert.main-test` | a suite outside the queue's run fails on main | the job named there |
| `alert.main-tests-stale` | tests that have not passed on main for `alert_days` | `fleet tests --older 7` |
| `alert.never-passes` | in two jobs or more a test failed at every try on all machines of a class, and passed elsewhere at the same commits: not a flaky test | install what it needs there, or a `[[skip]]` for that machine |

# Configuration reference

Every setting with its default. A test (`crates/fleet-server/tests/docs.rs`,
`crates/fleet-worker/tests/docs.rs`) fails when a setting is missing here. How to use them is in
[operating.md](operating.md); [`deploy/server.example.toml`](../deploy/server.example.toml) is a
file to start from.

Unknown keys are refused, with three exceptions where a typing error goes unnoticed:
`[queue.tuning]`, `[machines.policy]` and `[scrub]`. Changes take effect at a restart. `_s` is seconds,
`_mb` and `_gb` are binary megabytes and gigabytes.

## server.toml

### Top level

These come before the first `[table]`.

| Key | Default | |
|---|---|---|
| `api_bind` | `127.0.0.1:7080` | API and web pages, plain HTTP |
| `worker_bind` | `127.0.0.1:7443` | workers, mutual TLS |
| `worker_bind_extra` | `[]` | more addresses for workers; one that is not there yet is retried |
| `db_path` | required | the database file |
| `state_dir` | directory of `db_path` | logs, evidence, artifacts, `queue.log` |
| `source_git_dir` | `queue.git_dir` | where workers get commits from; only read |

### `[tls]`

`ca_cert`, `server_cert`, `server_key`: files made by `fleet-server ca`. All required, unless the
server runs with `--insecure-workers` on a loopback address (development).

### `[[tokens]]`

`user` is the name in the audit log, `token` a secret of at least 16 characters. Two users cannot
share one.

### `[[machines]]`
<a id="machines"></a>

| Key | Default | |
|---|---|---|
| `name` | required | the CN of its certificate |
| `arch` | required | `x86_64` or `aarch64` |
| `tags` | `[]` | its roles, below |
| `class` | `name` | machines of one class share run times, skips and re-runs |
| `transfer_s` | unset | measured seconds to send it an image set |

| Role | The machine |
|---|---|
| `builder-x86`, `builder-a64` | builds images of that architecture |
| `tester-x86`, `tester-a64` | tests them |
| `overflow-builder-a64` | builds only when the regular builders are busy and it would be done sooner; needs `build_tree` and `build_seeds` or a history |
| `perf-host` | measures speed; needs `[runner.perf]` |
| `device-laptop`, `device-pi` | is itself a device under test |

`[machines.policy]`, below each machine:

| Key | Default | |
|---|---|---|
| `receives_images` | required | may be sent images instead of building them |
| `max_guests` | required | test guests at once |
| `max_parallel_builds` | required | builds at once; 0 for a machine that does not build |
| `reserved_cpus` | 0 | left to whoever else uses the machine |
| `disk_floor_gb` | required | nothing starts that would leave less |
| `disk_headroom_mb` | 0 | set by the server from `[tasks]`; leave it out |
| `farm_roots` | required | absolute paths; the worker writes only below these |
| `protected_paths` | `[]` | never written to, also below a farm root |
| `never_reboot` | `false` | |
| `speed_first` | `false` | kept for speed tests: an ordinary test shard comes here only when no other online machine can take it (or none had room for 10 minutes). Speed tests, device tests, the merge queue and `--machine` runs are not affected |

### `[admission]`

When a machine takes work, and how work is cut and timed.

| Key | Default | |
|---|---|---|
| `mem_reserve_fraction`, `mem_reserve_min_mb` | 0.15, 4096 | memory kept free: the larger one |
| `psi_mem_some_avg10_max` | 10.0 | nothing starts above this memory pressure, percent |
| `psi_io_full_avg10_max` | 5.0 | ... this I/O pressure |
| `load_per_cpu_max` | 1.5 | ... this load per CPU |
| `system_disk_min_mb` | 5120 | ... or with less room on `/` or for temporary files (a tenth of a small disk is enough) |
| `snapshot_max_age_s` | 90 | ... or without news from the machine for this long |
| `shard_target_s` | 720 | length of a test shard |
| `boot_overhead_s` | 60 | estimate for one more boot |
| `history_window` | 7 | an estimate is the median of so many runs |
| `default_command_s`, `default_task_s`, `default_build_s`, `default_transfer_s` | 60, 300, 450, 60 | estimates without a history |
| `speed_ewma_alpha` | 0.2 | weight of a new run in a machine's speed |
| `min_remaining_s` | 30 | a running task is taken to need at least this much longer |
| `timeout_factor`, `timeout_slack_s` | 3.0, 900 | time limit of a command: factor x estimate + slack |
| `infra_max_per_host`, `infra_max_total` | 2, 3 | tries of a task that ends because of a machine |
| `flaky_max_reruns` | 2 | re-runs of a failed command; none for those in the harness's `NO_RETRY` |
| `max_replans` | 3 | times a command without a result is planned again; one that ran into its time limit gets one more try, by itself |
| `flaky_fallback_class_aarch64`, `flaky_fallback_class_x86_64` | `"mac"`, `"desktop"` | class for a re-run when the first class has no free machine |
| `avoid_wait_s` | 300 | a shard without a result on a machine waits this long, or its own length, for another |
| `backfill_tolerance` | 1.0 | a free machine takes a task if it is done there at most this many times later than on the best one |
| `backfill_max_slowdown` | unset | older name of the same; wins when set |
| `overflow_limit_factor` | 3.0 | an overflow build is taken back after this many times its estimate |
| `build_seeds` | `[]` | `{machine, kind, seconds}`; kind `warm`, `large` or `cold`: known build times |

Tests that run alone (`tasks.exclusive_commands`) need an empty machine:

| Key | Default | |
|---|---|---|
| `quiet_drain_max_s` | 900 | a machine is emptied only if that takes no longer |
| `quiet_pause_s` | 1800 | ... and not again within this time |
| `quiet_patience_s` | 3600 | ... unless the job is older than this |
| `quiet_queue_first` | `true` | for the merge queue a machine is emptied at once |
| `quiet_preempt_after_s` | 180 | a batch that waits only for this has lane work stopped after so long; -1: never |
| `quiet_preempt_build_left_s` | 300 | ... but no build that is done this soon |
| `emulated_gives_way` | `false` | lane shards with emulated guests are stopped for shorter tests that run alone, and those are emulated themselves only when no machine with acceleration comes free within `quiet_patience_s` |
| `drain_takes_builds` | `true` | work that ends before the machine is empty may still start |

Lanes and the merge queue:

| Key | Default | |
|---|---|---|
| `queue_share` | 1.0 | share of a machine's guests for which the queue may have lane shards stopped; 0: never |
| `queue_stop_after_s` | 60 | ... once a task of a batch has waited so long |
| `lane_extras` | `true` | shards over `lanes.max_running_shards` may use a machine nobody wants |
| `waiting_adds_up` | `false` | the rule before 0.2.7, for the simulator only |

Stopped lane work is queued again and loses no try.

### `[tasks]`

| Key | Default | |
|---|---|---|
| `default_suites` | `[]` | suites of a job that names none |
| `quick_checks` | `[]` | scripts of the repository that need nothing built (one without the execute bit is started by its `#!` line); the plan step runs them and refuses a commit that fails one. They must not call git: each lane is looked at in a plain copy of the files. In a queue batch the lanes that fail one alone get their strike without a search |
| `guest_test_paths` | `[]` | directories with the tests that run in the guest and their harness: such a result is taken over when the images and these are the same. Without it only results of the same whole tree are |
| `new_commands_alone` | 12 | in a lane run up to so many new or changed guest tests get a boot of their own; 0: none |
| `exclusive_commands` | `[]` | commands or suites that run while nothing else runs on the machine |
| `accepted_skips` | `[]` | `{command, arch, reason, whole_arch}`: may skip itself without spoiling the pass |
| `shard_cpus`, `shard_mem_mb`, `shard_disk_mb` | 2, 2048, 4096 | what a test shard takes |
| `build_cpus`, `build_mem_mb`, `build_disk_mb` | 2, 4096, 20480 | a build |
| `check_cpus`, `check_mem_mb`, `check_disk_mb` | 2, 4096, 4096 | a compile check |
| `fetch_disk_mb`, `fetch_delta_disk_mb` | 7168, 2048 | receiving the first image set, and later ones |
| `plan_timeout_s`, `build_timeout_s`, `check_timeout_s`, `fetch_timeout_s` | 900, 7200, 1800, 3600 | |
| `suite_timeout_s` | 3600 | no command gets more, unless the harness declares it |
| `shard_timeout_max_s` | 14400 | nor a shard; declared limits come on top |

The harness of the tested commit can declare time limits in seconds: `HOST_TIMEOUTS` by the script of a
`host:` command, `GUEST_TIMEOUTS` by a part of a guest command's name. The plan step reads both. A
command never gets less than its declared limit (three times that where the guest is emulated), and its
task gets that plus the time for a boot.

`shard_mem_mb` times `max_guests` has to fit into the memory of a machine, less the reserve; if it
does not, `max_guests` is never reached.

### `[[skip]]`

`command`, `reason`, and one of `class`, `machine` and `only_on`. With `class` or `machine` the
command is never placed there. With `only_on` (a list of machines) it is placed on those alone; use it
for a test that needs hardware few machines have, such as a QEMU with a host GPU, so that a machine
added later does not get it by default. The command still has to pass where it may run, or the leg has
no pass. `only_on` holds for both architectures; at least one of its machines has to have a tester tag,
and several entries for one command need a machine in common. The tests of main keep to it as well: a
suite goes to the machines that may run the most of its commands, and to none that may run none.

### `[lanes]`

| Key | Default | |
|---|---|---|
| `max_open_jobs` | 2 | runs of a lane worked on at once; others wait; 0: no limit |
| `max_running_shards` | 8 | shards of a lane at once; 0: no limit |
| `refuse_full_runs` | `true` | a run of everything has to say `--full` |
| `share_results` | `true` | passed tests of the same images and test files are taken over |

### `[queue]`

| Key | Default | |
|---|---|---|
| `mode` | `"off"` | `off`, `shadow` or `live` |
| `git_dir` | unset | required for `shadow` and `live`: a bare mirror or a `.git` |
| `checkout` | unset | absolute path of a worktree whose files follow main |
| `main_ref`, `lane_ref_prefix` | `refs/heads/main`, `refs/heads/lane/` | |
| `committer_name`, `committer_email` | `FleetCI merge queue`, `fleet-queue@localhost` | of the merge commits |
| `suites` | `[]` | of a batch; empty: `tasks.default_suites` |
| `depth` | 2 | batches tested at once, each on top of the one before |
| `push_base_ref` | unset | what `push-check` compares with before the first `push-done` |
| `base_check` | `true` | run failed commands on the base before a batch counts as failed |
| `base_check_timeout_s` | 2700 | no answer by then: the failures count |
| `merge_base_broken` | `false` | merge although main fails too, without a pass elsewhere |
| `rpi5_nightly_hours` | 0 | build the full board image of main this often when idle; 0: never |
| `warm_check_hours` | 0 | compare a warm and a cold build of main this often when idle; 0: never |

`[queue.tuning]`:

| Key | Default | |
|---|---|---|
| `search_culprit` | `false` | after a failed batch, run only the failed commands on parts of it until the lane at fault is found, in place of halving the batch |
| `k_min`, `k_max` | 2, 40 | batch size at the start and after a failure, and the largest |
| `clean_batches_to_grow` | 3 | so many passes in a row, then the size grows |
| `growth` | `"double"` | how it grows |
| `max_strikes` | 2 | failures alone before a lane is removed |
| `infra_retry_cap` | 3 | machine failures in a row before the queue pauses |
| `speculate_during_bisect` | `false` | test the next group already while halves are tested |
| `always_legs` | `[]` | extra legs of every batch, such as `rpi5-check` |
| `leg_rules` | built in | `{leg, globs}`: extra legs of a batch that touches these paths; a list replaces the built-in one |

Legs are `kvmgate`, `rpi5-build` and `<check>-check`. A leg nobody can run makes batches wait, so
configure a worker for it first.

### `[hygiene]`

What a lane or a push may not contain. Without the table built-in patterns are used; a list replaces
the built-in list.

`attribution_patterns` (author, committer and message), `forbidden_paths` (globs),
`secret_patterns` (`{name, regex}`, added lines; a finding shows the name, not the text), `fsck`
(`true`: check the objects before a push), `fsck_full` (`false`: their contents too).

### `[perf]`

`limit` (0.02: may be 2 % slower), `max_s` (10800: a measurement ends after this), `drain_max_s`
(2700: a machine that cannot be emptied in this time goes back to other work for half an hour),
`drop_superseded` (`false`: whether a waiting speed test goes when its lane has moved on to a commit
on top of it), `placement_control` (`true`: when something is slower, find out whether its code only
lies elsewhere; needs `placement_script` on the builders).

### `[main_tests]`

The scheduled run of main's tests that no batch of the merge queue runs.

| Setting | Default | Meaning |
|---|---|---|
| `every_hours` | 0 | each such suite is run this often; 0: only those whose options have an `every_hours`. Until twice this time has gone by it gets only a machine nobody else wants; after that it runs beside other work, one suite at a time. For a suite that never ran the time counts from when the server first saw it |
| `alert_days` | 7 | an alert for tests that have not passed on main for so long; 0 is off |
| `offers` | `{}` | what a suite may need, and the machines that have it: `{ gpu = ["host-a"] }` |

`[[main_tests.options]]` says how some suites are run: `suites` (the names), `arches` (empty: both),
`kcfg` (as `fleet run --kcfg`), `env` (environment of the harness), `needs` (names from `offers`),
`leave_out` (a reason; the suite is listed but not run), `every_hours` (in place of the general one:
24 for a suite that is to run every night), `limit_s` (a command of it may take at least this long;
without it the first run of an unknown test ends after 1080 s), `mem_mb` (memory a shard with such a
suite needs, when that is more than `tasks.shard_mem_mb`: its guest is a large one). `mem_mb` also
holds for a lane's run of the suite and for one that is left out here. Such a shard starts only where
that much is free beside the machine's reserve; the scheduled run is not planned on a machine that
has less in all.

### `[artifacts]`

`dir` (`<state_dir>/artifacts`), `keep_main_keys` (5 image sets of main per architecture),
`keep_recent` (2 newest of any commit: the base of transfers that send only differences).

### `[disk]`

The server's own disks: `warn_gb` (10: alert), `stop_gb` (5: no uploads), `reserve_mb` (64: given
up when the disk is full), `evidence_gb` (2: files of failed commands, the oldest go first; 0:
none).

### `[scrub]`

Applied to logs on every worker: `drop_line` (regexes; the line is left out) and `mask`
(`{name, regex}`; the match is replaced).

## worker.toml

| Key | Default | |
|---|---|---|
| `name` | required | as in the certificate |
| `server_url` | required | `wss://<server>:7443/worker/v1/connect` |
| `ca`, `cert`, `key` | | the TLS files, all three |
| `state_dir` | required | |
| `farm_roots`, `disk_floor_gb` | `[]`, 20 | until the server has sent its policy |
| `is_pi`, `is_laptop` | `false` | read the Pi's throttling, or the laptop's battery |
| `systemd_scope` | `"auto"` | tasks in scopes of the user manager; `never`: process groups only |
| `kill_grace_s` | 10 | between TERM and KILL |
| `keep_hours` | 72 | work directories of `--keep` jobs |
| `core_dumps` | `false` | |
| `build_cpu_weight` | unset | 1 to 100: share of the CPU of builds and compile checks while all CPUs are busy; a test task has 100. With scopes it is their `CPUWeight`, otherwise a nice value of about that share. A `nice` in the `wrapper` has no effect between scopes. Containers a build starts may have a scope of their own, which this does not reach |
| `trim_command`, `trim_timeout_s` | `[]`, 300 | gives room of a work volume back to the disk |

### `[vm]`

For a machine whose disk is an SD card or a USB stick. There Linux lets so much data wait in memory
that writing it stalls everything for up to half a minute. Each key sets the kernel setting of the
same name when the worker starts; an absent one is not touched.

| Key | Sets | |
|---|---|---|
| `dirty_background_bytes` | `vm.dirty_background_bytes` | the kernel starts to write in the background, e.g. 16777216. Less than `dirty_bytes` |
| `dirty_bytes` | `vm.dirty_bytes` | programs that write have to wait, e.g. 67108864 |
| `dirty_expire_centisecs` | `vm.dirty_expire_centisecs` | data of this age is written in any case, e.g. 500 |

They hold for the whole machine and stay until it restarts, also after the worker has stopped. The
two byte limits replace the kernel's `vm.dirty_background_ratio` and `vm.dirty_ratio`. Only root
can set them. A worker that is not root, as with all units in `deploy/`, or not on Linux, logs one
warning and goes on; put the same settings into `/etc/sysctl.d/` there, and the table is not needed.

### `[runner]`

Without this table the worker runs no builds and no tests.

| Key | Default | |
|---|---|---|
| `mirror` | required | a clone only FleetCI uses |
| `mirror_remote` | unset | a remote of it to fetch from; else commits come from the server |
| `siblings_dir` | parent of `mirror` | other checkouts the build needs |
| `artifact_cache` | required | image sets, below a farm root |
| `artifact_cache_gb` | 60 | |
| `artifact_cache_lowdisk_gb` | half of it | while the disk lacks room |
| `harness` | required | the test runner, a path in the repository |
| `harness_interpreter` | `"python3"` | |
| `default_suites` | `["regress"]` | of a plan without suites |
| `cargo_commands` | `[]` | tests (part of the name) that need a Rust toolchain on the machine |
| `boot_timeout_s` | 900 | added to a command's limit: a boot may come first |
| `host_stall_s` | 0 | a test that fails while the disk of this machine completed nothing for so many seconds, or the machine stood still, gets the reason `host stall` and is repeated on another machine at once. It stays a failed try. The disk is only watched on Linux. 0: off |
| `kernel_banner_regex` | unset | one group: the build tag in the serial log, checked against the images |
| `env` | `{}` | environment of builds and tests |
| `wrapper` | `[]` | a program that prepares the tree and starts the command. Its first argument is the step: `build`, `placement`, `test` or `check`. Exit 70 is a machine failure |
| `artifact_store_url` | the server | |

Builds:

| Key | Default | |
|---|---|---|
| `build_script` | `"scripts/build-all.sh"` | |
| `build_jobs` | 6 | |
| `warm_builds` | unset | directory below a farm root: builds start from a copy of the last good tree |
| `warm_places`, `warm_wait_s` | 1, 240 | builds side by side there per architecture, and how long one waits |
| `warm_check_ignore`, `warm_check_mask` | `[]` | files, or values in files, that differ between any two builds |
| `warm_check_keep` | `[]` | files of the tree (`{arch}` is replaced) of which both builds' copies are kept, in `<warm_builds>/differ/<sha>/`, when they differ |
| `build_tree` | unset | one tree kept between builds, for slow machines |
| `artifact_files` | LeandrOS' images | what an image set is; `{arch}` is replaced, `?` marks what may be absent |
| `strict_files`, `strict_marker`, `kernel_file` | LeandrOS' | checks of a finished image |
| `placement_script` | unset | a script in the repository that links the base's code at the addresses of another commit's kernel, for speed tests; needs `kernel_file` |
| `placement_max_s` | 600 | how long that script may take |
| `built_tree_files` | `[]` | other outputs that tests need |
| `boards` | `{}` | `[runner.boards.<name>]`: board images; an empty table is enough for `rpi5` |
| `checks` | `{}` | `[runner.checks.<name>]`: compile checks; `tree` is required |

What identifies a build. **All builders must agree on these**, or the same commit gets two keys:

| Key | Default | |
|---|---|---|
| `key_never_inputs` | tests and docs | top-level directories that never reach an image |
| `toolchain_lock` | `"ports/alpine/toolchain.lock"` | |
| `sibling_list`, `sibling_floor` | unset, built in | other checkouts that count |
| `build_env_file`, `base_image` | unset, `{}` | files that count when set |

### `[runner.perf]`

`start` and `stop` (commands that set the machine up for measuring and undo it; `{limit}` is the
time after which it should undo itself), `settle_s` (600: it may cool down for so long),
`boot_limit_s` (900: one boot with its command).

## cli.toml

`url` (`http://127.0.0.1:7080`) and `token` (only for commands that change something). `FLEET_URL`,
`FLEET_TOKEN` and `--url` win over the file.

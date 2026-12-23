#!/bin/sh
# Settings of a machine that measures speed (`fleet perf`): a fixed clock and
# no sleep. Runs as root; works on Intel (intel_pstate) and on a Raspberry Pi.
#
#   install -o root -g root -m 755 fleet-perf-host.example.sh /usr/local/sbin/fleet-perf-host
#   visudo -c -f fleet-perf.sudoers.example      # after replacing FARMUSER
#   install -m 440 fleet-perf.sudoers.example /etc/sudoers.d/fleet-perf
#
# and in worker.toml, as a table of its own at the end:
#   [runner.perf]
#   start = ["sudo", "-n", "/usr/local/sbin/fleet-perf-host", "start", "{limit}"]
#   stop  = ["sudo", "-n", "/usr/local/sbin/fleet-perf-host", "stop"]
# The machine also needs the role perf-host in the server's config.
# Under a unit with NoNewPrivileges=yes sudo cannot work: use
# fleet-perf-ask.example.sh and its two units instead of the sudoers file.
#
# `start <seconds>` saves what it changes, and a timer undoes it after that
# time even if nobody asks. `stop` undoes it; doing that twice does no harm.
set -eu
PATH=/usr/sbin:/usr/bin:/sbin:/bin
state=/run/fleet-perf.state
cpu=/sys/devices/system/cpu

put() { # <file> <value>
  [ ! -w "$1" ] || echo "$2" > "$1"
}

stop() {
  if [ -f "$state" ]; then
    while IFS=' ' read -r file value; do
      case $file in "$cpu"/*) put "$file" "$value" ;; esac
    done < "$state"
    rm -f "$state"
  fi
  systemctl stop fleet-perf-awake.service 2>/dev/null || true
  systemctl stop fleet-perf-undo.timer 2>/dev/null || true
}

case ${1:-} in
start)
  limit=${2:-14400}
  case $limit in '' | *[!0-9]*) echo "not a number of seconds: $limit" >&2; exit 2 ;; esac
  [ "$limit" -le 28800 ] || limit=28800
  stop
  # The timer first: from here on it is undone, whatever happens.
  systemd-run --quiet --collect --unit=fleet-perf-undo --on-active="$limit" "$0" stop
  umask 077
  for f in "$cpu"/cpu*/cpufreq/scaling_governor "$cpu"/intel_pstate/no_turbo \
    "$cpu"/intel_pstate/min_perf_pct "$cpu"/cpufreq/boost; do
    [ ! -r "$f" ] || echo "$f $(cat "$f")"
  done > "$state.new"
  mv "$state.new" "$state"
  for f in "$cpu"/cpu*/cpufreq/scaling_governor; do put "$f" performance; done
  put "$cpu/intel_pstate/no_turbo" 1
  put "$cpu/intel_pstate/min_perf_pct" 100
  put "$cpu/cpufreq/boost" 0
  systemd-run --quiet --collect --unit=fleet-perf-awake \
    systemd-inhibit --what=sleep:idle:handle-lid-switch:handle-suspend-key \
    --who=fleet --why="speed test" sleep "$limit"
  ;;
stop) stop ;;
*) echo "usage: $0 start <seconds> | stop" >&2; exit 2 ;;
esac

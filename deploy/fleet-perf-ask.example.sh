#!/bin/sh
# For a worker whose unit has NoNewPrivileges=yes, where sudo cannot work: it
# asks for fleet-perf-host through a file, and root does it. Install as root
# (after fleet-perf-host, see there), and replace FLEET in the two units:
#   install -o root -g root -m 755 fleet-perf-ask.example.sh /usr/local/sbin/fleet-perf-ask
#   cp fleet-perf-ask.path fleet-perf-ask.service /etc/systemd/system/
#   systemctl daemon-reload && systemctl enable --now fleet-perf-ask.path
# and in worker.toml, as a table of its own at the end:
#   [runner.perf]
#   start = ["/usr/local/sbin/fleet-perf-ask", "FLEET/state/perf-request", "start", "{limit}"]
#   stop  = ["/usr/local/sbin/fleet-perf-ask", "FLEET/state/perf-request", "stop"]
#
# `<file> start <seconds>` and `<file> stop` ask and wait for the answer.
# `<file> answer` is root's part. The file belongs to the worker, so root takes
# nothing from it but the word, a number of seconds and the number that marks
# the request, and answers in a place only root can write.
set -eu
PATH=/usr/sbin:/usr/bin:/sbin:/bin
file=$1
answer=/run/fleet-perf.answer

if [ "$2" = answer ]; then
  read -r id word limit rest < "$file" || [ -n "${id:-}" ]
  case ${id:-x}${limit:-0} in *[!0-9]*) echo "not a request" >&2; exit 2 ;; esac
  rc=0
  case $word in
    start) /usr/local/sbin/fleet-perf-host start "$limit" || rc=$? ;;
    stop) /usr/local/sbin/fleet-perf-host stop || rc=$? ;;
    *) echo "not a request" >&2; exit 2 ;;
  esac
  echo "$id $rc" > "$answer.new"
  chmod 644 "$answer.new"
  mv "$answer.new" "$answer"
  exit "$rc"
fi

id=$(date +%s)$$
n=0
while [ "$n" -lt 40 ]; do
  # Again every 5 s: a change is not seen while root still works on another.
  [ $((n % 5)) -ne 0 ] || echo "$id $2 ${3:-0}" > "$file"
  sleep 1
  if read -r got rc < "$answer" 2>/dev/null && [ "$got" = "$id" ]; then exit "$rc"; fi
  n=$((n + 1))
done
echo "no answer: is fleet-perf-ask.path enabled?" >&2
exit 1

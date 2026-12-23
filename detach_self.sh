# detach_self.sh — source this as the FIRST command of a long-running script:
#
#     . "$(dirname "$0")/detach_self.sh"
#
# A script launched under nohup (SIGHUP ignored) re-execs itself ONCE in a new
# session through detach.py, under its own caffeinate -i.  Without that,
# `nohup ./x.sh & disown` run from a Claude session leaves x.sh in that Bash
# call's process group.  The group gets SIGTERM when the Claude process exits,
# and nohup ignores only SIGHUP, so the run dies mid-stage with no error in its
# log.  That is how triage/server.py and fresh/server.py went down on 11-20 and
# 11-22.  See detach.py.
#
# Only under nohup.  A foreground run stays attached, so Ctrl-C and a tool
# timeout still stop it.  Detaching those would leave a timed-out run going
# while a retry starts a second copy.
# JB_DETACHED is exported, so every script a detached chain runs stays in that
# chain's session, and `kill -TERM -<chain pid>` still stops the whole tree.
# From a script or a Claude Bash call the pid survives the re-exec: detach.py
# execs, and macOS caffeinate keeps CMD on the original pid while caffeinate
# itself runs as the child.  So `$!`, WAIT_PID and lock files still name the
# running script.  Launched as a job from an interactive terminal, detach.py
# forks instead, and the original pid waits for the detached copy.
if [ -z "${JB_DETACHED:-}" ] &&
   python3 -c 'import signal, sys; sys.exit(signal.getsignal(signal.SIGHUP) != signal.SIG_IGN)' 2>/dev/null; then
  export JB_DETACHED=1
  exec python3 "$(dirname "$0")/detach.py" caffeinate -i /bin/bash "$0" "$@"
fi

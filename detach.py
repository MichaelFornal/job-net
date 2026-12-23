#!/usr/bin/env python3
"""detach.py CMD [ARGS...] — exec CMD as the leader of a new session (setsid).

    nohup python3 detach.py python3 triage/server.py < /dev/null > log 2>&1 &

WHY nohup + disown IS NOT ENOUGH.  Claude Code runs every Bash call as its own
process-group leader, and `nohup CMD & disown` leaves CMD in that group, along
with everything a chain launched that way starts.  When that Claude process
exits, the group gets SIGTERM.  nohup only ignores SIGHUP, and Python's
default SIGTERM handling exits without a traceback, so the process just
vanishes.  That took down fresh/server.py on 2026-11-20 and triage/server.py
on 2026-11-22.  setsid(2) moves CMD into a new session and process group, so
a kill aimed at the launcher's group cannot reach it.  macOS ships no
setsid(1); this is the stand-in.

After the exec, argv is exactly CMD..., so `pkill -f triage/server.py` still
finds the process, and stopping it is unchanged: kill the PID.

setsid() fails with EPERM when the caller already leads its process group,
which happens when CMD is launched as a job from an interactive shell.  In
that case this forks.  The child detaches and runs CMD.  The parent waits and
exits with CMD's status, so `wait` and `$!` callers still see when CMD
finishes, and killing the parent leaves the child running.
"""
import os
import sys

if len(sys.argv) < 2:
    sys.exit("usage: detach.py CMD [ARGS...]")

if os.getpgid(0) == os.getpid():
    child = os.fork()
    if child:
        _, status = os.waitpid(child, 0)
        code = os.waitstatus_to_exitcode(status)
        sys.exit(128 - code if code < 0 else code)   # -15 (SIGTERM) -> 143

os.setsid()
os.execvp(sys.argv[1], sys.argv[1:])

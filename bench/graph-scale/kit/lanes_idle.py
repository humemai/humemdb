"""One timed study at a time on the laptop: is every laptop lane but this job's own idle?

Reads the laptop Worker's `controlplane worker status --json` on standard input (the `lanes` block of its heartbeat,
docs/lanes.md in humem-ops, and the jobs its drive task runs) and takes the active `humem-job-*` units of the user's
systemd as arguments. Prints what it read, one line per lane and job.
Usage: lanes_idle.py OWN_LANE OWN_UNIT [ACTIVE_UNIT ...] < status.json
Exit: 0 every other lane idle and no other job; 1 another lane or job is busy; 3 the report cannot be trusted
(not JSON, no lanes block, a stale heartbeat, or OWN_UNIT given and not among the active units).
"""

import json
import sys

# lane states with no job in them (free, or a start would be refused); `running`, `starting`, `paused` and anything
# unknown count as busy
IDLE = {"free", "idle", "held", "drained", "off"}


def main(own_lane, own_unit, units):
    try:
        st = json.load(sys.stdin)
    except ValueError as exc:
        print(f"unreadable: worker status is not JSON ({exc})")
        return 3
    lanes = st.get("lanes") or {}
    age, stale = st.get("heartbeat_age_s"), st.get("heartbeat_stale")
    print(f"heartbeat age {age} s, stale {stale}; profile in force {lanes.get('in_force')}")
    if not lanes.get("reported") or stale is not False:
        print("unreadable: the Worker reports no lanes or its heartbeat is stale")
        return 3
    if own_unit and own_unit not in units:
        print(
            f"unreadable: this job's unit {own_unit} is not among the active units, so the unit list is not to be trusted"
        )
        return 3
    busy = []
    for row in lanes.get("lanes") or []:
        lane, state = row.get("lane_id"), row.get("state")
        mine = lane == own_lane and bool(own_lane)
        print(f"lane {lane} ({row.get('lane_class')}, {row.get('mode')}): {state}{' (this job)' if mine else ''}")
        if not mine and state not in IDLE:
            busy.append(f"lane {lane} {state}")
    for job in (st.get("drive") or {}).get("running") or []:
        unit = job.get("unit") if isinstance(job, dict) else None
        mine = bool(own_unit) and unit == own_unit
        print(
            f"drive job {job.get('job') if isinstance(job, dict) else job} unit {unit}{' (this job)' if mine else ''}"
        )
        if not mine:
            busy.append(f"drive job {unit}")
    for unit in units:
        if unit != own_unit:
            print(f"active unit {unit}")
            busy.append(f"unit {unit}")
    print("busy: " + ("; ".join(busy) if busy else "none"))
    return 1 if busy else 0


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    sys.exit(main(sys.argv[1], sys.argv[2], sys.argv[3:]))

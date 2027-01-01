"""Looks at the relay from outside and adds the answer to a record.

    python outside_check.py https://ADDRESS status.json

Prints something only when somebody should hear about it: the relay has just
gone down, or the nightly backup has just become too old. GitHub runs this
every quarter of an hour; see .github/workflows/outside-check.yml.
"""

import collections
import datetime as dt
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

KEEP = dt.timedelta(days=8)  # single checks; the counts for each day stay
BACKUP_AGE = dt.timedelta(hours=26)

Look = collections.namedtuple("Look", "up ms why")


def look(url, tries=3, pause=20, timeout=10):
    """Up means: the page answers, its database works, and it hears NASA's heartbeat."""
    why = ""
    for n in range(tries):
        if n:
            time.sleep(pause)
        start = time.monotonic()
        try:
            with urllib.request.urlopen(url + "/readyz", timeout=timeout) as r:
                r.read(1000)
                return Look(True, round((time.monotonic() - start) * 1000), "")
        except urllib.error.HTTPError as e:
            why = f"HTTP {e.code}"
            try:
                why = str(json.loads(e.read(1000))["error"])[:100]
            except (ValueError, KeyError, TypeError, OSError):
                pass
        except OSError:  # no connection, no certificate, or too slow
            why = "no answer"
    return Look(False, 0, why)


def backup_time(url):
    try:
        with urllib.request.urlopen(url + "/backup.txt", timeout=10) as r:
            return dt.datetime.strptime(r.read(100).decode().strip(), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
    except (OSError, ValueError):
        return None


def stamp(t):
    return t.strftime("%Y-%m-%dT%H:%MZ")


def read(s):
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%MZ").replace(tzinfo=dt.timezone.utc)


def add(record, now, x, backup):
    """Adds one look. Returns what somebody should hear about, or nothing."""
    at, said = stamp(now), []
    record.setdefault("started", at)
    checks = record.setdefault("checks", [])
    checks.append([at, int(x.up), x.ms])
    record["checks"] = [c for c in checks if read(c[0]) > now - KEEP]
    day = record.setdefault("days", {}).setdefault(at[:10], [0, 0])
    day[0] += 1
    day[1] += x.up

    outages = record.setdefault("outages", [])
    was_down = bool(outages) and outages[-1]["to"] is None
    if x.up and was_down:
        outages[-1]["to"] = at
    if not x.up and not was_down:
        outages.append({"from": at, "to": None, "why": x.why})
        said.append(f"The relay is down: {x.why}.")

    record.setdefault("backup_late", False)
    if x.up:  # otherwise nobody can tell, and one alarm is enough
        if backup:
            record["backup"] = stamp(backup)
        last = read(record.get("backup", record["started"]))
        late = now - last > BACKUP_AGE
        if late and not record["backup_late"]:
            said.append(f"The last backup is from {stamp(last)}." if "backup" in record else "There has never been a backup.")
        record["backup_late"] = late
    return " ".join(said)


def main(url, name):
    url, file = url.rstrip("/"), pathlib.Path(name)
    record = json.loads(file.read_text()) if file.exists() else {}  # a broken record stops us here, and stays as it is
    x = look(url)
    said = add(record, dt.datetime.now(dt.timezone.utc), x, backup_time(url) if x.up else None)
    record["url"] = url
    new = file.with_suffix(".new")
    new.write_text(json.dumps(record, separators=(",", ":")) + "\n")
    new.replace(file)
    if said:
        print(said)


if __name__ == "__main__":
    main(*sys.argv[1:])

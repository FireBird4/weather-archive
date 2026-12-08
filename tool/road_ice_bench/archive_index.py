"""Written-index for the archive collectors (stdlib only).

Why: on an ephemeral CI runner only DIR/state/ and DIR/meta/ are restored, the data outputs are not present locally.
A check like "os.path.exists(output)" therefore says "missing" for everything already archived. Each collector keeps a
record of what it wrote in DIR/state/written_<name>.txt (one line per file: relative path TAB ISO date written) and
checks  `os.path.exists(p) or idx.has(rel)`  before it downloads or writes. The state dir is synced back to Drive.

Entries older than `days` (default 45) are pruned on save. After that a very old output that is no longer on disk
may be fetched again; the upload uses --ignore-existing, so nothing is duplicated on Drive.
"""
import datetime as dt
import os
import shutil
import threading


class WrittenIndex:
    def __init__(self, out_dir, name):
        self.path = os.path.join(out_dir, "state", "written_%s.txt" % name)
        self._lock = threading.Lock()
        self._seen = {}  # relative path (forward slashes) -> ISO date
        if os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as f:
                for line in f:
                    rel, _, day = line.rstrip("\n").partition("\t")
                    if rel:
                        self._seen[rel] = day or "1970-01-01"

    @staticmethod
    def _key(rel):
        return rel.replace(os.sep, "/")

    def has(self, rel):
        return self._key(rel) in self._seen

    def add(self, rel):
        """Record a written output. Appends one line and flushes, so a killed run keeps what it wrote."""
        key = self._key(rel)
        with self._lock:
            if key in self._seen:
                return
            self._seen[key] = dt.datetime.now(dt.timezone.utc).date().isoformat()
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as f:
                f.write("%s\t%s\n" % (key, self._seen[key]))
                f.flush()

    def prune(self, days=45):
        """Drop entries older than `days` and rewrite the file (atomic replace). Returns the number dropped."""
        cutoff = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=days)).isoformat()
        with self._lock:
            keep = {k: v for k, v in self._seen.items() if v >= cutoff}
            dropped = len(self._seen) - len(keep)
            if dropped == 0:
                return 0
            self._seen = keep
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                for k in sorted(keep):
                    f.write("%s\t%s\n" % (k, keep[k]))
            os.replace(tmp, self.path)
            return dropped


def store_raw(out, idx, product, day, name, src):
    """Keep a downloaded source file UNCHANGED (byte copy, no recompression) at DIR/data/<product>/YYYY/MM/DD/<name>
    and record it in the index. day = 'YYYYMMDD'. Returns True if written; False if the file already exists on disk
    or is in the index (raw files are never overwritten)."""
    d = os.path.join(out, "data", product, day[:4], day[4:6], day[6:8])
    dst = os.path.join(d, name)
    rel = os.path.relpath(dst, out)
    if os.path.exists(dst) or idx.has(rel):
        return False
    os.makedirs(d, exist_ok=True)
    tmp = dst + ".part"
    shutil.copyfile(src, tmp)
    os.replace(tmp, dst)
    idx.add(rel)
    return True

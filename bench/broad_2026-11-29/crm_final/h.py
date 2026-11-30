"""Shared helpers for the CRM load test (run as root; SQL goes to the postgres user's socket)."""
import json, os, time, urllib.request, urllib.error
import psycopg

PPORT, SPORT = 8360, 8361
PIDFILE = "/var/lib/postgresql/crm/mirror.pid"
MIRROR = "/var/lib/postgresql/crm/mirror"
MIRROR_TABLES = ["crm.users", "crm.accounts", "crm.contacts", "crm.opportunities",
                 "crm.activities", "crm.opportunity_stage_history", "crm.tags", "crm.account_tags"]
CLK = os.sysconf("SC_CLK_TCK")


def conn(port):
    return psycopg.connect(f"host=/tmp port={port} dbname=app user=postgres", autocommit=True, prepare_threshold=None)


def lsn_int(s):
    if not s:
        return None
    hi, lo = s.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def sidecar_pid():
    try:
        pid = int(open(PIDFILE).read().split()[0])
        os.kill(pid, 0)
        return pid
    except Exception:
        return None


def proc_stats(pid):
    """(rss_kb, hwm_kb, cpu_seconds) or (None, None, None)."""
    if not pid:
        return None, None, None
    try:
        st = open(f"/proc/{pid}/status").read()
        fields = {l.split(":")[0]: l.split(":")[1].strip() for l in st.splitlines() if ":" in l}
        rss = int(fields["VmRSS"].split()[0])
        hwm = int(fields["VmHWM"].split()[0])
        s = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        cpu = (int(s[11]) + int(s[12])) / CLK
        return rss, hwm, cpu
    except Exception:
        return None, None, None


def readyz():
    try:
        with urllib.request.urlopen("http://127.0.0.1:8362/readyz", timeout=2) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:
            return e.code, {}
    except Exception as e:
        return None, {"err": str(e)[:200]}


def metrics():
    try:
        txt = urllib.request.urlopen("http://127.0.0.1:8362/metrics", timeout=2).read().decode()
    except Exception:
        return {}
    out = {}
    for line in txt.splitlines():
        if not line or line.startswith("#"):
            continue
        k, _, v = line.rpartition(" ")
        try:
            out[k] = float(v)
        except ValueError:
            pass
    return out


def mget(m, prefix, default=None):
    """Sum of all series whose name (before any label set) equals prefix."""
    vals = [v for k, v in m.items() if k == prefix or k.startswith(prefix + "{")]
    return sum(vals) if vals else default


def mirror_size():
    total, files = 0, 0
    for root, _, names in os.walk(MIRROR):
        for n in names:
            try:
                total += os.path.getsize(os.path.join(root, n))
                files += 1
            except OSError:
                pass
    return total, files


def free_bytes():
    st = os.statvfs("/")
    return st.f_bavail * st.f_frsize

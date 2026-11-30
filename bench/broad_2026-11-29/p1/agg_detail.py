import re, glob, collections
exec(open("agg.py").read().split("frame_re =")[0].split("RULES = [(n")[0].replace("D = ", "D = ")) if False else None
D = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
frame_re = re.compile(r"^#(\d+)\s+(?:0x[0-9a-f]+ in )?(.*)$")
files = sorted(glob.glob(f"{D}/samples/s_*.txt"))
libs = collections.Counter(); innermost_lib = collections.Counter()
fn_by_lib = collections.Counter()
for f in files:
    fr = []
    for line in open(f):
        m = frame_re.match(line.strip())
        if m: fr.append(m.group(2))
    for x in fr:
        lib = x.split("from ")[-1].split("/")[-1] if " from " in x else "?"
        libs[lib] += 1
    lib0 = fr[0].split("from ")[-1].split("/")[-1] if " from " in fr[0] else "?"
    innermost_lib[lib0] += 1
print("leaf library:", innermost_lib.most_common())
print("frames per library (all frames, all samples):", libs.most_common(12))
# which pg_duckdb / quicksilver / deparse-like functions appear, per sample (distinct)
pat = re.compile(r"(pgduckdb|qs_|deparse|get_query|get_rule|get_from|get_target|Quicksilver|quicksilver)")
names = collections.Counter()
for f in files:
    seen=set()
    for line in open(f):
        m = frame_re.match(line.strip())
        if m and pat.search(m.group(2)):
            seen.add(re.sub(r"\s*\(.*", "", m.group(2))[:120])
    names.update(seen)
for k,v in names.most_common(25): print(v, k)

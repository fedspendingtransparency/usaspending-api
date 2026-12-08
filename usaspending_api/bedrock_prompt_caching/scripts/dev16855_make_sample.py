"""Pick the fixed eval sample for the DEV-16855 flag-off vs flag-on comparison.

Stratified: 15 temporal + 25 non-temporal cases (temporal cases are the ones most exposed to moving the date text
out of the system prompt). Location-tagged / lookup_location cases are excluded (DEV-16678 local alias gap).
Deterministic for a given SEED. Writes one case id per line.

Usage: python dev16855_make_sample.py <config.json> <out.txt>
"""

import json
import random
import sys

SEED = 16855
N_TEMPORAL = 15
N_OTHER = 25

cases = json.load(open(sys.argv[1]))
pool = [c for c in cases if "location" not in c["tags"] and "lookup_location" not in c["expected_tools"]]
temporal = sorted(c["id"] for c in pool if "temporal" in c["tags"])
other = sorted(c["id"] for c in pool if "temporal" not in c["tags"])

rng = random.Random(SEED)
picked = sorted(rng.sample(temporal, N_TEMPORAL) + rng.sample(other, N_OTHER))

with open(sys.argv[2], "w") as f:
    f.write("\n".join(str(i) for i in picked) + "\n")

print(f"pool={len(pool)} (temporal={len(temporal)}, other={len(other)}); picked={len(picked)} seed={SEED}")
print(picked)

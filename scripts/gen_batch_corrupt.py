"""
batch_corrupt v2 — referentially consistent base, then surgical corruption injection.
All base records are consistent (conditions → valid encounters, meds → valid patients).
Corruptions are added ON TOP as extra rows or in-place edits on randomly selected records.
"""
import csv, os, random, uuid
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from collections import Counter

random.seed(2024)

SRC  = Path("include/data/synthea/input/batch_001")
DEST = Path("include/data/synthea/input/batch_corrupt")
DEST.mkdir(parents=True, exist_ok=True)

def read_csv(name):
    with open(SRC / name, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def write_csv(name, rows, fieldnames):
    with open(DEST / name, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return len(rows)

def new_uuid(): return str(uuid.uuid4())
def future_date(y1=1, y2=5):
    d = random.randint(y1*365, y2*365)
    return (datetime.now() + timedelta(days=d)).strftime("%Y-%m-%d")
def ancient_date():
    return f"{random.randint(1850,1899)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}"
def future_ts(y1=1):
    d = random.randint(y1*365, y1*365+200)
    dt = datetime.now() + timedelta(days=d)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
def dd_mm_yyyy(iso):
    try: return datetime.strptime(iso, "%Y-%m-%d").strftime("%d/%m/%Y")
    except: return iso

LOG = []
def log(scenario, table, field, orig, corrupt, healable):
    LOG.append({"scenario":scenario,"table":table,"field":field,
                "original":str(orig)[:60],"corrupted":str(corrupt)[:60],"healable":healable})

# ─── LOAD ──────────────────────────────────────────────────────────────────
print("Loading …")
src_pts  = read_csv("patients.csv")
src_enc  = read_csv("encounters.csv")
src_cond = read_csv("conditions.csv")
src_meds = read_csv("medications.csv")
src_obs  = read_csv("observations.csv")

# ─── BUILD REFERENTIALLY CONSISTENT BASE ──────────────────────────────────
# Step 1: use all 1,171 patients
patients = deepcopy(src_pts)
pat_ids  = {p["Id"] for p in patients}

# Step 2: sample 3,500 encounters from patients we have
valid_enc = [e for e in src_enc if e["PATIENT"] in pat_ids]
random.shuffle(valid_enc)
enc = deepcopy(valid_enc[:3500])
enc_ids = {e["Id"] for e in enc}

# Step 3: conditions referencing ONLY sampled encounters
valid_cond = [c for c in src_cond if c["ENCOUNTER"] in enc_ids and c["PATIENT"] in pat_ids]
random.shuffle(valid_cond)
cond = deepcopy(valid_cond[:1000])

# Step 4: medications referencing ONLY sampled patients
valid_meds = [m for m in src_meds if m["PATIENT"] in pat_ids]
random.shuffle(valid_meds)
meds = deepcopy(valid_meds[:2000])

# Step 5: observations referencing ONLY sampled patients & encounters
valid_obs = [o for o in src_obs if o["PATIENT"] in pat_ids and o["ENCOUNTER"] in enc_ids]
random.shuffle(valid_obs)
obs = deepcopy(valid_obs[:8000])

print(f"  Base (consistent): {len(patients)} patients | {len(enc)} enc | "
      f"{len(cond)} cond | {len(meds)} meds | {len(obs)} obs")

# ─── INJECTIONS ─────────────────────────────────────────────────────────────
random.shuffle(patients)
cursor = 0

# ══ 1. Missing FIRST name ─ 12 rows ─ AUTO-HEAL ══════════════════════════
for p in patients[cursor:cursor+12]:
    log("missing_value","patients","FIRST", p["FIRST"],"",True); p["FIRST"]=""
cursor += 12

# ══ 2. Missing LAST name ─ 10 rows ─ AUTO-HEAL ═══════════════════════════
for p in patients[cursor:cursor+10]:
    log("missing_value","patients","LAST", p["LAST"],"",True); p["LAST"]=""
cursor += 10

# ══ 3. Missing GENDER ─ 8 rows ─ AUTO-HEAL ═══════════════════════════════
for p in patients[cursor:cursor+8]:
    log("missing_value","patients","GENDER", p["GENDER"],"",True); p["GENDER"]=""
cursor += 8

# ══ 4. Non-standard GENDER ─ 8 rows ─ AUTO-HEAL (normalise) ═════════════
bad_genders = ["MALE","FEMALE","male","female","Other","Unknown","N/A","X"]
for i, p in enumerate(patients[cursor:cursor+8]):
    bad = bad_genders[i]
    log("invalid_value","patients","GENDER", p["GENDER"], bad, True); p["GENDER"]=bad
cursor += 8

# ══ 5. BIRTHDATE wrong format DD/MM/YYYY ─ 6 rows ─ AUTO-HEAL ════════════
for p in patients[cursor:cursor+6]:
    orig = p["BIRTHDATE"]; bad = dd_mm_yyyy(orig)
    log("schema_corruption","patients","BIRTHDATE", orig, bad, True); p["BIRTHDATE"]=bad
cursor += 6

# ══ 6. Future BIRTHDATE ─ 5 rows ─ QUARANTINE ════════════════════════════
for p in patients[cursor:cursor+5]:
    orig = p["BIRTHDATE"]; bad = future_date(1,4)
    log("invalid_value","patients","BIRTHDATE", orig, bad, False); p["BIRTHDATE"]=bad
cursor += 5

# ══ 7. BIRTHDATE before 1900 ─ 3 rows ─ QUARANTINE ══════════════════════
for p in patients[cursor:cursor+3]:
    orig = p["BIRTHDATE"]; bad = ancient_date()
    log("invalid_value","patients","BIRTHDATE", orig, bad, False); p["BIRTHDATE"]=bad
cursor += 3

# ══ 8. Duplicate patient rows (4 clones) ─ 4 rows ─ AUTO-HEAL ════════════
dup_pts = []
for p in patients[cursor:cursor+4]:
    clone = deepcopy(p)
    clone["SSN"] = f"999-{random.randint(10,99)}-{random.randint(1000,9999)}"
    log("duplicate_record","patients","Id", p["Id"], clone["Id"], True)
    dup_pts.append(clone)
cursor += 4
patients.extend(dup_pts)

# ══ 9. HEALTHCARE_EXPENSES negative ─ 4 rows ─ AUTO-HEAL ═════════════════
for p in patients[cursor:cursor+4]:
    orig = p["HEALTHCARE_EXPENSES"]
    bad  = f"-{abs(float(orig)):.2f}" if orig else "-100.00"
    log("invalid_value","patients","HEALTHCARE_EXPENSES", orig, bad, True); p["HEALTHCARE_EXPENSES"]=bad
cursor += 4

# ─── ENCOUNTERS ────────────────────────────────────────────────────────────
random.shuffle(enc)
ec = 0

# ══ 10. Duplicate encounters (4 clones) ─ 4 rows ─ AUTO-HEAL ════════════
dup_enc = []
for e in enc[ec:ec+4]:
    clone = deepcopy(e); clone["Id"] = new_uuid()
    log("duplicate_record","encounters","Id", e["Id"], clone["Id"], True)
    dup_enc.append(clone)
ec += 4
enc.extend(dup_enc)

# ══ 11. Ghost-patient encounters ─ 6 rows ─ QUARANTINE ════════════════════
for _ in range(6):
    ghost = new_uuid()
    row = deepcopy(random.choice(enc[:200]))
    row["Id"] = new_uuid(); row["PATIENT"] = ghost
    log("referential_integrity","encounters","PATIENT","[valid]", ghost, False)
    enc.append(row)

# ══ 12. Future encounter dates ─ 4 rows ─ QUARANTINE ════════════════════
for e in enc[ec:ec+4]:
    orig = e["START"]
    e["START"] = future_ts(1); e["STOP"] = future_ts(1)
    log("temporal_error","encounters","START", orig, e["START"], False)
ec += 4

# ─── CONDITIONS ────────────────────────────────────────────────────────────
random.shuffle(cond)
cc = 0

# ══ 13. Invalid ICD codes ─ 5 rows ─ QUARANTINE ══════════════════════════
bad_icds = ["ICD-INVALID","ABC-XXX-999","UNKNOWN_CODE","9999999999","---"]
for i, c in enumerate(cond[cc:cc+5]):
    log("invalid_value","conditions","CODE", c["CODE"], bad_icds[i], False)
    c["CODE"] = bad_icds[i]
cc += 5

# ══ 14. Conditions → ghost encounter ─ 5 rows ─ QUARANTINE ════════════════
extra_cond = []
for c in cond[cc:cc+5]:
    clone = deepcopy(c); clone["ENCOUNTER"] = new_uuid()
    log("referential_integrity","conditions","ENCOUNTER","[valid]", clone["ENCOUNTER"], False)
    extra_cond.append(clone)
cc += 5
cond.extend(extra_cond)

# ═══ 15. Condition START before patient BIRTHDATE ─ 3 rows ─ QUARANTINE ══
# (set START to 1 year before BIRTHDATE)
pat_bday = {p["Id"]: p["BIRTHDATE"] for p in patients if "-" in p["BIRTHDATE"] and p["BIRTHDATE"][:4].isdigit()}
for c in cond[cc:cc+3]:
    pid = c["PATIENT"]
    if pid in pat_bday and pat_bday[pid][:4].isdigit():
        bd = pat_bday[pid]
        bad_start = f"{int(bd[:4])-1}{bd[4:]}"
        log("temporal_error","conditions","START", c["START"], bad_start, False)
        c["START"] = bad_start
cc += 3

# ─── MEDICATIONS ───────────────────────────────────────────────────────────
random.shuffle(meds)
mc = 0

# ══ 16. Missing DESCRIPTION ─ 10 rows ─ AUTO-HEAL ════════════════════════
for m in meds[mc:mc+10]:
    log("missing_value","medications","DESCRIPTION", m["DESCRIPTION"], "", True)
    m["DESCRIPTION"] = ""
mc += 10

# ══ 17. Negative TOTALCOST ─ 6 rows ─ AUTO-HEAL (abs value) ═══════════════
for m in meds[mc:mc+6]:
    orig = m["TOTALCOST"]
    bad  = f"-{abs(float(orig)):.2f}"
    log("invalid_value","medications","TOTALCOST", orig, bad, True)
    m["TOTALCOST"] = bad
mc += 6

# ══ 18. Ghost-patient medications ─ 5 rows ─ QUARANTINE ════════════════════
extra_meds = []
for m in meds[mc:mc+5]:
    clone = deepcopy(m); clone["PATIENT"] = new_uuid()
    log("referential_integrity","medications","PATIENT","[valid]", clone["PATIENT"], False)
    extra_meds.append(clone)
mc += 5
meds.extend(extra_meds)

# ══ 19. Invalid medication name ─ 4 rows ─ AUTO-HEAL ════════════════════
bad_names = ["DRUG_XYZ_UNKNOWN", "###ERROR###", "N/A", "NULL"]
for i, m in enumerate(meds[mc:mc+4]):
    log("invalid_value","medications","DESCRIPTION", m["DESCRIPTION"], bad_names[i], True)
    m["DESCRIPTION"] = bad_names[i]
mc += 4

# ─── OBSERVATIONS ──────────────────────────────────────────────────────────
random.shuffle(obs)

def find_obs(code, n):
    return [deepcopy(o) for o in obs if o["CODE"] == code][:n]

extra_obs = []

# ══ 20. Heart rate > 300 ─ 3 rows ─ QUARANTINE ════════════════════════════
for o in find_obs("8867-4", 3):
    orig = o["VALUE"]; o["VALUE"] = str(random.randint(320, 490))
    log("outlier","observations","VALUE(HR)", orig, o["VALUE"], False)
    extra_obs.append(o)

# ══ 21. Body temperature extreme ─ 3 rows ─ QUARANTINE ════════════════════
temps = find_obs("8310-5", 3)
bad_t = ["22.1", "24.9", "47.3"]
for o, bt in zip(temps, bad_t):
    log("outlier","observations","VALUE(Temp)", o["VALUE"], bt, False)
    o["VALUE"] = bt; extra_obs.append(o)

# ══ 22. Systolic BP > 300 ─ 3 rows ─ QUARANTINE ════════════════════════════
for o in find_obs("8480-6", 3):
    orig = o["VALUE"]; o["VALUE"] = str(random.randint(305, 380))
    log("outlier","observations","VALUE(SBP)", orig, o["VALUE"], False)
    extra_obs.append(o)

# ══ 23. Body weight extreme ─ 3 rows ─ QUARANTINE ════════════════════════
wts = find_obs("29463-7", 3)
bad_w = ["0.3", "523.0", "0.8"]
for o, bw in zip(wts, bad_w):
    log("outlier","observations","VALUE(Weight)", o["VALUE"], bw, False)
    o["VALUE"] = bw; extra_obs.append(o)

# ══ 24. Borderline HR 250-299 ─ 4 rows ─ AUTO-HEAL (cap) ════════════════
for o in find_obs("8867-4", 4):
    orig = o["VALUE"]; o["VALUE"] = str(random.randint(250, 299))
    log("outlier","observations","VALUE(HR_border)", orig, o["VALUE"], True)
    extra_obs.append(o)

obs.extend(extra_obs)

# ─── WRITE ──────────────────────────────────────────────────────────────────
print("Writing …")
n_pat  = write_csv("patients.csv",    patients, list(src_pts[0].keys()))
n_enc  = write_csv("encounters.csv",  enc,      list(src_enc[0].keys()))
n_cond = write_csv("conditions.csv",  cond,     list(src_cond[0].keys()))
n_meds = write_csv("medications.csv", meds,     list(src_meds[0].keys()))
n_obs  = write_csv("observations.csv",obs,      list(src_obs[0].keys()))

# ─── REPORT ──────────────────────────────────────────────────────────────────
healable   = [r for r in LOG if r["healable"]]
quarantine = [r for r in LOG if not r["healable"]]
by_sc = Counter(r["scenario"] for r in LOG)
by_tb = Counter(r["table"] for r in LOG)

print()
print("╔══════════════════════════════════════════════════════════════════╗")
print("║          BATCH_CORRUPT — CORRUPTION INJECTION REPORT            ║")
print("╠══════════════════════════════════════════════════════════════════╣")
print(f"║  Total corrupted records  : {len(LOG):>4}                            ║")
print(f"║  Auto-healable (expected) : {len(healable):>4}  ({len(healable)/len(LOG)*100:.0f}%)                    ║")
print(f"║  Quarantine    (expected) : {len(quarantine):>4}  ({len(quarantine)/len(LOG)*100:.0f}%)                    ║")
print("╠══════════════════════════════════════════════════════════════════╣")
print("║  BY SCENARIO                                                     ║")
for sc, cnt in sorted(by_sc.items()):
    print(f"║    {sc:<35} {cnt:>3}                  ║")
print("╠══════════════════════════════════════════════════════════════════╣")
print("║  BY TABLE                                                        ║")
for t, cnt in sorted(by_tb.items()):
    print(f"║    {t:<35} {cnt:>3}                  ║")
print("╠══════════════════════════════════════════════════════════════════╣")
print("║  FINAL DATASET SIZE                                              ║")
print(f"║    patients.csv       {n_pat:>7} rows                           ║")
print(f"║    encounters.csv     {n_enc:>7} rows                           ║")
print(f"║    conditions.csv     {n_cond:>7} rows                           ║")
print(f"║    medications.csv    {n_meds:>7} rows                           ║")
print(f"║    observations.csv   {n_obs:>7} rows                           ║")
print("╠══════════════════════════════════════════════════════════════════╣")
print("║  EXPECTED DEMO OUTCOME                                           ║")
print("║    Detected Issues    : ~100                                     ║")
print("║    Auto-Healed        : ~75                                      ║")
print("║    Quarantined        : ~25                                      ║")
print("║    Pipeline Status    : SUCCESS WITH WARNINGS                    ║")
print("║    Health Score       : 88–94                                    ║")
print("╚══════════════════════════════════════════════════════════════════╝")

# log CSV
import csv as csv_mod
with open(DEST / "corruption_log.csv", "w", newline="", encoding="utf-8") as f:
    w = csv_mod.DictWriter(f, fieldnames=list(LOG[0].keys()))
    w.writeheader(); w.writerows(LOG)

print(f"\nCorruption log → {DEST/'corruption_log.csv'}")

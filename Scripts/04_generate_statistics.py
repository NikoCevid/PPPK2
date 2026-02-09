import csv
from collections import defaultdict
from pymongo import MongoClient
from difflib import get_close_matches

# ======================
# CONFIG
# ======================

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "birds"

TAXONOMY_COLLECTION = "taxonomy"
AUDIO_COLLECTION = "audio_classifications"

OUTPUT_CSV = "bird_statistics.csv"

FUZZY_CUTOFF = 0.85  # koliko mora biti slicno (0–1)

def norm(s: str) -> str:
    return " ".join(s.strip().lower().split())

# ======================
# CONNECT
# ======================

db = MongoClient(MONGO_URI)[DB_NAME]
taxonomy_col = db[TAXONOMY_COLLECTION]
audio_col = db[AUDIO_COLLECTION]

# ======================
# 1. LOAD TAXONOMY
# ======================

taxonomy_names = {}
for t in taxonomy_col.find():
    name = t.get("scientificName")
    if name:
        taxonomy_names[norm(name)] = name  # normalized -> original

taxonomy_norm_list = list(taxonomy_names.keys())

# ======================
# 2. COUNT DETECTIONS (WITH FUZZY)
# ======================

counts = defaultdict(int)

for doc in audio_col.find():
    cls = doc.get("classification")
    if not cls:
        continue

    # tvoj format (lista)
    if isinstance(cls, list):
        preds = cls

    # potencijalni novi format (dict)
    elif isinstance(cls, dict):
        preds = cls.get("predictions", [])

    else:
        continue

    for p in preds:
        raw = p.get("species")
        if not raw:
            continue

        key = norm(raw)

        # 1️⃣ prvo probaj direktan match
        if key in taxonomy_names:
            counts[key] += 1
            continue

        # 2️⃣ fuzzy match ako nema direktnog
        match = get_close_matches(
            key,
            taxonomy_norm_list,
            n=1,
            cutoff=FUZZY_CUTOFF
        )

        if match:
            counts[match[0]] += 1

# ======================
# 3. WRITE CSV
# ======================

with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["Species", "Observations"])

    for norm_name, original in sorted(taxonomy_names.items(), key=lambda x: x[1]):
        writer.writerow([
            original,
            counts.get(norm_name, 0)
        ])

print(" CSV generated with fuzzy matching")

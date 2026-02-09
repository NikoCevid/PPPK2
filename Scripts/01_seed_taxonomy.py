import requests
from bs4 import BeautifulSoup
from pymongo import MongoClient

URL = "https://aves.regoch.net"

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "birds"
COLLECTION = "taxonomy"

client = MongoClient(MONGO_URI)
db = client[DB_NAME]
col = db[COLLECTION]

# Ako već postoji – preskoči
if col.count_documents({}) > 0:
    print("✅ Taxonomy already seeded")
    exit(0)

print(" Fetching bird taxonomy from aves.regoch.net")

resp = requests.get(URL)
resp.raise_for_status()

soup = BeautifulSoup(resp.text, "html.parser")
table = soup.find("table")

rows = table.find_all("tr")[1:]

docs = []

for row in rows:
    cols = [c.text.strip() for c in row.find_all("td")]
    if not cols:
        continue

    docs.append({
        "scientificName": cols[0],
        "canonicalName": cols[1],
        "rank": cols[2],
        "family": cols[3] if len(cols) > 3 else None
    })

if docs:
    col.insert_many(docs)

print(f"✅ Inserted {len(docs)} bird species into taxonomy")

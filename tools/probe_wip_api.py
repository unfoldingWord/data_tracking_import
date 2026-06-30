"""Probe: verify the workinprogress.json API call returns usable data.
Mirrors ProgressBibleImport.import_work_in_progress() exactly, but only
inspects the payload -- no DB writes. Safe to run with read-only creds.
"""
import os
import ssl
import json
import time
import urllib.request

import pandas as pd
from dotenv import load_dotenv

load_dotenv()

key = os.getenv("PB_KEY")
base_url = os.getenv("PB_ALL_WORK_URL")
url = f"{base_url}?file=workinprogress.json"

print(f"PB_KEY present : {bool(key)} ({len(key) if key else 0} chars)")
print(f"PB_ALL_WORK_URL: {base_url}")
print(f"GET {url}\n")

req = urllib.request.Request(url)
req.add_header("X-DreamFactory-API-Key", key)

# Same non-validating SSL context the importer uses.
context = ssl.create_default_context()
context.check_hostname = False
context.verify_mode = ssl.CERT_NONE

t0 = time.time()
with urllib.request.urlopen(req, context=context) as resp:
    status = resp.status
    raw = resp.read()
elapsed = time.time() - t0

print(f"HTTP {status}  |  {len(raw):,} bytes  |  {elapsed:.2f}s\n")

obj_json = json.loads(raw)
print(f"Top-level JSON keys: {list(obj_json.keys())}")

resource = obj_json.get("resource")
if resource is None:
    print("!! No 'resource' key -- import_work_in_progress would KeyError here.")
    raise SystemExit(1)

print(f"len(resource): {len(resource)} records\n")

df = pd.DataFrame.from_dict(resource)
print(f"DataFrame shape: {df.shape[0]} rows x {df.shape[1]} cols\n")
print("Columns:")
for c in df.columns:
    print(f"  - {c}")
print("\n--- head() ---")
with pd.option_context("display.max_columns", None, "display.width", 200):
    print(df.head())

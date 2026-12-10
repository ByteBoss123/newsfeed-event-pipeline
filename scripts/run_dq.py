"""Run sql/dq_checks.sql against the published table; exit non-zero if any check fails.
Also verifies each partition file's SHA-256 against the manifest (detects tampering/corruption)."""
import hashlib
import pathlib
import sys

import duckdb

root = pathlib.Path(__file__).resolve().parent.parent
out_dir = sys.argv[1] if len(sys.argv) > 1 else "out"
out = root / out_dir / "events"

con = duckdb.connect()
con.execute(f"SET file_search_path = '{root}'")
statements = [s for s in (root / "sql" / "dq_checks.sql").read_text().split(";\n") if s.strip()]
for s in statements[:-1]:
    con.execute(s.replace("'out/", "'" + out_dir + "/"))
rows = con.execute(statements[-1].replace("'out/", "'" + out_dir + "/")).fetchall()

lines = (out / "_MANIFEST.tsv").read_text().splitlines()[2:]
bad_hash = 0
for line in lines:
    part, _, digest = line.split("\t")
    if hashlib.sha256((out / part / "part-0.csv.gz").read_bytes()).hexdigest() != digest:
        bad_hash += 1
rows.append(("file_sha256_matches_manifest", bad_hash, f"{len(lines)} partition files hashed"))

failed = 0
for name, n, detail in rows:
    status = "PASS" if n == 0 else "FAIL"
    failed += n != 0
    print(f"{status}  {name:<38} failing={n:<6} {detail}")
print(f"{len(rows) - failed}/{len(rows)} checks passed")
sys.exit(1 if failed else 0)

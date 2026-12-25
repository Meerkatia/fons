"""Seed an Iceberg REST catalog for fons's live iceberg test.

The table gets two appends and a delete, so its folder holds Parquet files with rows
that are no longer in the table. Reading the folder gives 5 rows; reading the table, 3.

bike.rolled has two appends and is then rolled back to the first, so its newest snapshot is
not its current one.

    pip install 'pyiceberg[s3fs,pyarrow]'
    python seed.py http://localhost:8181 http://localhost:9000
"""

import sys

import pyarrow as pa
from pyiceberg.catalog import load_catalog

catalog_uri, s3_endpoint = sys.argv[1], sys.argv[2]
cat = load_catalog(
    "rest",
    uri=catalog_uri,
    **{
        "s3.endpoint": s3_endpoint,
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.path-style-access": "true",
        "s3.region": "us-east-1",
    },
)
if ("bike",) not in cat.list_namespaces():
    cat.create_namespace("bike")
if cat.table_exists("bike.status"):
    cat.drop_table("bike.status")
first = pa.table({
    "station_id": ["ST-1", "ST-2", "ST-3"],
    "bikes": pa.array([3, 0, 7], pa.int32()),
    "email": ["a@x.com", "b@y.com", "c@z.com"],
})
table = cat.create_table("bike.status", schema=first.schema)
table.append(first)
table.append(pa.table({
    "station_id": ["ST-4", "ST-5"],
    "bikes": pa.array([1, 2], pa.int32()),
    "email": ["d@x.com", "e@y.com"],
}))
table.delete("station_id = 'ST-2' or station_id = 'ST-5'")

if cat.table_exists("bike.rolled"):
    cat.drop_table("bike.rolled")
rolled = cat.create_table("bike.rolled", schema=first.schema)
rolled.append(first)
rolled.append(first)
rolled.manage_snapshots().set_current_snapshot(snapshot_id=rolled.metadata.snapshots[0].snapshot_id).commit()
print(table.scan().to_arrow().num_rows, "rows in bike.status")

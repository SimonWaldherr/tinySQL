"""Generate shared fixtures and compare Python imports and exact queries.

Run with GOMAXPROCS=4 python3 bindings/python/benchmarks/packed_import.py DIR
Requires NumPy and SQLite with R*Tree. DIR holds 312 MB of reusable records.
"""
import argparse
import pathlib
import sqlite3
import statistics
import struct
import sys
import time
from contextlib import closing

import numpy as np

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import tinysql

COUNT = 1_000_000
CHUNK = 4096
DIMS = 64
POINT = struct.Struct("<qdd")
VECTOR = struct.Struct("<q256s")


def generate(directory):
    directory.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(42)
    with (directory / "points.bin").open("xb") as points, (directory / "vectors.bin").open("xb") as vectors:
        for start in range(0, COUNT, CHUNK):
            ids = np.arange(start, min(start + CHUNK, COUNT))
            p = np.empty(len(ids), dtype=[("id", "<i8"), ("lat", "<f8"), ("lon", "<f8")])
            p["id"] = ids
            p["lat"] = (ids // 1000 - 500) / 8
            p["lon"] = (ids % 1000 - 500) / 4
            points.write(p.tobytes())
            v = np.empty(len(ids), dtype=[("id", "<i8"), ("vec", "<f4", DIMS)])
            v["id"] = ids
            v["vec"] = rng.integers(-127, 128, (len(ids), DIMS))
            vectors.write(v.tobytes())


def scattered_points(directory):
    # One jittered point per cell, loaded in random order. Integer multiples
    # of 1/8192 are exact even at the largest coordinates in this fixture.
    rng = np.random.default_rng(97)
    cells = rng.permutation(COUNT)
    ids = np.empty(COUNT, dtype=np.int64)
    ids[cells] = np.arange(COUNT)
    path = directory / "scatter.bin"
    if not path.exists():
        p = np.empty(COUNT, dtype=[("id", "<i8"), ("lat", "<f8"), ("lon", "<f8")])
        p["id"] = np.arange(COUNT)
        p["lat"] = (cells // 1000 - 500) / 8 + rng.integers(1, 1024, COUNT) / 8192
        p["lon"] = (cells % 1000 - 500) / 4 + rng.integers(1, 2048, COUNT) / 8192
        with path.open("xb") as f:
            p.tofile(f)
    return ids.reshape(1000, 1000)


def load(db, path, layout, mode):
    points = layout is POINT
    db.execute("CREATE TABLE items (id INT, lat FLOAT, lon FLOAT)" if points else
               "CREATE TABLE items (id INT, embedding BLOB)")
    sql = "INSERT INTO items VALUES (?, ?, ?)" if points else "INSERT INTO items VALUES (?, ?)"
    start = time.perf_counter()
    with path.open("rb") as f:
        while data := f.read(CHUNK * layout.size):
            if mode == "packed":
                db.execute_packed(sql, data, dimensions=0 if points else DIMS)
            else:
                db.executemany(sql, layout.iter_unpack(data))
    db.commit()
    elapsed = time.perf_counter() - start
    if db.execute("SELECT COUNT(*) FROM items").fetchone()[0] != COUNT:
        raise ValueError("incomplete import")
    print(mode, path.name, "import s", round(elapsed, 4), flush=True)


def viewport(db, sqlite, cells=None):
    start = time.perf_counter()
    if sqlite:
        db.execute("CREATE VIRTUAL TABLE boxes USING rtree(id, y0, y1, x0, x1)")
        db.execute("INSERT INTO boxes SELECT id,lat,lat,lon,lon FROM items")
        # Every coordinate is exactly representable in float32.
        sql = "SELECT id FROM boxes WHERE y1>=? AND y0<=? AND x1>=? AND x0<=? ORDER BY id"
    else:
        db.execute("CREATE INDEX coords ON items(lat,lon)")
        sql = "SELECT id FROM items WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ? ORDER BY id"
    db.commit()
    build = time.perf_counter() - start
    print("index s", round(build, 4), flush=True)
    edge = 7 if cells is None else 8
    for api in (["cursor"] if sqlite else ["cursor", "column"]):
        samples = []
        for i in range(1001):
            y, x = i * 31 % 993, i * 53 % 993
            bounds = ((y-500)/8, (y-500+edge)/8, (x-500)/4, (x-500+edge)/4)
            start = time.perf_counter()
            if api == "column":
                rows = db.query_column(sql, bounds)
            else:
                rows = [r[0] for r in db.execute(sql, bounds)]
            samples.append(time.perf_counter()-start)
            if cells is None:
                expected = [(y+j)*1000+x+k for j in range(8) for k in range(8)]
            else:
                expected = sorted(cells[y:y+8, x:x+8].ravel().tolist())
            if rows != expected:
                raise ValueError(f"viewport mismatch at {bounds}")
        print(api, "viewport us", round(statistics.median(samples[1:])*1e6, 2), flush=True)


def exact_scan(db, query):
    cur = db.execute("SELECT id,embedding FROM items")
    candidates = []
    while rows := cur.fetchmany(CHUNK):
        matrix = np.frombuffer(b"".join(row[1] for row in rows), dtype="<f4").reshape(-1, DIMS)
        delta = matrix - query
        distances = np.einsum("ij,ij->i", delta, delta)
        for i in np.argsort(distances, kind="stable")[:10]:
            candidates.append((distances[i], rows[i][0]))
    return [i for _, i in sorted(candidates)[:10]]


def search(db, sqlite):
    rng = np.random.default_rng(123)
    pages, samples = [], []
    for _ in range(6):
        query = rng.integers(-127, 128, DIMS).astype("<f4")
        start = time.perf_counter()
        if sqlite:
            ids = exact_scan(db, query)
        else:
            sql = "SELECT id FROM VEC_SEARCH('items','embedding',?,10,'l2','flat') ORDER BY _vec_rank"
            ids = [row[0] for row in db.execute(sql, (query.tobytes(),))]
        samples.append(time.perf_counter()-start)
        pages.append(ids)
    print("exact top ten ms", round(statistics.median(samples[1:])*1000, 3), flush=True)
    return pages


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=pathlib.Path)
    parser.add_argument("--reuse", action="store_true")
    parser.add_argument("--skip-json", action="store_true", help="compare only packed imports and SQLite")
    args = parser.parse_args()
    if not args.reuse:
        generate(args.directory)
    print("SQLite", sqlite3.sqlite_version, "NumPy", np.__version__, "tinySQL", tinysql.engine_version())
    scatter = scattered_points(args.directory)
    modes = ("sqlite", "packed") if args.skip_json else ("sqlite", "packed", "json")
    for layout, name in [(POINT, "points.bin"), (POINT, "scatter.bin"), (VECTOR, "vectors.bin")]:
        for mode in modes:
            sqlite = mode == "sqlite"
            with closing(sqlite3.connect(":memory:") if sqlite else tinysql.connect()) as db:
                load(db, args.directory / name, layout, mode)
                if layout is POINT:
                    viewport(db, sqlite, scatter if name == "scatter.bin" else None)
                else:
                    pages = search(db, sqlite)
                    if sqlite:
                        expected = pages
                    elif pages != expected:
                        raise ValueError("top ten mismatch")


if __name__ == "__main__":
    main()

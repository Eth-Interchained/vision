"""Reproduction + verification for the governance-wallet hang fix.

Builds a synthetic index with a mega-address (600k txs, 500k utxos) and:
  1. measures OLD GROUP-BY page query vs NEW streaming address_txs
  2. proves reads no longer head-of-line block: a heavy aggregate runs while
     small reads on OTHER addresses complete fast in parallel
  3. proves utxos are bounded now
  4. proves correctness: NEW address_txs page == OLD query's page
Run: python3 tests/test_governance_fix.py (from backend/)
"""

import asyncio, os, random, sqlite3, sys, time

DB = "/tmp/vision_test.db"
MEGA = "itc1qmegaaddress"
SMALL = "itc1qsmalladdress"
N_TXS = 600_000
N_UTXOS = 500_000

os.environ["SQLITE_DB_PATH"] = DB
os.environ.setdefault("VISION_READ_POOL", "4")

def build_db():
    if os.path.exists(DB):
        os.remove(DB)
    conn = sqlite3.connect(DB)
    conn.executescript("""
    CREATE TABLE address_txs (address TEXT NOT NULL, txid TEXT NOT NULL,
      height INTEGER NOT NULL, direction TEXT NOT NULL, value INTEGER NOT NULL,
      block_time INTEGER, PRIMARY KEY (address, txid, direction));
    CREATE TABLE utxos (txid TEXT NOT NULL, vout INTEGER NOT NULL,
      address TEXT NOT NULL, value INTEGER NOT NULL, height INTEGER NOT NULL,
      PRIMARY KEY (txid, vout));
    CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL, expires_at REAL);
    CREATE TABLE zsets (name TEXT NOT NULL, member TEXT NOT NULL, score REAL NOT NULL DEFAULT 0, PRIMARY KEY (name, member));
    CREATE TABLE sets (name TEXT NOT NULL, member TEXT NOT NULL, PRIMARY KEY (name, member));
    CREATE INDEX idx_addrtx_addr_height ON address_txs(address, height DESC);
    -- Must mirror app/sqlite_store.py _SCHEMA: this covering index is what
    -- lets streaming pagination read in (height DESC, txid) order with no
    -- sort step. Without it the new path is no faster than the old one.
    CREATE INDEX idx_addrtx_addr_height_txid ON address_txs(address, height DESC, txid);
    CREATE INDEX idx_utxos_address ON utxos(address);
    """)
    conn.execute("PRAGMA journal_mode=WAL")
    rng = random.Random(42)
    rows = []
    for i in range(N_TXS):
        h = i + 1
        rows.append((MEGA, f"tx{i:07d}", h, "in", 10301990, 1700000000 + h * 60))
        if rng.random() < 0.01:  # occasional spend leg
            rows.append((MEGA, f"tx{i:07d}", h, "out", 5000000, 1700000000 + h * 60))
        if len(rows) >= 50000:
            conn.executemany("INSERT INTO address_txs VALUES (?,?,?,?,?,?)", rows)
            rows = []
    conn.executemany("INSERT INTO address_txs VALUES (?,?,?,?,?,?)", rows)
    conn.executemany(
        "INSERT INTO address_txs VALUES (?,?,?,?,?,?)",
        [(SMALL, f"stx{i}", 100 + i, "in", 1000, 1700000000) for i in range(20)],
    )
    conn.executemany(
        "INSERT INTO utxos VALUES (?,?,?,?,?)",
        [(f"tx{i:07d}", 0, MEGA, 10301990, i + 1) for i in range(N_UTXOS)],
    )
    conn.executemany(
        "INSERT INTO utxos VALUES (?,?,?,?,?)",
        [(f"stx{i}", 0, SMALL, 1000, 100 + i) for i in range(20)],
    )
    conn.commit()
    conn.close()
    print(f"built {DB}: {N_TXS} mega txs, {N_UTXOS} mega utxos")

def old_group_by_page(limit=100, offset=0):
    conn = sqlite3.connect(DB)
    t0 = time.perf_counter()
    cur = conn.execute("""
        SELECT txid, MAX(height) AS h, MAX(block_time) AS bt,
               COALESCE(SUM(CASE WHEN direction='in' THEN value END),0),
               COALESCE(SUM(CASE WHEN direction='out' THEN value END),0)
        FROM address_txs WHERE address=? GROUP BY txid ORDER BY h DESC, txid
        LIMIT ? OFFSET ?""", (MEGA, limit, offset))
    rows = cur.fetchall()
    dt = time.perf_counter() - t0
    conn.close()
    return rows, dt

async def main():
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from app.sqlite_store import get_db, StoreTimeout  # noqa

    db = get_db()

    # Warm up: the FIRST store call builds the read pool (opens N connections,
    # applies schema/migrations). Measuring that as query latency understates
    # the fix by ~280ms — it is one-time startup cost, not per-request cost.
    await db.address_txs(SMALL, limit=1)

    # 1. OLD vs NEW page-1 latency
    old_rows, old_dt = old_group_by_page()
    t0 = time.perf_counter()
    new_rows = await db.address_txs(MEGA, limit=100, offset=0)
    new_dt = time.perf_counter() - t0
    print(f"[1] page-1 latency  OLD group-by: {old_dt*1000:.0f}ms   NEW streaming: {new_dt*1000:.0f}ms")
    assert new_dt < old_dt, "new path should be faster"

    # 4. correctness: same page content
    old_norm = [(r[0], r[1], r[2], int(r[3]), int(r[4])) for r in old_rows]
    new_norm = [(r["txid"], r["height"], r["block_time"], r["in_sats"], r["out_sats"]) for r in new_rows]
    assert old_norm == new_norm, f"page mismatch!\nold[0]={old_norm[0]}\nnew[0]={new_norm[0]}"
    print(f"[4] correctness: NEW page-1 == OLD page-1 ({len(new_norm)} rows) ✓")

    # offset paging correctness
    old_rows2, _ = old_group_by_page(limit=50, offset=137)
    new_rows2 = await db.address_txs(MEGA, limit=50, offset=137)
    assert [(r[0]) for r in old_rows2] == [r["txid"] for r in new_rows2], "offset page mismatch"
    print("[4b] offset=137 page matches ✓")

    # 2. head-of-line: heavy aggregate + 20 small reads in parallel
    async def heavy():
        t = time.perf_counter()
        n = await db.address_tx_count(MEGA)  # COUNT DISTINCT over 600k rows
        return n, time.perf_counter() - t

    async def small():
        t = time.perf_counter()
        await db.address_txs(SMALL, limit=10)
        return time.perf_counter() - t

    t0 = time.perf_counter()
    results = await asyncio.gather(heavy(), *[small() for _ in range(20)])
    (count, heavy_dt), small_dts = results[0], results[1:]
    print(f"[2] heavy count={count} took {heavy_dt*1000:.0f}ms; "
          f"20 small reads max {max(small_dts)*1000:.0f}ms avg {sum(small_dts)/len(small_dts)*1000:.0f}ms (in parallel)")
    assert max(small_dts) < heavy_dt or max(small_dts) < 0.5, "small reads blocked behind heavy read!"

    # cached second call
    t0 = time.perf_counter()
    await db.address_tx_count(MEGA)
    print(f"[2b] cached tx_count: {(time.perf_counter()-t0)*1000:.1f}ms")

    # 3. bounded utxos
    t0 = time.perf_counter()
    utxos = await db.address_utxos(MEGA, limit=100)
    total = await db.address_utxo_count(MEGA)
    dt = time.perf_counter() - t0
    assert len(utxos) == 100 and total == N_UTXOS
    assert utxos[0]["height"] == N_UTXOS  # newest first
    print(f"[3] utxos bounded: 100 of {total} in {dt*1000:.0f}ms, newest-first ✓")

    # balance path
    t0 = time.perf_counter()
    bal, recv = await db.address_balance(MEGA)
    print(f"[5] balance {bal} received {recv} in {(time.perf_counter()-t0)*1000:.0f}ms")
    assert bal == N_UTXOS * 10301990

    print("\nALL CHECKS PASSED")

if __name__ == "__main__":
    build_db()
    asyncio.run(main())
    # aiosqlite's per-connection threads keep the interpreter alive after the
    # loop closes; exit explicitly so the suite doesn't appear to hang.
    os._exit(0)

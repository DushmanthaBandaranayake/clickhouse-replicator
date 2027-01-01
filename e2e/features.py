#!/usr/bin/env python3
"""
End-to-end test of what the replicator promises: creating, mapping and overwriting tables, following inserts and
updates, TTL, finding and repairing damage, wrong insert times, load profiles, outages and restarts, and leaving the
source alone.

    python3 e2e/features.py --clickhouse /usr/bin/clickhouse
"""
import glob, os, sys, time
import common

args = common.arguments(__doc__, 22000).parse_args()
lab = common.Lab(args)
source, destination = lab.source, lab.destination
failed = []


def check(what, ok, detail=None):
    print(f"{'ok' if ok else 'FAILED':7} {what}" + ("" if ok or detail is None else f": {detail}"), flush=True)
    if not ok:
        failed.append(what)


def insert(table, rows=1000, seconds=3600, insert_time=None):
    """Adds rows with event times spread over the last seconds. Without insert_time, the column's default applies."""
    start = f"now64(6) - toIntervalSecond({seconds}) + toIntervalMicrosecond(toInt64(number * {seconds * 1e6 / rows}))"
    column, value = ((INSERT_TIME.get(table, "__insertTime") + ", "), insert_time + ", ") if insert_time else ("", "")
    source.query(f"INSERT INTO {table} ({column}{COLUMNS[table]}) SELECT {value}{VALUES[table].format(time=start)} FROM numbers({rows})")


def insert_misdated(table):
    """Adds rows whose insert time cannot be right."""
    for wrong in ("toDateTime64('2200-05-01 00:00:00', 6)", "toDateTime64('2299-12-31 23:59:59.999999', 6)", "now64(6) + toIntervalDay(3)",
                  "toDateTime64(0, 6)", "toDateTime64('1900-01-01 00:00:00', 6)"):
        insert(table, 10, 3 * DAY, wrong)


def compare_now(table, kind):
    """Presses the button on the dashboard and waits for the result."""
    time.sleep(1)  # results are told apart by the second in which they finished
    began = int(time.time())
    replicator.press("check", table=table, kind=kind)
    return next(t for t in replicator.wait_for(f"check of {table}", lambda s: any(
        t["name"] == table and t["state"] == "UP_TO_DATE" and t["lastCheck"] and t["lastCheck"]["finishedAt"] >= began for t in s["tables"]))["tables"]
        if t["name"] == table)["lastCheck"]


def transferred():
    line = next(l for l in replicator.get("/actuator/prometheus").splitlines() if l.startswith("replicator_transferred_bytes_total"))
    return float(line.split()[-1])


COLUMNS = {"e2e.big": "timestamp, pair, price, note", "e2e.small": "timestamp, id, status", "e2e.expiring": "timestamp, id",
           "e2e.by_day": "day, id, value", "e2e.keyless": "id, tags", "e2e.mapped": "timestamp, a, b, c, dropped", "e2e.occupied": "timestamp, id", "e2e.same_time": "timestamp, id"}
VALUES = {"e2e.big": "{time}, ['EURUSD', 'GBPUSD'][1 + rand(1) % 2], rand64(2) / 1e12, if(rand(3) % 4 = 0, NULL, hex(rand64(4)))",
          "e2e.small": "{time}, number, 'NEW'", "e2e.expiring": "{time}, number", "e2e.by_day": "toDate({time}), number, rand(1)",
          "e2e.keyless": "rand64(1), [NULL, toString(rand(2))]", "e2e.mapped": "{time}, rand(1), hex(rand(2)), rand(3) / 7, 'x'", "e2e.occupied": "{time}, number", "e2e.same_time": "{time}, 1"}
INSERT_TIME = {"e2e.keyless": "created"}
SAME = {"e2e.mapped": "toUnixTimestamp64Micro(__insertTime), timestamp, toUInt64(a), b, c"}
CREATED = ["e2e.big", "e2e.small", "e2e.expiring", "e2e.by_day", "e2e.keyless", "e2e.same_time"]
DAY = 86400


def all_same(tables):
    lasting = f"timestamp + toIntervalHour(3) > toDateTime({int(time.time()) + 60})"  # not now(), which would be later on the second server
    return all([lab.same(table, SAME.get(table, "*"), lasting if table == "e2e.expiring" else "1") for table in tables])


def configuration(overwrite=()):
    return {"source": {"url": f"http://127.0.0.1:{source.port}"}, "destination": {"url": f"http://127.0.0.1:{destination.port}"},
            "sourceSettings": {"readonly": "0"}, "safetyLag": "1s", "chunkRows": 40_000, "smallTableRows": 100_000, "schedule": [], "defaultProfile": "test",
            "tables": [{"name": table, "overwriteExisting": table in overwrite, "insertTimeColumn": INSERT_TIME.get(table, "__insertTime")} for table in COLUMNS],
            "profiles": {"test": {"parallelChunks": 3, "sourceThreads": 2, "syncEvery": "1s", "checks": "NONE"},
                         "slow": {"parallelChunks": 3, "sourceThreads": 1, "syncEvery": "1s", "checks": "NONE", "maxMBps": 1},
                         "rare": {"parallelChunks": 3, "sourceThreads": 2, "syncEvery": "1h", "checks": "NONE"},
                         "off": {"backfill": False, "syncEvery": "0s", "checks": "NONE"}}}


replicator = common.Replicator(lab, args.port + 5, configuration())
twin = None
try:
    source.query("CREATE DATABASE e2e"), destination.query("CREATE DATABASE e2e")
    insert_time = "__insertTime DateTime64(6) DEFAULT now64()"
    source.query(f"""CREATE TABLE e2e.big (timestamp DateTime64(3), {insert_time}, pair LowCardinality(String), price Float64, note Nullable(String))
        ENGINE = MergeTree PARTITION BY toYYYYMM(timestamp) ORDER BY (pair, timestamp) TTL toDate(timestamp) + toIntervalDay(30)""")
    source.query(f"CREATE TABLE e2e.small (timestamp DateTime, {insert_time}, id UInt64, status String) ENGINE = MergeTree PARTITION BY toYYYYMMDD(timestamp) ORDER BY timestamp")
    source.query(f"CREATE TABLE e2e.expiring (timestamp DateTime, {insert_time}, id UInt64) ENGINE = MergeTree ORDER BY timestamp TTL timestamp + toIntervalHour(3)")
    source.query(f"CREATE TABLE e2e.by_day (day Date, {insert_time}, id UInt64, value UInt32) ENGINE = MergeTree ORDER BY (day, id)")
    source.query("CREATE TABLE e2e.keyless (id UInt64, created DateTime DEFAULT now(), tags Array(Nullable(String))) ENGINE = MergeTree ORDER BY id")
    source.query(f"CREATE TABLE e2e.same_time (timestamp DateTime, {insert_time}, id UInt8) ENGINE = MergeTree ORDER BY timestamp")
    source.query(f"CREATE TABLE e2e.mapped (timestamp DateTime, {insert_time}, a UInt32, b String, c Float64, dropped String) ENGINE = MergeTree ORDER BY timestamp")
    destination.query(f"CREATE TABLE e2e.mapped (c Float64, extra String DEFAULT 'x', a UInt64, b String, {insert_time}, timestamp DateTime) ENGINE = MergeTree ORDER BY (a, timestamp)")
    for server in (source, destination):
        server.query(f"CREATE TABLE e2e.occupied (timestamp DateTime, {insert_time}, id UInt64) ENGINE = MergeTree ORDER BY timestamp")
    destination.query("INSERT INTO e2e.occupied SELECT now(), if(number = 0, toDateTime64('2200-05-01 00:00:00', 6), now64()), number FROM numbers(777)")
    source.query("SYSTEM STOP MERGES e2e.expiring")  # keeps the expired rows on this side
    insert("e2e.big", 300_000, 20 * DAY), insert("e2e.small", 50_000, 5 * DAY), insert("e2e.expiring", 60_000, 4 * 3600)
    insert("e2e.by_day", 200_000, 40 * DAY), insert("e2e.keyless", 30_000), insert("e2e.mapped", 90_000, 10 * DAY), insert("e2e.occupied", 5_000)
    insert("e2e.same_time", 200_000, 6000)
    for table in ("e2e.big", "e2e.small", "e2e.by_day", "e2e.keyless"):
        insert_misdated(table)

    print("--- Dry run")
    dry_run = replicator.run("--check")
    output = dry_run.communicate(timeout=60)[0]
    check("a problem with one table fails the dry run", dry_run.returncode == 1 and "FAILED  e2e.occupied" in output and "overwriteExisting" in output, output)
    check("the other tables pass", output.count("OK      e2e.") == 7, output)
    check("the dry run changes nothing", destination.query("SELECT count() FROM system.tables WHERE database IN ('e2e', 'replicator')") == "2")

    print("--- Initial copy")
    replicator.start()
    others = [table for table in COLUMNS if table != "e2e.occupied"]
    replicator.wait_until_quiet(tables=others)
    check("all rows are copied", all_same(others))
    check("tables are created with the same definition", all(source.query(f"SHOW CREATE TABLE {t}") == destination.query(f"SHOW CREATE TABLE {t}") for t in CREATED))
    check("a column that only the destination has gets its default", destination.query("SELECT DISTINCT extra FROM e2e.mapped") == "x")
    check("differing columns are reported", len(replicator.table("e2e.mapped")["warnings"]) == 2, replicator.table("e2e.mapped")["warnings"])
    occupied = replicator.table("e2e.occupied")
    check("existing rows stay without permission to delete them", occupied["state"] == "BLOCKED" and "777 rows" in occupied["problem"]
          and destination.query("SELECT count() FROM e2e.occupied") == "777", occupied)
    big = replicator.table("e2e.big")
    check("large tables are cut into chunks", destination.query("SELECT uniqExact(number) FROM replicator.chunks WHERE table = 'e2e.big' AND kind = 'INITIAL'") > "5")

    print("--- Stop, missed rows, restart")
    began = time.time()
    code = replicator.stop()
    destination.query("CREATE TABLE replicator.staging_of_somebody_else (x UInt8) ENGINE = MergeTree ORDER BY x")
    check("stops quickly when asked", code == 143 and time.time() - began < 15, f"code {code} after {time.time() - began:.0f} s")
    for table in COLUMNS:
        insert(table, 5_000, 3 * DAY if table != "e2e.expiring" else 1800)
    destination.query("INSERT INTO e2e.occupied (timestamp, id) SELECT now(), 777")
    replicator.configure(configuration(overwrite=["e2e.occupied"]))
    replicator.start()
    replicator.wait_until_quiet(tables=others)
    problem = replicator.table("e2e.occupied")["problem"] or ""
    check("a table with newer rows than the source is never replaced", "mixed up" in problem and destination.query("SELECT count() FROM e2e.occupied") == "778", problem)
    time.sleep(1 - time.time() % 1)  # so that the replicator looks in the same second in which the rows are inserted
    insert("e2e.occupied")
    replicator.press("retry", table="e2e.occupied")
    replicator.wait_until_quiet()
    kept = destination.query("SELECT name FROM system.tables WHERE database = 'e2e' AND name LIKE 'occupied_replaced%'")
    check("the rows that were replaced are still there in another table", kept and destination.query(f"SELECT count() FROM e2e.{kept}") == "778", kept)
    check("rows inserted during the downtime are copied, and permitted overwriting works", all_same(COLUMNS))
    replicator.stop()
    replicator.start()
    status = replicator.wait_until_quiet()
    check("the permission has no effect after the first run", not any("_replaced_" in e["message"] for e in status["events"]) and all_same(["e2e.occupied"]))

    print("--- Rows with the same insert time")
    check("one large insert is cut into chunks by event time", int(source.query("SELECT max(c) FROM (SELECT count() AS c FROM e2e.same_time GROUP BY __insertTime)")) >= 100_000
          and int(destination.query("SELECT uniqExact(number) FROM replicator.chunks WHERE table = 'e2e.same_time' AND kind = 'INITIAL'")) >= 5)
    # Three rows for every microsecond of two seconds, two of them completely identical. Wherever a cut falls, it hits three rows.
    began = int(source.query("SELECT toUnixTimestamp64Micro(now64(6))")) + 5_000_000
    end = began + 2_000_000
    source.query(f"""INSERT INTO e2e.same_time (timestamp, __insertTime, id)
        SELECT now(), fromUnixTimestamp64Micro(toInt64({began} + intDiv(number, 3))), number % 2 FROM numbers(6000000)""")
    replicator.wait_for("the end of these two seconds", lambda s: int(destination.query("SELECT max(inserted_to) FROM replicator.chunks WHERE table = 'e2e.same_time'")) > end)
    replicator.wait_until_quiet()
    cuts = destination.query(f"SELECT DISTINCT inserted_to FROM replicator.chunks WHERE table = 'e2e.same_time' AND inserted_to >= {began} AND inserted_to < {end}").split()
    at_cuts = destination.query(f"SELECT count() FROM e2e.same_time WHERE toUnixTimestamp64Micro(__insertTime) IN ({', '.join(cuts) or 0})")
    wrong = destination.query(f"""SELECT count(), countIf(n < 3), countIf(n > 3) FROM (SELECT count() AS n FROM e2e.same_time
        WHERE __insertTime >= fromUnixTimestamp64Micro({began}) AND __insertTime < fromUnixTimestamp64Micro({end}) GROUP BY __insertTime)""")
    check("cuts right at rows with the same insert time neither lose nor double any", cuts and int(at_cuts) == 3 * len(cuts) and wrong == "2000000\t0\t0" and all_same(["e2e.same_time"]),
          f"{len(cuts)} cuts, {at_cuts} rows there; insert times, with too few rows, with too many: {wrong}")
    check("without needing a repair", replicator.table("e2e.same_time")["lastCheck"] is None)
    source.query("INSERT INTO e2e.same_time SELECT now() - 5000, (SELECT min(__insertTime) FROM e2e.same_time), 1 FROM numbers(1000)")
    replicator.wait_until_quiet()
    late = not all_same(["e2e.same_time"])
    result = compare_now("e2e.same_time", "COUNTS")
    check("the rest of an insert that shows up too late is found by a check", late and result["different"] == 1 and result["unresolved"] == 0 and all_same(["e2e.same_time"]), result)

    print("--- Updates")
    for table, change in (("small", "status = 'DONE' WHERE id % 1000 = 7"), ("big", "price = price + 1 WHERE cityHash64(timestamp) % 1000 = 7")):
        source.query(f"ALTER TABLE e2e.{table} UPDATE {change}")
    replicator.wait_for("update of the small table", lambda s: any(t["name"] == "e2e.small" and t["lastCheck"] and t["lastCheck"]["different"] > 0 and not t["updatesPending"] for t in s["tables"]))
    check("updated rows of a small table follow by themselves", all_same(["e2e.small"]))
    check("updates of a large table are waiting", replicator.table("e2e.big")["updatesPending"])
    result = compare_now("e2e.big", "FULL")
    check("a full check corrects them", result["different"] > 0 and result["unresolved"] == 0 and all_same(["e2e.big"]), result)
    check("nothing is waiting any more", not replicator.table("e2e.big")["updatesPending"])
    # ClickHouse numbers the updates of a table. The numbers start again when the table is rebuilt.
    number = "SELECT max(toUInt64OrZero(extract(mutation_id, '[0-9]+'))) FROM system.mutations WHERE database = 'e2e' AND table = 'small'"
    for _ in range(30):
        source.query("ALTER TABLE e2e.small UPDATE status = 'NEVER' WHERE 0")
    replicator.wait_until_quiet()
    before = int(source.query(number))
    source.query("CREATE TABLE e2e.small_rebuilt AS e2e.small"), source.query("INSERT INTO e2e.small_rebuilt SELECT * FROM e2e.small")
    source.query("EXCHANGE TABLES e2e.small AND e2e.small_rebuilt"), source.query("DROP TABLE e2e.small_rebuilt SYNC")
    source.query("ALTER TABLE e2e.small UPDATE status = 'AFTER' WHERE id % 1000 = 8")
    replicator.wait_until_quiet()
    after = int(source.query(number))
    check("updates are still noticed after the source table was rebuilt", after < before and all_same(["e2e.small"]), f"update numbers {before}, then {after}")

    print("--- Damage on the destination")
    hour = "toStartOfHour(timestamp) = toStartOfHour(now() - toIntervalHour({}))"
    for table in ("e2e.big", "e2e.small"):
        destination.query(f"DELETE FROM {table} WHERE {hour.format(50)}")
        destination.query(f"INSERT INTO {table} SELECT * FROM {table} WHERE {hour.format(60)}")
    destination.query(f"ALTER TABLE e2e.big UPDATE price = 0 WHERE {hour.format(70)}")
    result = compare_now("e2e.big", "COUNTS")
    check("comparing row counts repairs missing and doubled rows", result["different"] == 2 and result["unresolved"] == 0, result)
    result = compare_now("e2e.big", "FULL")
    check("comparing contents repairs changed values", result["different"] == 1 and result["unresolved"] == 0 and all_same(["e2e.big"]), result)
    result = compare_now("e2e.small", "FULL")
    check("small tables are repaired, too", result["different"] > 0 and result["unresolved"] == 0 and all_same(["e2e.small"]), result)

    print("--- Wrong insert times")
    for table in ("e2e.big", "e2e.small"):
        insert_misdated(table)
        result, warnings = compare_now(table, "COUNTS"), replicator.table(table)["warnings"]
        check(f"rows with a wrong insert time are found by a check, and {table} shows a warning", result["unresolved"] == 0 and all_same([table])
              and len(warnings) == 1 and "60 rows on the source have a wrong __insertTime" in warnings[0], (result, warnings))
    # Rows dated in the future are on the destination before their time. When it comes, they must neither be copied twice
    # nor get lost. The source has them in parts that are too old to be read for new rows, and in others that are not.
    replicator.stop()
    now = int(source.query("SELECT toUnixTimestamp64Micro(now64(6))"))
    passed, coming = now, now + 12_000_000

    def insert_ahead(*servers):
        for server in servers:
            server.query(f"""INSERT INTO e2e.same_time SELECT toDateTime({now // 1_000_000} - number),
                fromUnixTimestamp64Micro(toInt64(if(number % 2, {passed}, {coming}))), 1 FROM numbers(1000)""")

    insert_ahead(source, destination)
    source.query("DETACH TABLE e2e.same_time")
    for part in glob.glob(source.dir + "/data/store/*/*/all_*"):
        os.utime(part, (time.time() - DAY, time.time() - DAY))
    source.query("ATTACH TABLE e2e.same_time"), source.query("SYSTEM STOP MERGES e2e.same_time")
    insert_ahead(source, destination), insert_ahead(source)
    replicator.start()
    replicator.wait_for("the time of these rows", lambda s: int(destination.query("SELECT max(inserted_to) FROM replicator.chunks WHERE table = 'e2e.same_time'")) > coming)
    replicator.wait_until_quiet()
    check("rows that were copied ahead of their time are neither doubled nor lost when it comes", all_same(["e2e.same_time"]))
    source.query("SYSTEM START MERGES e2e.same_time")

    print("--- TTL")
    destination.query("OPTIMIZE TABLE e2e.expiring FINAL")
    expired = "SELECT countIf(timestamp + toIntervalHour(3) < now() - 60) FROM e2e.expiring"
    check("the destination deletes expired rows by itself", source.query(expired) != "0" and destination.query(expired) == "0")
    result = compare_now("e2e.expiring", "FULL")
    check("that does not count as a difference", result["different"] == 0 and result["extraRows"] == 0 and all_same(["e2e.expiring"]), result)

    print("--- Pause, load profiles")
    replicator.press("pause", paused="true")
    time.sleep(1.5)
    before = destination.query("SELECT count() FROM e2e.small")
    insert("e2e.small", 100)
    time.sleep(4)
    check("nothing is copied while paused", destination.query("SELECT count() FROM e2e.small") == before)
    replicator.press("profile", name="off")
    replicator.press("pause", paused="false")
    time.sleep(4)
    check("a profile can stop copying as well", destination.query("SELECT count() FROM e2e.small") == before)
    replicator.press("profile", name="rare")
    replicator.press("retry", table="e2e.big")
    time.sleep(1.5)
    replicator.press("profile", name="slow")  # its interval applies at once, although the last one said an hour
    insert("e2e.big", 400_000, 6 * DAY)
    replicator.wait_for("transfer", lambda s: any(t["active"] and t["name"] == "e2e.big" for t in s["tables"]))
    time.sleep(1)
    began, first = time.time(), transferred()
    time.sleep(5)
    speed = (transferred() - first) / (time.time() - began) / 1e6
    check("the rate limit holds", 0.7 < speed < 1.2, f"{speed:.2f} MB/s instead of 1")
    replicator.press("profile", name="")
    replicator.wait_until_quiet(30)
    check("everything follows afterwards", all_same(["e2e.big", "e2e.small"]))

    with open(replicator.dir + "/replicator.log") as log:
        failures = [line[:300] for line in log if " failed" in line]
    check("up to here, nothing had to be tried twice", not failures, failures)

    print("--- Outage of the destination")
    events = len(replicator.status()["events"])
    destination.kill()
    insert("e2e.big", 5_000)
    status = replicator.wait_for("report of the outage", lambda s: s["problem"])
    check("the dashboard names the server", "destination" in status["problem"], status["problem"])
    time.sleep(12)
    warnings = [e["message"] for e in replicator.status()["events"][:-events or None] if e["level"] == "warning"]
    check("an outage does not flood the event list", 0 < len(warnings) <= 10, warnings)
    destination.start()
    status = replicator.wait_until_quiet(60)
    check("copying goes on by itself", status["problem"] is None and all_same(["e2e.big"]), status["problem"])

    print("--- Mistakes")
    source.query(f"CREATE TABLE e2e.broken (timestamp DateTime, {insert_time}, noise String) ENGINE = MergeTree ORDER BY timestamp")
    source.query("INSERT INTO e2e.broken (timestamp, noise) SELECT now() - 1000000 + number, randomString(100) FROM numbers(500000)")
    os.truncate(source.query("SELECT path FROM system.parts WHERE database = 'e2e' AND table = 'broken'") + "noise.bin", 40_000_000)
    twin = common.Replicator(lab, args.port + 7, {**configuration(), "tables": [{"name": "e2e.broken"}], "chunkRows": 1_000_000, "stateDatabase": "twin"})
    twin.start()
    problem = twin.wait_for("report of the broken file", lambda s: s["tables"][0]["problem"])["tables"][0]["problem"]
    check("if reading fails halfway on the source, the dashboard says so and why", problem.startswith("The source reported: Code: ") and "while reading column noise" in problem, problem)
    twin.process.kill()
    second = replicator.run()
    check("a second instance does not start", second.wait(30) == 1)
    replicator.stop()
    destination.query("DROP TABLE e2e.by_day")
    destination.query("ALTER TABLE replicator.chunks DELETE WHERE table = 'e2e.big'")
    replicator.configure(configuration(overwrite=["e2e.big"]))
    replicator.start()
    status = replicator.wait_until_quiet(tables=[t for t in COLUMNS if t != "e2e.by_day"])
    check("a table can be copied again from the start", any("_replaced_" in e["message"] and e["table"] == "e2e.big" for e in status["events"]) and all_same(["e2e.big"]))
    check("the checks of the old copy do not count for the new one", replicator.table("e2e.big")["lastCheck"] is None)
    lost = replicator.table("e2e.by_day")
    check("a lost destination table is reported", lost["state"] == "BLOCKED" and "gone" in lost["problem"], lost)
    check("a table with a problem does not stop the others", all(t["state"] == "UP_TO_DATE" for t in status["tables"] if t["name"] != "e2e.by_day"))

    print("--- Monitoring")
    metrics = replicator.get("/actuator/prometheus")
    names = ["replicator_transferred_bytes_total", "replicator_rows_copied_total", "replicator_ready", "replicator_lag_seconds", "replicator_initial_rows_left",
             "replicator_chunks_failing", "replicator_differences_unresolved"]
    check("metrics are exported", all(f"\n{name}{{" in metrics for name in names[1:]) and names[0] in metrics, metrics[:2000])
    check("health is reported", '"UP"' in replicator.get("/actuator/health"))
    check("tables of others are left alone", destination.query("SELECT count() FROM system.tables WHERE name = 'staging_of_somebody_else'") == "1")
    leftover = destination.query("SELECT countIf(match(name, '_[0-9]{13}$')), count() FROM system.tables WHERE database = 'replicator' AND name LIKE 'staging%'").split()
    check("scratch tables of earlier runs are removed", 0 < int(leftover[0]) == int(leftover[1]) - 1 < 20, leftover)
    check("scratch tables are left empty", destination.query("SELECT sum(total_rows) FROM system.tables WHERE database = 'replicator' AND name LIKE 'staging%'") == "0")

    print("--- Safety of the source")
    check("nothing but reading was ever sent to the source", lab.only_read_from_source())
    replicator.stop()

    def refused(statement):
        try:
            source.query(statement, readonly=2)
        except RuntimeError as e:
            return "Cannot execute query in readonly mode" in str(e)

    changes = ["DROP TABLE e2e.big", "TRUNCATE TABLE e2e.big", "DELETE FROM e2e.big WHERE 1", "ALTER TABLE e2e.big DELETE WHERE 1", "ALTER TABLE e2e.big UPDATE price = 0 WHERE 1",
               "ALTER TABLE e2e.big DROP PARTITION '202612'", "INSERT INTO e2e.big SELECT * FROM e2e.big", "RENAME TABLE e2e.big TO e2e.gone", "OPTIMIZE TABLE e2e.big FINAL"]
    check("the source would refuse any change that is sent the same way", all([refused(statement) for statement in changes]))

    def contents():
        return source.query("SELECT name, uuid FROM system.tables WHERE database = 'e2e' ORDER BY name"), [
            source.query(f"SELECT count(), sum(sipHash64(formatRowNoNewline('RowBinary', *))) FROM {table}") for table in COLUMNS]

    before, config = contents(), configuration(overwrite=COLUMNS)
    config["destination"] = config["source"]
    twin = common.Replicator(lab, args.port + 6, config)
    twin.start()
    status = twin.wait_for("refusal", lambda s: s["problem"])
    check("refuses to copy a server onto itself", "same server" in status["problem"], status["problem"])
    twin.process.kill()
    config = configuration(overwrite=COLUMNS)
    config["source"], config["destination"], config["stateDatabase"] = config["destination"], config["source"], "swapped"
    twin = common.Replicator(lab, args.port + 8, config)
    twin.start()
    status = twin.wait_for("refusal", lambda s: all(t["state"] == "BLOCKED" for t in s["tables"]))
    check("if the servers are entered the wrong way round, no table is replaced", all("mixed up" in t["problem"] or "does not exist on the source" in t["problem"] for t in status["tables"]),
          [t["problem"] for t in status["tables"]])
    check("all tables of the source are as before", contents() == before)
except SystemExit as e:
    check(str(e), False)
finally:
    for instance in (replicator, twin):
        if instance and instance.process:
            instance.process.kill()
    lab.close(failed)
print("FAILED:\n  " + "\n  ".join(failed) if failed else "All passed")
sys.exit(bool(failed))

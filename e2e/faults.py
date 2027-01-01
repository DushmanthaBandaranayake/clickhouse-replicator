#!/usr/bin/env python3
"""
End-to-end test: replicates between two ClickHouse servers while things go wrong.

    python3 e2e/faults.py --clickhouse /usr/bin/clickhouse [--seed 1]

Both servers are reached through proxies that cut transfers, lose requests, lose the answers to statements that were
carried out, and kill the replicator right before or after such a statement. Meanwhile rows are inserted (some with old
timestamps, some with a wrong insert time), rows are updated, and both servers are killed once. Automatic checks are off
for the insert-only table, so that nothing hides a lost or doubled row. At the end, all rows on both sides must be the
same, and the log of the source must not show anything but reading. Only the rows with a wrong insert time may need a
check to arrive.
"""
import collections, os, random, re, signal, socket, sys, threading, time, urllib.parse
import common

args = common.arguments(__doc__, 21000)
args.add_argument("--seed", type=int, default=int(time.time()))
args.add_argument("--limit", type=int, default=150, help="seconds after which the test fails if some faults have not happened yet")
args = args.parse_args()
random.seed(args.seed)
faults_on, stopping, writers_done = threading.Event(), threading.Event(), threading.Event()
counts = collections.Counter()

STATEMENT_FAULTS = ["lose answer", "kill after", "lose request", "kill before"]
TRANSFER_FAULTS = ["end early", "cut", "kill during"]


def alternate(faults):
    """Lets every second statement pass, so that work goes on."""
    return [step for fault in faults for step in (fault, None)]


# What happens to the first statements of each kind. The test goes on until all of this has happened. "arrive late" means
# that the server carries out a statement seconds after the replicator has seen it fail.
SCRIPT = {(kind, "prices"): alternate(STATEMENT_FAULTS + ["arrive late"]) for kind in ("mark publishing", "move", "mark done")}
SCRIPT |= {("save first plan", "prices"): ["lose answer"], ("save plan", "prices"): alternate(STATEMENT_FAULTS), ("delete", "prices"): STATEMENT_FAULTS[:],
           ("transfer", "prices"): alternate(TRANSFER_FAULTS), ("replace", "orders"): alternate(STATEMENT_FAULTS + ["arrive late"])}


class Proxy:
    """Passes HTTP requests on, one per connection, unless it is told to misbehave."""

    KINDS = [("move", r"MOVE PARTITION"), ("replace", r"REPLACE PARTITION"), ("delete", r"DELETE FROM"), ("transfer", r"FORMAT Native"),
             ("mark done", r"INSERT INTO `replicator`.chunks.*'DONE'"), ("mark publishing", r"INSERT INTO `replicator`.chunks.*'PUBLISHING'"),
             ("save first plan", r"INSERT INTO `replicator`.chunks.*'INITIAL'"), ("save plan", r"INSERT INTO `replicator`.chunks.*'PENDING'"),
             ("save check", r"INSERT INTO `replicator`.checks")]
    script_lock = threading.Lock()

    def __init__(self, port, target):
        self.target = target
        listener = socket.create_server(("127.0.0.1", port), backlog=64)
        threading.Thread(target=self.accept, args=(listener,), daemon=True).start()

    def accept(self, listener):
        while True:
            client, _ = listener.accept()
            threading.Thread(target=self.serve, args=(client,), daemon=True).start()

    def serve(self, client):
        upstream = None
        try:
            stream = client.makefile("rb")
            head = self.head(stream)
            if not head:
                return
            length = re.search(rb"content-length: (\d+)", head, re.I)
            body = stream.read(int(length[1])) if length else None
            statement = urllib.parse.unquote_plus(head.split(b"\r\n")[0].decode()) + (body or b"").decode(errors="replace")
            kind = next((k for k, pattern in self.KINDS if re.search(pattern, statement)), "other")
            table = "orders" if "orders" in statement else "prices" if "prices" in statement else ""
            fault = self.choose_fault(kind, table)
            if fault:
                counts[f"{kind} {table}: {fault}"] += 1
            if fault == "kill before":
                replicator.process.kill()
            if fault in ("lose request", "kill before"):
                return
            if fault == "arrive late":
                client.shutdown(socket.SHUT_RDWR)
                time.sleep(random.uniform(1, 8))
            upstream = socket.create_connection(("127.0.0.1", self.target))
            upstream.sendall(head[:-2] + b"Connection: close\r\n\r\n" + (body or b""))
            limit = random.randrange(1, 3_000_000) if fault in ("cut", "end early", "kill during") else None
            if body is None:
                threading.Thread(target=self.upload, args=(stream, upstream, limit, fault), daemon=True).start()
            self.answer(upstream.makefile("rb"), client, limit if body else None, fault)
        except OSError:
            pass
        finally:
            for s in (client, upstream):
                if s:
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    s.close()

    def choose_fault(self, kind, table):
        if not faults_on.is_set():
            return None
        with self.script_lock:
            if script := SCRIPT.get((kind, table)):
                return script.pop(0)
        if random.random() >= (0.004 if kind == "other" else 0.05):
            return None
        return random.choice({"other": ["lose request"], "transfer": ["cut", "end early"]}.get(kind, ["lose request", "lose answer"]))

    @staticmethod
    def head(stream):
        head = b""
        while not head.endswith(b"\r\n\r\n"):
            line = stream.readline()
            if not line:
                return b""
            head += line
        return head

    @staticmethod
    def chunks(stream):
        """The parts of a body in chunked encoding, as they are on the wire."""
        while True:
            line = stream.readline()
            if not line:
                return
            size = int(line, 16)
            yield size, line + stream.read(size + 2)
            if size == 0:
                return

    def upload(self, stream, upstream, limit, fault):
        """Cuts a transfer on its way in. 'end early' ends the body in a valid way, as if there had been no more rows."""
        sent = 0
        try:
            for size, wire in self.chunks(stream):
                if limit and sent + size > limit:
                    if fault == "end early":
                        upstream.sendall(b"0\r\n\r\n")
                        return
                    if fault == "kill during":
                        replicator.process.kill()
                    upstream.shutdown(socket.SHUT_RDWR)
                    return
                upstream.sendall(wire)
                sent += size
                if size == 0:
                    return
            upstream.shutdown(socket.SHUT_RDWR)  # the replicator is gone, so the server must not wait for the rest
        except (OSError, ValueError):
            pass

    def answer(self, upstream, client, limit, fault):
        head = self.head(upstream)
        if fault in ("lose answer", "kill after", "arrive late"):
            upstream.read()  # the statement has been carried out by now
            if fault == "kill after":
                replicator.process.kill()
            return
        client.sendall(head)
        if limit and b"chunked" in head.lower():
            sent = 0
            for size, wire in self.chunks(upstream):
                if sent + size > limit:
                    if fault == "end early":
                        client.sendall(b"0\r\n\r\n")
                    elif fault == "kill during":
                        replicator.process.kill()
                    return
                client.sendall(wire)
                sent += size
            return
        while block := upstream.read1(65536):
            client.sendall(block)


def insert_prices(rows, start, seconds, insert_time=None):
    """Made-up prices with event times spread over an interval. Without insert_time, the column's default applies."""
    extra = ("__insertTime, ", insert_time + ", ") if insert_time else ("", "")
    source.query(f"""INSERT INTO e2e.prices ({extra[0]}timestamp, date, pair, account, mid, bid, ask, states, venue, comment)
        SELECT {extra[1]}{start} + toIntervalMicrosecond(toInt64(number * {seconds * 1e6 / rows})) AS t, toDate(t), ['EURUSD', 'GBPUSD', 'USDJPY'][1 + rand(1) % 3],
        rand(2) % 100, rand(3) / 1e9, rand(4) / 1e9, if(rand(5) % 3 = 0, NULL, rand(6) / 1e9), arraySlice(['OK', 'STALE'], 1, rand(7) % 3),
        if(rand(8) % 4 = 0, NULL, 'EBS'), if(rand(9) % 5 = 0, NULL, hex(rand64(10))) FROM numbers({rows})""")


def insert_misdated_prices(rows):
    """Adds rows that the replicator can only find by looking through the whole table."""
    for wrong in ("toDateTime64('2200-05-01 00:00:00', 6)", "now64(6) + toIntervalDay(3)", "toDateTime64(0, 6)"):
        insert_prices(rows, f"now64(6) - toIntervalHour({random.randrange(1, 500)})", 86400, wrong)


def write(name, pause, action):
    """Repeats an action on the source; it may fail while that server is down."""
    def loop():
        while not stopping.is_set() and not writers_done.is_set():
            try:
                action()
                counts[name] += 1
            except (OSError, RuntimeError):
                counts[name + " (failed)"] += 1
            time.sleep(random.uniform(0.5, 1.5) * pause)
    thread = threading.Thread(target=loop, daemon=True)
    thread.start()
    return thread


def keep_running():
    """Restarts the replicator after a kill, and skips the waiting times after failures, like the button on the dashboard."""
    while not stopping.is_set():
        code = replicator.process.poll()
        if code not in (None, -signal.SIGKILL):
            print(f"The replicator exited by itself with code {code}; see {replicator.dir}/replicator.log")
            os._exit(1)
        if code is not None:
            replicator.start()
        for table in ("e2e.prices", "e2e.orders"):
            try:
                replicator.press("retry", table=table)
            except OSError:
                pass  # still starting
        time.sleep(0.2)


def restart(server):
    server.kill()
    counts[f"{server.name} server: kill"] += 1
    time.sleep(1)
    server.start()


lab = common.Lab(args)
source, destination = lab.source, lab.destination
replicator = common.Replicator(lab, args.port + 5, {
    "source": {"url": f"http://127.0.0.1:{args.port + 3}"}, "destination": {"url": f"http://127.0.0.1:{args.port + 4}"},
    "safetyLag": "3s", "chunkRows": 150_000, "smallTableRows": 1_000_000, "tables": [{"name": "e2e.prices"}, {"name": "e2e.orders"}],
    "schedule": [], "defaultProfile": "test", "profiles": {"test": {"parallelChunks": 4, "sourceThreads": 2, "syncEvery": "1s", "checks": "NONE"}}})
failed = True
try:
    source.query("CREATE DATABASE e2e")
    source.query("""CREATE TABLE e2e.prices (timestamp DateTime64(6), __insertTime DateTime64(6) DEFAULT now64(), date Date, pair String,
        account LowCardinality(UInt32), mid Float64, bid Float64, ask Nullable(Float64), states Array(LowCardinality(String)),
        venue LowCardinality(Nullable(String)), comment Nullable(String))
        ENGINE = MergeTree PARTITION BY toYYYYMM(timestamp) ORDER BY (timestamp, date, gccMurmurHash(pair))
        SAMPLE BY gccMurmurHash(pair) TTL date + toIntervalDay(30) SETTINGS merge_with_ttl_timeout = 14400""")
    source.query("""CREATE TABLE e2e.orders (timestamp DateTime64(6), __insertTime DateTime64(6) DEFAULT now64(), id UInt64, status LowCardinality(String), fills UInt32)
        ENGINE = MergeTree PARTITION BY toYYYYMM(timestamp) ORDER BY (timestamp, id)""")
    insert_prices(3_000_000, "now64(6) - toIntervalDay(25)", 25 * 86400, "t")
    insert_misdated_prices(20_000)
    source.query("INSERT INTO e2e.orders (timestamp, __insertTime, id, status, fills) SELECT now64(6) - toIntervalMinute(number) AS t, t, number, 'NEW', 0 FROM numbers(200000)")

    Proxy(args.port + 3, source.port), Proxy(args.port + 4, destination.port)
    faults_on.set()
    replicator.start()
    threading.Thread(target=keep_running, daemon=True).start()
    order = iter(range(1_000_000, 10_000_000))
    writers = [
        write("insert", 0.3, lambda: insert_prices(random.randrange(1, 20_000), "now64(6)", 1)),
        write("insert late rows", 2, lambda: insert_prices(random.randrange(1, 300), f"now64(6) - toIntervalHour({random.randrange(1, 500)})", 7200)),
        write("insert misdated rows", 2, lambda: insert_misdated_prices(random.randrange(1, 300))),
        write("merge everything", 7, lambda: source.query("OPTIMIZE TABLE e2e.prices FINAL")),
        write("insert order", 0.5, lambda: source.query(f"INSERT INTO e2e.orders (timestamp, id, status, fills) VALUES (now64(6), {next(order)}, 'NEW', 0)")),
        write("update orders", 2, lambda: source.query(f"ALTER TABLE e2e.orders UPDATE status = 'FILLED', fills = fills + 1 WHERE id % 97 = {random.randrange(97)}")),
    ]
    began = time.time()
    time.sleep(12)
    restart(destination)
    time.sleep(8)
    restart(source)
    while any(any(faults) for faults in SCRIPT.values()) and time.time() < began + args.limit:
        time.sleep(0.5)
    # A plan that was stored without the replicator knowing does no harm until the restart at the end. Kills are over by now.
    SCRIPT["save plan", "prices"].append("lose answer")
    while SCRIPT["save plan", "prices"] and time.time() < began + args.limit + 10:
        time.sleep(0.1)
    time.sleep(4)  # until there is a new plan
    writers_done.set()
    [w.join() for w in writers]
    faults_on.clear()
    print("While running:", *(f"\n  {n:5} x {what}" for what, n in sorted(counts.items())), f"\n  {replicator.starts:5} starts of the replicator", flush=True)
    failed = any(any(faults) for faults in SCRIPT.values())
    for (kind, table), faults in SCRIPT.items():
        if any(faults):
            print(f"This did not happen in time: {kind} {table}:", ", ".join(filter(None, faults)))

    replicator.wait_until_quiet(60)
    time.sleep(8)  # until the last late statement has arrived
    replicator.process.kill()  # after another start, only what the ledger says counts
    time.sleep(1)
    replicator.wait_until_quiet(60)
    right = "__insertTime BETWEEN toDateTime('2020-01-01 00:00:00') AND now()"
    failed |= not lab.same("e2e.prices", rows=right)
    failed |= not lab.same("e2e.orders")
    misdated, different = destination.query(f"SELECT count(), uniqExact(formatRowNoNewline('RowBinary', *)) FROM e2e.prices WHERE NOT ({right})").split()
    print(f"{misdated} rows with a wrong insert time so far, {different} different ones")
    failed |= misdated != different or int(misdated) < 60_000
    replicator.press("check", table="e2e.prices", kind="COUNTS")
    replicator.wait_for("the check", lambda s: any(t["name"] == "e2e.prices" and t["lastCheck"] and t["state"] == "UP_TO_DATE" for t in s["tables"]))
    failed |= not lab.same("e2e.prices")
    failed |= not lab.only_read_from_source()
except SystemExit as e:
    failed = True
    print(e)
finally:
    stopping.set()
    if replicator.process:
        replicator.process.kill()
    lab.close(failed)
print(f"Seed {args.seed}:", "FAILED" if failed else "passed")
sys.exit(failed)

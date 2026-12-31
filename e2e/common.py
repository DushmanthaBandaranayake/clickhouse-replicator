"""Starts throw-away ClickHouse servers and the replicator for the end-to-end tests."""
import argparse, json, os, shutil, signal, subprocess, sys, tempfile, time
import urllib.error, urllib.parse, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG = """<clickhouse><logger><level>warning</level><log>{dir}/server.log</log></logger>
<http_port>{port}</http_port><listen_host>127.0.0.1</listen_host><path>{dir}/data/</path><tmp_path>{dir}/tmp/</tmp_path>
<user_directories><users_xml><path>users.xml</path></users_xml></user_directories><mark_cache_size>268435456</mark_cache_size>
<query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>1000</flush_interval_milliseconds></query_log></clickhouse>"""
USERS = """<clickhouse><profiles><default/></profiles><quotas><default/></quotas><users><default><password/>
<networks><ip>127.0.0.1</ip></networks><profile>default</profile><quota>default</quota></default></users></clickhouse>"""


def arguments(description, port):
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--clickhouse", required=True, help="path of the clickhouse binary")
    parser.add_argument("--jar", default=os.path.join(ROOT, "target", "clickhouse-replicator.jar"))
    parser.add_argument("--port", type=int, default=port, help="first of the ports to use")
    parser.add_argument("--keep", action="store_true", help="keep the working directory")
    return parser


class Lab:
    """A source, a destination and a working directory; the replicator is added by the test."""

    def __init__(self, args):
        self.jar, self.keep = os.path.abspath(args.jar), args.keep
        if not os.path.exists(self.jar):
            sys.exit(f"{self.jar} does not exist; run mvn package first")
        self.dir = tempfile.mkdtemp(prefix="replicator-e2e-")
        self.source = Server("source", args.clickhouse, args.port + 1, self.dir)
        self.destination = Server("destination", args.clickhouse, args.port + 2, self.dir)
        self.source.launch(), self.destination.launch()
        self.source.wait(), self.destination.wait()

    def close(self, failed):
        for server in (self.source, self.destination):
            server.kill()
        if self.keep or failed:
            print("Logs:", self.dir)
        else:
            shutil.rmtree(self.dir, ignore_errors=True)

    def same(self, table, columns="*", rows="1"):
        """Compares all rows of a table by a hash that the replicator itself does not use."""
        sql = f"SELECT count(), sum(sipHash64(formatRowNoNewline('RowBinary', {columns}))) FROM {table} WHERE {rows}"
        expected, actual = self.source.query(sql), self.destination.query(sql)
        same = expected == actual
        print(f"{'SAME' if same else 'DIFFERENT'}  {table}: {expected.split()[0]} rows on the source, {actual.split()[0]} on the destination")
        return same

    def only_read_from_source(self):
        """Looks up in the log of the source server what the replicator has ever sent to it. The user there has all rights."""
        self.source.query("SYSTEM FLUSH LOGS")
        sent = [line.split("\t") for line in self.source.query("""SELECT count(), query_kind, Settings['readonly'], any(query) FROM system.query_log
            WHERE type != 'QueryStart' AND http_user_agent LIKE 'Java%' GROUP BY query_kind, Settings['readonly'] ORDER BY ALL""").splitlines()]
        print("Sent to the source:", ", ".join(f"{count} x {kind} with readonly={readonly}" for count, kind, readonly, _ in sent))
        others = [statement for _, kind, readonly, statement in sent if kind not in ("Select", "Show") or readonly != "2"]
        print(*(f"NOT ALLOWED: {statement}" for statement in others), sep="\n", end="")
        return bool(sent) and not others


class Server:
    def __init__(self, name, binary, port, directory):
        self.name, self.binary, self.port, self.dir, self.process = name, binary, port, os.path.join(directory, name), None
        os.makedirs(self.dir)
        for file, text in (("config.xml", CONFIG.format(dir=self.dir, port=port)), ("users.xml", USERS)):
            with open(os.path.join(self.dir, file), "w") as f:
                f.write(text)

    def launch(self):
        self.process = subprocess.Popen([self.binary, "server", "--config-file", self.dir + "/config.xml"], cwd=self.dir,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def wait(self):
        for _ in range(300):
            try:
                return self.query("SELECT 1")
            except OSError:
                time.sleep(0.1)
        sys.exit(f"The {self.name} server did not start; see {self.dir}/server.log")

    def start(self):
        self.launch()
        self.wait()

    def query(self, sql, **settings):
        parameters = {"wait_end_of_query": 1, "allow_suspicious_low_cardinality_types": 1, "mutations_sync": 1, **settings}
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/?" + urllib.parse.urlencode(parameters), sql.encode(), timeout=120) as answer:
                return answer.read().decode().strip()
        except urllib.error.HTTPError as e:
            raise RuntimeError(e.read().decode()[:500]) from None

    def kill(self):
        self.process.kill()
        self.process.wait()


class Replicator:
    def __init__(self, lab, port, config):
        self.jar, self.dir, self.port, self.process, self.starts = lab.jar, os.path.join(lab.dir, f"replicator-{port}"), port, None, 0
        os.makedirs(self.dir)
        self.configure(config)
        self.log = open(self.dir + "/replicator.log", "a")

    def configure(self, config):
        """Takes the content of application.yml as a dictionary, as JSON is valid YAML."""
        with open(self.dir + "/application.yml", "w") as f:
            json.dump({"server": {"port": self.port}, "replicator": config}, f, indent=1)

    def run(self, *options):
        return subprocess.Popen(["java", "-Xmx256m", "-XX:TieredStopAtLevel=1", "-jar", self.jar, *options], cwd=self.dir,
                                stdout=subprocess.PIPE if options else self.log, stderr=subprocess.STDOUT, text=True)

    def start(self):
        self.starts += 1
        self.process = self.run()

    def stop(self):
        """Stops it the way systemd does, and returns its exit code."""
        self.process.send_signal(signal.SIGTERM)
        return self.process.wait(60)

    def get(self, path):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=5) as answer:
            return answer.read().decode()

    def status(self):
        return json.loads(self.get("/api/status"))

    def table(self, name):
        return next(t for t in self.status()["tables"] if t["name"] == name)

    def press(self, action, **parameters):
        """What a button on the dashboard does."""
        url = f"http://127.0.0.1:{self.port}/api/{action}?" + urllib.parse.urlencode(parameters)
        urllib.request.urlopen(urllib.request.Request(url, b"", {"X-Replicator": "1"}), timeout=5).close()

    def wait_for(self, what, condition, timeout=60):
        """Waits until the condition holds for the status."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                status = self.status()
                if condition(status):
                    return status
            except OSError:
                pass
            time.sleep(0.2)
        sys.exit(f"Not reached within {timeout} s: {what}. See {self.dir}/replicator.log")

    def wait_until_quiet(self, timeout=60, tables=None):
        """Waits until the tables hold everything that was inserted before this call."""
        began = time.time()
        return self.wait_for("all tables up to date", lambda s: all(t["state"] == "UP_TO_DATE" and not t["updatesPending"] and s["time"] / 1000 - t["lag"] > began
                                                                    for t in s["tables"] if tables is None or t["name"] in tables), timeout)

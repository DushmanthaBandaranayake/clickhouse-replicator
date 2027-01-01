#!/usr/bin/env python3
"""
Test of startup-ch-replicator.sh and shutdown-ch-replicator.sh. It needs no ClickHouse server, as the replicator also
starts while it cannot reach one.

    python3 e2e/scripts.py
"""
import argparse, os, pty, re, shutil, signal, socket, subprocess, sys, tempfile, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("--jar", default=os.path.join(ROOT, "target", "clickhouse-replicator.jar"))
parser.add_argument("--port", type=int, default=23000, help="port for the dashboard")
args = parser.parse_args()

CONFIG = f"""
server:
  port: {args.port}
replicator:
  source:
    url: http://127.0.0.1:1
  destination:
    url: http://127.0.0.1:2
  tables:
    - name: pae.outright_price
"""
work = tempfile.mkdtemp(prefix="replicator-e2e-")
home, tools = os.path.join(work, "a folder (1)"), os.path.join(work, "tools")
jar, pid_file, log = os.path.join(home, "clickhouse-replicator.jar"), os.path.join(home, "replicator.pid"), os.path.join(home, "logs", "replicator.log")
own_java = os.path.join(home, "jre", "bin", "java")
START, STOP = "startup-ch-replicator.sh", "shutdown-ch-replicator.sh"
failed = []


def check(what, ok, detail=""):
    print(f"{'ok' if ok else 'FAILED':7} {what}" + ("" if ok else f": {detail}"), flush=True)
    if not ok:
        failed.append(what)


def run(script, *options, shell="sh", **environment):
    """Runs it from another directory. Hangs if the replicator keeps the output open, as ssh would."""
    result = subprocess.run([shell, os.path.join(home, script), *options], cwd="/", env={**os.environ, **environment}, text=True,
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=90)
    return result.returncode, result.stdout


def write(path, text, mode=0o644):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)
    os.chmod(path, mode)


def replicators():
    """The process IDs of all replicators that run from the directory of this test."""
    found = []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/cmdline") as f:
                if jar in f.read().split("\0"):
                    found.append(int(pid))
        except OSError:
            pass
    return found


def recorded():
    """What replicator.pid says. It is empty unless the replicator runs or has crashed."""
    with open(pid_file) as f:
        return f.read().strip()


def dashboard():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{args.port}/api/status", timeout=5) as answer:
            return answer.status == 200
    except OSError:
        return False


def refused(what, *expected, **environment):
    code, output = run(START, **environment)
    check(what, code == 1 and all(text in output for text in expected) and "\tat " not in output and not replicators() and recorded() == "", (code, output))


try:
    os.makedirs(home)
    for script in (START, STOP):
        shutil.copy(os.path.join(ROOT, script), home)

    print("--- What is missing or wrong is explained")
    refused("no jar", "clickhouse-replicator.jar is missing")
    shutil.copy(args.jar, jar)
    refused("no application.yml", "application.yml is missing", "deploy/application.example.yml")
    write(f"{home}/application.yml", CONFIG)
    write(f"{tools}/old/bin/java", "#!/bin/sh\necho 'openjdk version \"11.0.33.1\" 2026-11-17 LTS' >&2\n", 0o755)
    old_java = {"JAVA_HOME": f"{tools}/old", "PATH": f"{tools}/old/bin:" + os.environ["PATH"]}
    refused("only an old Java", "needs Java 21 or newer, but this server only has Java 11.0.33.1", "jre", **old_java)
    write(own_java, "\x7fELF for another kind of processor\n", 0o755)
    refused("a Java of its own that does not fit the server", "The Java in the folder jre does not work here", "only has Java 11.0.33.1", **old_java)
    shutil.rmtree(f"{home}/jre")
    code, output = run(START, "--chekc")
    check("an unknown option", code == 1 and "Usage: " in output and not replicators(), (code, output))
    write(f"{home}/application.yml", CONFIG + "  safetyLga: 1h\n")
    refused("a setting that does not exist", "There is no setting replicator.safetylga")
    write(f"{home}/application.yml", CONFIG.replace("  port", "\tport"))
    refused("a tab in application.yml", "found character '\\t(TAB)'")
    write(f"{home}/application.yml", CONFIG)
    with socket.create_server(("127.0.0.1", args.port)):
        refused("a port that is taken", f"Port {args.port} was already in use")

    print("--- Starting and stopping")
    code, output = run(START, JAVA_HOME=f"{tools}/old")
    first = replicators()
    check("it runs in the background, with a newer Java than JAVA_HOME", code == 0 and [recorded()] == list(map(str, first)) and dashboard(), (code, output, first))
    check("the address of the dashboard is shown", f"http://localhost:{args.port}\n" in output, output)
    check("a server that cannot be reached is reported", "- Connection to the source (http://127.0.0.1:1) failed: could not connect\n" in output, output)
    code, output = run(START, shell="bash")
    check("a second start changes nothing", code == 0 and "already running" in output and replicators() == first, (code, output))
    began = time.time()
    code, output = run(STOP)
    check("it stops", code == 0 and "has stopped" in output and not replicators() and recorded() == "", (code, output))
    check("within seconds and in an orderly way", time.time() - began < 10 and "Graceful shutdown complete" in open(log).read(), time.time() - began)
    code, output = run(STOP, shell="bash")
    check("a second stop changes nothing", code == 0 and "not running" in output, (code, output))
    check("everything is in one log", os.path.getsize(f"{home}/logs/console.log") < 10_000 and "could not connect" in open(log).read())

    print("--- A Java of its own")
    write(own_java, f"#!/bin/sh\necho used >>'{work}/used'\nexec '{shutil.which('java')}' \"$@\"\n")  # not executable, as if Windows had unpacked it
    code, output = run(START, **old_java)
    check("the one in the folder jre is used, whatever else is installed", code == 0 and os.path.exists(f"{work}/used") and len(replicators()) == 1 and dashboard(), (code, output))
    first = replicators()
    os.remove(f"{work}/used")
    code, output = run(START, "--check", **old_java)
    check("a dry run uses it, too, and does not disturb the replicator", code == 1 and output.startswith("\nFAILED  Connection to the source (http://127.0.0.1:1) failed")
          and os.path.exists(f"{work}/used") and replicators() == first and dashboard(), (code, output))
    run(STOP)
    os.remove(f"{work}/used")
    with open(os.path.join(ROOT, "deploy", "clickhouse-replicator.service")) as f:
        unit = dict(re.findall(r"^(Environment=PATH|ExecStart)=(.*)", f.read().replace("/opt/clickhouse-replicator", home), re.M))
    result = subprocess.run([*unit["ExecStart"].split(), "--check"], cwd=home, env={"PATH": unit["Environment=PATH"]}, capture_output=True, text=True, timeout=60)
    check("so does the service", "FAILED  Connection to the source" in result.stdout and os.path.exists(f"{work}/used"), result)
    shutil.rmtree(f"{home}/jre")

    print("--- Three starts at once")
    together = [subprocess.Popen([f"{home}/{START}"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for _ in range(3)]
    outputs = sorted(process.communicate(timeout=90)[0] for process in together)
    check("three starts at once lead to one replicator", [recorded()] == list(map(str, replicators())) and "is running" in outputs[0]
          and all("already running" in output for output in outputs[1:]), (outputs, replicators()))
    run(STOP)

    print("--- After a crash")
    os.symlink(f"{home}/{START}", f"{tools}/start")
    write(log, "old line\n" * 1_300_000)  # more than 10 MB, so that a new file begins during the start
    result = subprocess.run([f"{tools}/start"], cwd=work, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=90)
    check("it starts through a link, while a new log file begins", result.returncode == 0 and "is running" in result.stdout and dashboard() and os.path.getsize(log) < 1_000_000, result)
    os.kill(replicators()[0], signal.SIGKILL)
    time.sleep(0.5)
    code, output = run(STOP)
    check("a crashed replicator counts as stopped", code == 0 and "not running" in output and recorded() != "", (code, output))
    stranger = subprocess.Popen(["sleep", "300"])
    write(pid_file, f"{stranger.pid}\n")
    code, output = run(STOP)
    check("another program with the same number is left alone", code == 0 and "not running" in output and stranger.poll() is None, (code, output))
    stranger.kill()

    print("--- Terminal")
    child, terminal = pty.fork()
    if child == 0:
        os.execv(f"{home}/{START}", [START])
    shown = b""
    while b"Starting" not in shown:
        shown += os.read(terminal, 1000)
    time.sleep(0.3)
    os.write(terminal, b"\x03")  # Ctrl+C
    status = os.waitpid(child, 0)[1]
    os.close(terminal)
    for _ in range(60):
        if dashboard():
            break
        time.sleep(0.25)
    time.sleep(1)
    check("Ctrl+C and closing the terminal end only the script", os.WIFSIGNALED(status) and len(replicators()) == 1 and dashboard(), (status, shown, replicators()))
    code, output = run(STOP)
    check("and it can be stopped as usual", code == 0 and "has stopped" in output and not replicators(), (code, output))

    print("--- Run as a service")
    write(f"{tools}/service/systemctl", '#!/bin/sh\ncase $1 in is-active) echo active ;; show) echo "WorkingDirectory=$DIRECTORY" ;; esac\n', 0o755)
    service = {"PATH": f"{tools}/service:" + os.environ["PATH"], "DIRECTORY": home}
    code, output = run(START, **service)
    check("the service is not started twice", code == 0 and "already running as a service" in output and not replicators(), (code, output))
    code, output = run(STOP, **service)
    check("stopping points to the service", code == 1 and "sudo systemctl stop clickhouse-replicator" in output, (code, output))
    code, output = run(STOP, **{**service, "DIRECTORY": work})
    check("a service in another directory does not matter", code == 0 and "not running" in output, (code, output))
finally:
    for pid in replicators():
        os.kill(pid, signal.SIGKILL)
    shutil.rmtree(work, ignore_errors=True)

print("All passed" if not failed else f"{len(failed)} FAILED")
sys.exit(1 if failed else 0)

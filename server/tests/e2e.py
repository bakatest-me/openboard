#!/usr/bin/env python3
"""End-to-end harness for OpenBoard server mode (Python 3.9+, standard library only).

Starts a real `openboard-server`, two device stores (A and B, each its own data folder driven by
the `openboard` CLI and the `connectors/server` connector) and one scripted agent that talks to
`/v1/mcp` with an agent token. Prints PASS/FAIL per case with the evidence; exits 1 on any failure.

Environment (all optional):
  OPENBOARD_BIN       the `openboard` CLI            (default: core/target/debug/openboard)
  OPENBOARD_SERVER_BIN the server binary             (default: target/debug/openboard-server, searched)
  Remote mode (test an already running server, e.g. the k3s one through a port-forward; no local server,
  no token creation, nothing revoked unless a throwaway token can be made):
  --url URL or REMOTE_URL          the server's base URL
  REMOTE_AGENT_TOKEN, REMOTE_DEVICE_A_TOKEN, REMOTE_DEVICE_B_TOKEN   tokens, read from the environment only
  REMOTE_AGENT_NAME                the agent token's name, the expected actor in History (default "agent")
  REMOTE_TOKEN_CMD                 optional, e.g. "kubectl -n openboard exec deploy/openboard-server -c server -- /build/bin/openboard-server": makes
                                   throwaway tokens (`token add|revoke`, so end it with the server binary) for the auth case
  CONNECTOR_DIR      the connector folder to install (default: connectors/server)
  KEEP=1              keep the temp folder
  CASES=1,3           run only these cases
"""
import glob
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
CONNECTOR = os.environ.get("CONNECTOR_DIR") or os.path.join(ROOT, "connectors", "server")
OB = os.environ.get("OPENBOARD_BIN") or os.path.join(ROOT, "core", "target", "debug", "openboard")
RESULTS = []


def _remote_url():
    if "--url" in sys.argv:
        return sys.argv[sys.argv.index("--url") + 1]
    return os.environ.get("REMOTE_URL")


REMOTE_URL = _remote_url()


def find_server_bin():
    given = os.environ.get("OPENBOARD_SERVER_BIN")
    if given:
        return given
    for pattern in ("target/debug/openboard-server", "server/target/debug/openboard-server",
                    "target/release/openboard-server", "server/target/release/openboard-server"):
        path = os.path.join(ROOT, pattern)
        if os.path.exists(path):
            return path
    sys.exit("openboard-server binary not found; build it (cargo build -p openboard-server) or set OPENBOARD_SERVER_BIN")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run(argv, env=None, stdin=None, check=True):
    done = subprocess.run(argv, input=stdin, text=True, capture_output=True, env=env, timeout=120)
    if check and done.returncode != 0:
        raise RuntimeError("{} failed ({}): {}{}".format(" ".join(argv[:4]), done.returncode, done.stdout[-400:], done.stderr[-800:]))
    return done


class Device:
    """A device: its own store and connector folder, driven through the real CLI."""

    def __init__(self, name, base, url, token):
        self.name = name
        self.dir = os.path.join(base, "device-" + name)
        os.makedirs(self.dir)
        self.store = os.path.join(self.dir, "OpenBoard.sqlite")
        open(self.store, "w").close()  # the CLI wants the file to exist; the core initialises it
        self.env = dict(os.environ, OPENBOARD_STORE=self.store, OPENBOARD_CONNECTORS=os.path.join(self.dir, "connectors"),
                        OPENBOARD_SECRETS="file", OPENBOARD_ACTOR="cli", HOME=self.dir, XDG_DATA_HOME=self.dir)
        self.env.pop("OPENBOARD_CONNECTOR", None)
        self.url, self.token = url, token

    def ob(self, *args, stdin=None, check=True, actor=None):
        env = dict(self.env)
        if actor:
            env["OPENBOARD_ACTOR"] = actor
        done = run([OB, *args], env=env, stdin=stdin, check=check)
        return done if not check else (json.loads(done.stdout) if done.stdout.strip().startswith(("{", "[")) else done.stdout)

    def configure(self, token=None):
        self.ob("connector", "add", CONNECTOR, "--yes")
        self.ob("connector", "set", "server", "url", self.url)
        self.ob("connector", "set", "server", "token", stdin=token or self.token)
        self.ob("connector", "set", "server", "device_name", "device-" + self.name)

    def sync(self, check=True):
        return run([OB, "connector", "run", "server"], env=self.env, check=check)

    def task(self, key):
        return self.ob("show", key)

    def history(self, key):
        return self.ob("history", key)["history"]


class Agent:
    """A scripted MCP client for /v1/mcp."""

    def __init__(self, url, token, name):
        self.url, self.token, self.name, self.n = url, token, name, 0
        self.call_rpc("initialize", {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": name, "version": "1"}})
        self.post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def post(self, message, token="default"):
        token = self.token if token == "default" else token
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        request = urllib.request.Request(self.url + "/v1/mcp", json.dumps(message).encode(), headers)
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                body = response.read().decode()
                return response.status, (json.loads(body) if body.strip().startswith("{") else body)
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode()

    def call_rpc(self, method, params):
        self.n += 1
        status, body = self.post({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params})
        if status != 200 or "error" in body:
            raise RuntimeError("MCP {} -> {} {}".format(method, status, body))
        return body["result"]

    def tool(self, name, **arguments):
        result = self.call_rpc("tools/call", {"name": name, "arguments": arguments})
        if result.get("isError"):
            raise RuntimeError("tool {} failed: {}".format(name, result))
        text = result["content"][0]["text"]
        try:
            return json.loads(text)
        except ValueError:
            return text


def http(url, method="GET", token=None, body=None):
    headers = {"Content-Type": "application/json"} if body is not None else {}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(url, body, headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


class Check:
    def __init__(self, label):
        self.label, self.facts, self.failures = label, [], []

    def eq(self, what, got, want):
        ok = got == want
        self.facts.append("{} {}: {!r}{}".format("ok  " if ok else "FAIL", what, got, "" if ok else "  (wanted {!r})".format(want)))
        if not ok:
            self.failures.append(what)

    def true(self, what, value, shown=""):
        ok = bool(value)
        self.facts.append("{} {}{}".format("ok  " if ok else "FAIL", what, (": " + str(shown)) if shown != "" else ""))
        if not ok:
            self.failures.append(what)


def summarize(history):
    return [(h["field"], h["from"], h["to"], h["actor"], h.get("outcome", "")) for h in history]


class Env:
    def __init__(self):
        self.base = tempfile.mkdtemp(prefix="obe2e-")
        self.proc = None
        self.log_path = os.path.join(self.base, "server.log")
        self.data = os.path.join(self.base, "server-data")
        os.makedirs(self.data)
        self.fresh_counter = 0
        self.remote = REMOTE_URL is not None
        self.run_id = "%03x" % (int(time.time() * 1000) & 0xFFF)
        self.actor = os.environ.get("REMOTE_AGENT_NAME", "agent") if self.remote else "claude-agent"
        self.throwaways = []

    def server_cli(self, *args):
        if self.remote:
            if not os.environ.get("REMOTE_TOKEN_CMD"):
                raise RuntimeError("no REMOTE_TOKEN_CMD: cannot manage tokens in remote mode")
            return run(os.environ["REMOTE_TOKEN_CMD"].split() + list(args))
        return run([find_server_bin(), *args], env=dict(os.environ, **{"OPENBOARD_DATA": self.data}))

    def token(self, name, kind):
        out = self.server_cli("token", "add", name, "--kind", kind).stdout  # the token alone on stdout
        found = [line.strip() for line in out.splitlines() if line.strip()]
        if not found:
            raise RuntimeError("no token printed")
        return found[-1]

    def start_server(self):
        if self.remote:
            self.url = REMOTE_URL.rstrip("/")
            if http(self.url + "/v1/health")[0] != 200:
                raise RuntimeError("remote server not healthy at " + self.url)
            return
        self.port = free_port()
        self.url = "http://127.0.0.1:{}".format(self.port)
        argv = [find_server_bin(), "serve"]
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen(argv, stdout=self.log, stderr=subprocess.STDOUT,
                                     env=dict(os.environ, OPENBOARD_DATA=self.data, OPENBOARD_BIND="127.0.0.1:%d" % self.port))
        for _ in range(100):
            if self.proc.poll() is not None:
                raise RuntimeError("server exited: " + open(self.log_path).read()[-800:])
            try:
                if http(self.url + "/v1/health")[0] == 200:
                    return
            except (urllib.error.URLError, ConnectionError):
                pass
            time.sleep(0.1)
        raise RuntimeError("server did not become healthy")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()


def fresh_world(env, suffix):
    """A new device A + device B + agent, on the shared server, with one project and item WEB-1 that
    both devices already have. Each case uses its own project key so cases don't share state."""
    key = "E{}{}".format(env.run_id.upper(), suffix)
    env.fresh_counter += 1
    tag = "{}{}".format(suffix, env.fresh_counter)
    if env.remote:
        dev_token_a, dev_token_b = os.environ["REMOTE_DEVICE_A_TOKEN"], os.environ["REMOTE_DEVICE_B_TOKEN"]
        agent_token = os.environ["REMOTE_AGENT_TOKEN"]
    else:
        dev_token_a, dev_token_b = env.token("dev-a-" + tag, "device"), env.token("dev-b-" + tag, "device")
        agent_token = env.token("claude-agent", "agent") if not hasattr(env, "agent_token") else env.agent_token
        env.agent_token = agent_token
    base = os.path.join(env.base, "case" + tag)
    os.makedirs(base)
    a, b = Device("A", base, env.url, dev_token_a), Device("B", base, env.url, dev_token_b)
    a.configure()
    b.configure()
    a.ob("project-add", "Case " + suffix, "--key", key)
    a.ob("add", key, "Seed item", "--notes", "seed", "--priority", "low")
    a.sync()
    b.sync()
    assert b.task(key + "-1")["title"] == "Seed item", "device B did not receive the seed"
    return key, a, b, Agent(env.url, agent_token, env.actor)


def tick():
    time.sleep(0.05)


def case1_demo(env):
    c = Check("Demo: agent edits while devices are offline; A syncs and sees it")
    key, a, b, agent = fresh_world(env, "1")
    # A and B are now "offline": no sync runs until the end.
    created = agent.tool("create_task", project=key, title="Agent made this", notes="from the server", priority="high")
    tid = created["id"]
    agent.tool("update_task", id=tid, append_notes="agent edit 2", status="doing")
    c.true("device A does not have it yet (offline)", run([OB, "show", tid], env=a.env, check=False).returncode != 0, "show on A fails before sync")
    a.sync()
    item = a.task(tid)
    c.eq("A has the title", item["title"], "Agent made this")
    c.eq("A has the status edit", item["status"], "doing")
    c.eq("A has the priority", item["priority"], "high")
    c.true("A has both notes edits", "from the server" in item["notes"] and "agent edit 2" in item["notes"], item["notes"])
    actors = {h["actor"] for h in a.history(tid)}
    c.true("History on A names the agent as actor", env.actor in actors, "actors={}".format(sorted(actors)))
    b.sync()
    c.eq("B also receives it later", b.task(tid)["title"], "Agent made this")
    c.facts.append("history on A: {}".format(summarize(a.history(tid))))
    return c


def case2_disjoint(env):
    c = Check("Offline edits on A and B to different fields of one item")
    key, a, b, agent = fresh_world(env, "2")
    item = key + "-1"
    a.ob("edit", item, "--title", "Title from A")
    b.ob("edit", item, "--priority", "urgent")
    a.sync(); b.sync(); a.sync()
    for name, dev in (("A", a), ("B", b)):
        task = dev.task(item)
        c.eq("{} title".format(name), task["title"], "Title from A")
        c.eq("{} priority".format(name), task["priority"], "urgent")
    server = agent.tool("get_task", id=item)
    c.eq("server title", server["title"], "Title from A")
    c.eq("server priority", server["priority"], "urgent")
    return c


def case3_conflict(env):
    c = Check("Same field edited by A, B and the agent: newest clock wins, losers kept as older")
    key, a, b, agent = fresh_world(env, "3")
    item = key + "-1"
    a.ob("edit", item, "--title", "Title A"); tick()
    b.ob("edit", item, "--title", "Title B"); tick()
    agent.tool("update_task", id=item, title="Title AGENT")  # newest
    b.sync(); a.sync(); b.sync(); a.sync()
    for name, dev in (("A", a), ("B", b)):
        c.eq("{} final title".format(name), dev.task(item)["title"], "Title AGENT")
    c.eq("server final title", agent.tool("get_task", id=item)["title"], "Title AGENT")
    for name, dev in (("A", a), ("B", b)):
        hist = [h for h in dev.history(item) if h["field"] == "title"]
        older = sorted(h["to"] for h in hist if h.get("outcome") == "older")
        c.facts.append("{} title history: {}".format(name, [(h["to"], h["actor"], h.get("outcome", "")) for h in hist]))
        # A losing edit is kept in History either as `older` (it arrived after a newer one) or as a
        # superseded applied entry (it was applied, then beaten); none may be lost, and the winner is never `older`.
        values = {h["to"] for h in hist}
        c.true("{} History keeps all three titles".format(name), {"Title A", "Title B", "Title AGENT"} <= values, sorted(values))
        c.true("{} never lists the winner as older".format(name), "Title AGENT" not in older, "older={}".format(older))
    srv_hist = [h for h in agent.tool("get_history", id=item)["history"] if h["field"] == "title"]
    srv_older = sorted(h["to"] for h in srv_hist if h.get("outcome") == "older")
    c.true("server keeps losing edits as older", srv_older, "older={}".format(srv_older))
    return c


def state_of(found, text):
    """A delete from another device keeps the item as archived (core `apply`), so archived counts as deleted."""
    if not found:
        return "deleted"
    return "deleted" if re.search(r'"archived":\s*true', text, re.I) or "'archived': True" in text else "present"


def case4_delete_vs_edit(env):
    c = Check("Delete on A vs edit on B")
    # 4a: B edits AFTER A deleted: the edit should win and the item survive.
    key, a, b, agent = fresh_world(env, "4")
    item = key + "-1"
    a.ob("delete", item, "--yes"); tick()
    b.ob("edit", item, "--title", "Edited on B after delete")
    a.sync(); b.sync(); a.sync(); b.sync()
    srv = run([OB, "show", item], env=b.env, check=False)
    c.facts.append("4a B show: rc={} {}".format(srv.returncode, srv.stdout[:160].replace("\n", " ")))
    c.true("4a edit newer than delete: item survives on B", srv.returncode == 0 and "Edited on B after delete" in srv.stdout, "B has item with edit")
    ag = agent.tool("get_task", id=item)
    c.eq("4a item survives on server with the edit", ag.get("title"), "Edited on B after delete")
    fa = run([OB, "show", item], env=a.env, check=False)
    c.true("4a A converges (has the item)", fa.returncode == 0 and "Edited on B after delete" in fa.stdout, "rc={} {}".format(fa.returncode, fa.stdout[:100].replace("\n", " ")))
    # 4b: A deletes AFTER B edited: delete newest; no data lost, no crash, all three agree.
    key, a, b, agent = fresh_world(env, "5")
    item = key + "-1"
    b.ob("edit", item, "--title", "Edited on B"); tick()
    a.ob("delete", item, "--yes")
    b.sync(); a.sync(); b.sync(); a.sync()
    states = {}
    for name, dev in (("A", a), ("B", b)):
        shown = run([OB, "show", item], env=dev.env, check=False)
        c.facts.append("4b {} show: rc={} {}".format(name, shown.returncode, shown.stdout[:400].replace("\n", " ")))
        states[name] = state_of(shown.returncode == 0, shown.stdout)
    try:
        got = agent.tool("get_task", id=item)
        c.facts.append("4b server get_task: {}".format(str(got)[:400]))
        states["server"] = state_of(True, json.dumps(got))
    except RuntimeError:
        states["server"] = "deleted"
    c.facts.append("4b states after sync: {}".format(states))
    c.true("4b A, B and server converge", len(set(states.values())) == 1, str(states))
    return c


def case5_local_mode(env):
    c = Check("Local mode untouched: no connector, no network, core tests pass")
    base = os.path.join(env.base, "case-local")
    os.makedirs(base)
    dev = Device("L", base, "http://127.0.0.1:1", "unused")
    sandbox = ["sandbox-exec", "-p", "(version 1)(allow default)(deny network*)"] if shutil.which("sandbox-exec") else []
    c.true("network-denying sandbox available", sandbox, "sandbox-exec" if sandbox else "missing: network check is weaker")

    def local(*args):
        done = run([*sandbox, OB, *args], env=dev.env, check=False)
        if done.returncode != 0:
            raise RuntimeError("openboard {} (no network) rc={}: {}".format(args[0], done.returncode, done.stderr[-300:]))
        return done.stdout

    local("project-add", "Local", "--key", "LOC")
    local("add", "LOC", "Local item", "--priority", "high")
    local("edit", "LOC-1", "--title", "Local item edited")
    shown = json.loads(local("show", "LOC-1"))
    c.eq("local add/edit works with all network denied", shown["title"], "Local item edited")
    c.eq("no connector installed", json.loads(local("connector", "list")), [])
    c.true("no connectors folder created", not os.path.exists(os.path.join(dev.dir, "connectors")))
    if not env.remote:
        c.true("server never saw this store", "LOC-1" not in open(env.log_path).read())
    return c


def case5b_core_tests(c):
    env = dict(os.environ)
    env["PATH"] = "/opt/homebrew/opt/rustup/bin:" + env["PATH"]
    done = subprocess.run(["cargo", "test", "--quiet"], cwd=os.path.join(ROOT, "core"), env=env, capture_output=True, text=True)
    results = re.findall(r"test result: (\w+)\. (\d+) passed; (\d+) failed", done.stdout)
    passed, failed = sum(int(r[1]) for r in results), sum(int(r[2]) for r in results)
    c.true("core `cargo test` passes", done.returncode == 0 and passed > 0, "rc={} passed={} failed={}".format(done.returncode, passed, failed) + ("" if passed else " " + done.stderr[-300:]))


def case6_auth(env):
    c = Check("Auth: missing, wrong, and wrong-kind tokens are rejected")
    throwaway = not env.remote or bool(os.environ.get("REMOTE_TOKEN_CMD"))
    if throwaway:
        dev_token = env.token("auth-device-" + env.run_id, "device")
        agent_token = env.token("auth-agent-" + env.run_id, "agent")
    else:  # remote without a way to make throwaway tokens: use the shared ones, never revoke them
        dev_token, agent_token = os.environ["REMOTE_DEVICE_A_TOKEN"], os.environ["REMOTE_AGENT_TOKEN"]
    mcp = env.url + "/v1/mcp"
    msg = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode()
    rows = [
        ("mcp no token", http(mcp, "POST", None, msg)[0], 401),
        ("mcp wrong token", http(mcp, "POST", "nope-" + "x" * 30, msg)[0], 401),
        ("mcp device token", http(mcp, "POST", dev_token, msg)[0], (401, 403)),
        ("sync pull no token", http(env.url + "/v1/sync/pull?since=0&device=x")[0], 401),
        ("sync pull wrong token", http(env.url + "/v1/sync/pull?since=0&device=x", token="nope-" + "x" * 30)[0], 401),
        ("sync pull agent token", http(env.url + "/v1/sync/pull?since=0&device=x", token=agent_token)[0], (401, 403)),
        ("sync push agent token", http(env.url + "/v1/sync/push", "POST", agent_token, b"")[0], (401, 403)),
        ("sync base agent token", http(env.url + "/v1/sync/base", token=agent_token)[0], (401, 403)),
        ("sync base no token", http(env.url + "/v1/sync/base")[0], 401),
    ]
    for label, got, want in rows:
        ok = got in want if isinstance(want, tuple) else got == want
        c.facts.append("{} {}: HTTP {}".format("ok  " if ok else "FAIL", label, got))
        if not ok:
            c.failures.append(label)
    c.eq("health needs no token", http(env.url + "/v1/health")[0], 200)
    ok_status = http(env.url + "/v1/sync/pull?since=0&device=x", token=dev_token)[0]
    c.eq("control: device token works on sync/pull", ok_status, 200)
    ok_mcp = http(mcp, "POST", agent_token, msg)[0]
    c.eq("control: agent token works on /v1/mcp", ok_mcp, 200)
    # revoked tokens
    if not throwaway:
        c.facts.append("skip revoke: shared tokens in use (set REMOTE_TOKEN_CMD to test revocation)")
        return c
    try:
        env.server_cli("token", "revoke", "auth-agent-" + env.run_id)
        c.eq("revoked agent token is rejected", http(mcp, "POST", agent_token, msg)[0], 401)
    except RuntimeError as error:
        c.facts.append("FAIL token revoke: {}".format(error))
        c.failures.append("token revoke")
    return c


def main():
    only = set(filter(None, os.environ.get("CASES", "").split(",")))
    env = Env()
    cases = [("1", case1_demo), ("2", case2_disjoint), ("3", case3_conflict), ("4", case4_delete_vs_edit),
             ("5", case5_local_mode), ("6", case6_auth)]
    print("work dir:", env.base)
    try:
        env.start_server()
        print("server up at", env.url)
        for number, fn in cases:
            if only and number not in only:
                continue
            try:
                result = fn(env)
                if number == "5":
                    case5b_core_tests(result)
            except Exception as error:  # a crash is a failure with its message as evidence
                result = Check(fn.__doc__ or fn.__name__)
                result.facts.append("FAIL exception: {}".format(error))
                result.failures.append("exception")
            RESULTS.append((number, result))
            print("\n[{}] case {}: {}".format("PASS" if not result.failures else "FAIL", number, result.label))
            for fact in result.facts:
                print("    " + fact)
    finally:
        env.stop()
        if os.environ.get("KEEP"):
            print("kept", env.base)
        else:
            shutil.rmtree(env.base, ignore_errors=True)
    failed = [n for n, r in RESULTS if r.failures]
    print("\nSUMMARY: {}/{} cases passed{}".format(len(RESULTS) - len(failed), len(RESULTS), "; failed: " + ",".join(failed) if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Tests the OpenBoard Server connector against the real server: the `openboard-server` binary on a
local port with a temporary data folder, two device stores, and the `openboard` command.

    python3 connectors/server/test.py [path/to/openboard [path/to/openboard-server]]

Defaults: core/target/debug/openboard (`cd core && cargo build`) and
server/target/debug/openboard-server (`cd server && cargo build`).
"""
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
OPENBOARD = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else os.path.join(REPO, "core/target/debug/openboard"))
SERVER = os.path.abspath(sys.argv[2] if len(sys.argv) > 2 else os.path.join(REPO, "server/target/debug/openboard-server"))
sys.dont_write_bytecode = True


def check(condition, what):
    if not condition:
        raise AssertionError(what)
    print("ok  " + what.split("\n")[0])


class Device:
    def __init__(self, root, name, url, token):
        folder = os.path.join(root, name)
        os.makedirs(folder)
        self.store = os.path.join(folder, "store.sqlite")
        open(self.store, "w").close()
        self.ob("connector", "add", HERE, "--yes")
        self.ob("connector", "set", "server", "url", url)
        self.ob("connector", "set", "server", "device_name", "Mac " + name)
        self.ob("connector", "set", "server", "token", stdin=token)

    def ob(self, *args, stdin=None, ok=True):
        env = dict(os.environ, OPENBOARD_SECRETS="file", OPENBOARD_ACTOR="tester")
        done = subprocess.run([OPENBOARD, "--store", self.store, *args], input=stdin, text=True,
                              capture_output=True, env=env)
        if ok and done.returncode != 0:
            raise AssertionError("openboard {} failed: {}{}".format(" ".join(args), done.stdout, done.stderr))
        return done

    def json(self, *args):
        return json.loads(self.ob(*args).stdout)

    def run(self, *flags):
        return json.loads(self.ob("connector", "run", "server", *flags).stdout)

    def fails(self):
        """A run that stops with an error: the error's JSON, which the command prints on stderr."""
        done = self.ob("connector", "run", "server", ok=False)
        check(done.returncode != 0, "the run fails")
        return json.loads(done.stderr.split("openboard:", 1)[1])

    def sync(self):
        return self.run()["status"]

    def board(self):
        export = self.json("export")
        tasks = {(t["id"], t["title"], t["priority"], t["lane_id"], tuple(sorted(t.get("label_ids", []))),
                  t.get("archived_at") is not None) for t in export["tasks"]}
        return tasks, {(p["id"], p["name"]) for p in export["projects"]}


def main():
    root = tempfile.mkdtemp(prefix="server-test-")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    data = os.path.join(root, "data")
    env = dict(os.environ, OPENBOARD_DATA=data, OPENBOARD_BIND="127.0.0.1:{}".format(port))
    url = "http://127.0.0.1:{}".format(port)

    def token(name, kind):
        done = subprocess.run([SERVER, "token", "add", name, "--kind", kind], env=env, capture_output=True,
                              text=True, check=True)
        return done.stdout.strip()

    device_token, agent_token = token("mac-a", "device"), token("claude", "agent")
    other_token = token("mac-b", "device")
    server = subprocess.Popen([SERVER], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try:
                urllib.request.urlopen(url + "/v1/health", timeout=1).read()
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise AssertionError("the server didn't start")

        a = Device(root, "A", url, device_token)
        # A board from before the change feed existed: its rows have no change lines.
        a.ob("import", os.path.join(REPO, "samples", "sample-data.json"))
        with sqlite3.connect(a.store) as db:
            db.execute("DELETE FROM change_feed")
            db.execute("DELETE FROM field_clock")
        b = Device(root, "B", url, other_token)

        check(a.run("--check")["answer"]["ok"], "check passes with a device token")
        check(a.sync() == "Up to date", "A sends its board as a base")
        check(b.sync().startswith("Received"), "B receives A's board from the server")
        check(a.board() == b.board(), "A and B have the same board")
        check(len(b.board()[0]) == 56, "B has all 56 work items")

        task, other = b.json("tasks", "WEB")[0]["id"], b.json("tasks", "WEB")[1]["id"]
        b.ob("edit", task, "--title", "Renamed on B", "--priority", "urgent")
        a.ob("add", "WEB", "Made on A", "--label", "Bug")
        a.ob("move", other, "doing")
        b.sync(), a.sync(), b.sync()
        check(a.board() == b.board(), "edits from both devices meet through the server")
        check(any(t[1] == "Renamed on B" for t in a.board()[0]), "A has B's rename")
        check(any(t[1] == "Made on A" for t in b.board()[0]), "B has A's new item")

        a.ob("edit", task, "--title", "A's title")
        time.sleep(0.01)
        b.ob("edit", task, "--title", "B's later title")
        a.sync(), b.sync(), a.sync()
        check({d.json("show", task)["title"] for d in (a, b)} == {"B's later title"}, "the later edit wins on both")

        check(a.sync() == "Up to date" and b.sync() == "Up to date", "nothing echoes back")

        # The server holds the board while both devices are away; a device that joins late gets it.
        c = Device(root, "C", url, token("mac-c", "device"))
        check(c.sync().startswith("Received") and c.board() == a.board(), "a late device gets the whole board")

        # Tokens: a wrong kind and a revoked token both stop the run and point at the token.
        wrong = Device(root, "W", url, agent_token)
        answer = wrong.fails()
        check(answer.get("setting") == "token", "an agent token can't sync: {}".format(answer["error"]))
        subprocess.run([SERVER, "token", "revoke", "mac-b"], env=env, capture_output=True, check=True)
        answer = b.fails()
        check(answer.get("setting") == "token", "a revoked token is refused: {}".format(answer["error"]))
        print("all passed")
    finally:
        server.terminate()
        server.wait(timeout=10)
        shutil.rmtree(root)


if __name__ == "__main__":
    main()

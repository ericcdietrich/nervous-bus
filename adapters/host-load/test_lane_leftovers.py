"""lane-leftovers: only what a gone agent left behind and nobody uses."""
import importlib.machinery
import importlib.util
import unittest
from pathlib import Path

_loader = importlib.machinery.SourceFileLoader("lane_leftovers", str(Path(__file__).with_name("lane-leftovers")))
ll = importlib.util.module_from_spec(importlib.util.spec_from_loader("lane_leftovers", _loader))
_loader.exec_module(ll)

LANE = str(Path.home() / "data2/orca/game/_evidence/2026-01-02/hair/scratch")


def found(connected=(), **change):
    """What is found of one server on port 80 whose agent is gone, after `change`."""
    p = {"pid": 9, "name": "node", "detached": True, "started": 1, "mb": 1, "tab": "gone", "cwd": LANE,
         "unit": "orca_pty_7.scope", "command": "node desk.mjs"} | change
    agent = {"pid": 3, "name": "claude", "detached": False, "tab": "busy", "cwd": LANE, "unit": "", "command": "claude"}
    served = {} if p["command"] == "bash wait.sh" else {9: {"80"}}
    return [q["agent"] for q in ll.leftovers({q["pid"]: q for q in (p, agent)}, served, set(connected))]


class Leftovers(unittest.TestCase):
    def test_the_server_of_a_gone_agent(self):
        self.assertEqual(found(), [False])

    def test_the_server_of_a_running_agent_is_marked(self):
        self.assertEqual(found(tab="busy"), [True])

    def test_a_test_browser_that_lost_its_script(self):
        at = "/cache/ms-playwright/chromium-1/chrome"
        self.assertEqual(found(name="chrome", command=at, unit="app-chromium-9.scope"), [False])
        self.assertEqual(found(name="chrome", command=at, detached=False), [])

    def test_what_is_never_touched(self):
        for why, change in {"somebody is connected": {"connected": ["80"]}, "it waits": {"command": "bash wait.sh"},
                            "its script still runs": {"detached": False}, "a unit of its own": {"unit": "page.service"},
                            "shared by all": {"name": "adb"}, "no agent started it": {"tab": None},
                            "outside any lane": {"cwd": "/"}}.items():
            with self.subTest(why):
                self.assertEqual(found(**change), [])


if __name__ == "__main__":
    unittest.main()

"""Integrationstest med rigtige HTTP-servere i separate Python-processer.

Tester Bully og websiden lokalt. Dette er ikke et Kubernetes-forsøg.
"""

import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import unittest

import aiohttp
from aiohttp import web

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "local"


class ClusterTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        RESULTS.mkdir(parents=True, exist_ok=True)
        self.case_results = RESULTS / self._testMethodName
        self.case_results.mkdir(parents=True, exist_ok=True)
        self.started = set()
        self.processes = {}
        self.logs = []
        self.sockets = [socket.socket() for _ in range(3)]
        for sock in self.sockets:
            sock.bind(("127.0.0.1", 0))
        self.ports = [sock.getsockname()[1] for sock in self.sockets]
        self.urls = [f"http://127.0.0.1:{port}" for port in self.ports]
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5))

    def start(self, number):
        sock = self.sockets[number - 1]
        sock.close()
        env = dict(os.environ, NODE_ID=str(number), POD_IP="127.0.0.1",
                   POD_NAME=f"local-{number}", WEB_PORT=str(self.ports[number - 1]),
                   PEER_URLS=",".join(self.urls))
        mode = "a" if number in self.started else "w"
        self.started.add(number)
        log = (self.case_results / f"node-{number}.log").open(mode, encoding="utf-8")
        self.logs.append(log)
        self.processes[number] = subprocess.Popen(
            [sys.executable, "-X", "utf8", "-u", "app.py"], cwd=ROOT, env=env,
            stdout=log, stderr=subprocess.STDOUT,
        )

    async def stop(self, number):
        process = self.processes.pop(number)
        process.kill()  # Et brat processtop, uden en COORDINATOR-besked.
        await asyncio.to_thread(process.wait, timeout=5)

    async def get(self, number, path, headers=None):
        async with self.session.get(self.urls[number - 1] + path, headers=headers) as response:
            text = await response.text()
            return response.status, text

    async def wait_for_leader(self, expected, timeout=12):
        start = time.perf_counter()
        while time.perf_counter() - start < timeout:
            try:
                leaders = []
                for number in self.processes:
                    status, text = await self.get(number, "/status")
                    self.assertEqual(status, 200)
                    leader = json.loads(text)["leader"]
                    leaders.append(leader["id"] if leader else None)
                if leaders and all(leader == expected for leader in leaders):
                    return round((time.perf_counter() - start) * 1000, 3)
            except (aiohttp.ClientError, asyncio.TimeoutError):
                pass
            await asyncio.sleep(0.1)
        self.fail(f"Pods blev ikke enige om leder {expected}")

    async def test_election_failure_recovery_and_web(self):
        for number in (1, 2, 3):
            self.start(number)
        startup_ms = await self.wait_for_leader(3)
        cookies = set((ROOT / "cookies.txt").read_text(encoding="utf-8").splitlines())
        self.assertEqual(len(cookies), 32)
        for number in (1, 2, 3):
            status, html = await self.get(number, "/")
            self.assertEqual(status, 200)
            self.assertIn('id="button"', html)
            status, text = await self.get(number, "/fortune")
            self.assertEqual(status, 200)
            self.assertIn(json.loads(text)["fortune"], cookies)
            self.assertEqual(json.loads(text)["leader"]["id"], 3)
        # Followers må ikke lave en cookie, når en besked allerede er videresendt.
        status, _ = await self.get(1, "/fortune", {"X-Forwarded-By-Pod": "test"})
        self.assertEqual(status, 503)

        await self.stop(3)
        failover_ms = await self.wait_for_leader(2)
        for number in (1, 2):
            status, text = await self.get(number, "/fortune")
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(text)["leader"]["id"], 2)

        # 100 samtidige forespørgsler må stadig alle få cookies fra lederen.
        responses = await asyncio.gather(*(self.get(1, "/fortune") for _ in range(100)))
        self.assertTrue(all(status == 200 and json.loads(text)["leader"]["id"] == 2
                            for status, text in responses))
        self.start(3)
        recovery_ms = await self.wait_for_leader(3)
        await self.stop(3)
        await self.wait_for_leader(2)
        await self.stop(2)
        await self.wait_for_leader(1)
        status, text = await self.get(1, "/fortune")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(text)["leader"]["id"], 1)
        (RESULTS / "summary.json").write_text(json.dumps({
            "environment": "Lokale Python-processer; ikke Kubernetes",
            "startup_convergence_ms": startup_ms, "failover_convergence_ms": failover_ms,
            "higher_node_rejoin_ms": recovery_ms, "concurrent_requests_ok": 100,
            "checks": ["højeste ID vinder", "32 cookies", "videresendelse", "ingen proxy-løkke",
                       "lederfejl", "højere ID vender tilbage", "gentagne fejl", "én overlevende"],
        }, indent=2, ensure_ascii=False), encoding="utf-8")

    async def test_ok_sender_crashes_before_coordinator(self):
        # Falsk pod 3 svarer OK, men stopper før den annoncerer en leder.
        alive = True
        async def status(request):
            if not alive:
                raise web.HTTPServiceUnavailable()
            return web.json_response({"node": {"id": 3, "url": self.urls[2], "name": "crashes"},
                                      "leader": None})
        async def election(request):
            nonlocal alive
            alive = False
            return web.json_response({"answer": "OK"})
        fake = web.Application()
        fake.add_routes([web.get("/status", status), web.post("/election", election)])
        runner = web.AppRunner(fake)
        await runner.setup()
        self.sockets[2].close()
        await web.TCPSite(runner, "127.0.0.1", self.ports[2]).start()
        try:
            self.start(1)
            self.start(2)
            await self.wait_for_leader(2)
            self.assertFalse(alive, "Testen skal faktisk have sendt Election til pod 3")
        finally:
            await runner.cleanup()

    async def asyncTearDown(self):
        for number in list(self.processes):
            await self.stop(number)
        await self.session.close()
        for log in self.logs:
            log.close()
        for sock in self.sockets:
            sock.close()


if __name__ == "__main__":
    unittest.main()

"""En lille fortune-cookie-server med Bully-ledervalg over HTTP."""

import asyncio
import contextlib
import ipaddress
import logging
import os
from pathlib import Path
import random
import socket

import aiohttp
from aiohttp import web

ROOT = Path(__file__).parent
LOG = logging.getLogger("bully")


class Bully:
    def __init__(self):
        ip = os.getenv("POD_IP", "127.0.0.1")
        self.port = int(os.getenv("WEB_PORT", "8080"))
        # Pod-IP'er er unikke i dette IPv4-cluster. Derfor kræves ingen tilfældige ID'er.
        self.me = {
            "id": int(os.getenv("NODE_ID", str(int(ipaddress.IPv4Address(ip))))),
            "url": f"http://{ip}:{self.port}",
            "name": os.getenv("POD_NAME", socket.gethostname()),
        }
        self.peers = []
        self.leader = None
        self.election_task = None
        self.coordinator_received = asyncio.Event()
        self.cookies = (ROOT / "cookies.txt").read_text(encoding="utf-8").splitlines()

    async def send(self, method, url, data=None):
        """Alle interne beskeder har timeout og bruger den samme HTTP-session."""
        try:
            async with self.session.request(method, url, json=data) as response:
                response.raise_for_status()
                return await response.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            return None

    async def discover(self):
        # PEER_URLS bruges kun til lokale tests med flere porte på samme computer.
        if "PEER_URLS" in os.environ:
            urls = os.environ["PEER_URLS"].split(",")
        else:
            try:
                addresses = await asyncio.wait_for(
                    asyncio.get_running_loop().getaddrinfo(
                        os.getenv("HEADLESS_SERVICE", "fortune-peers"), self.port,
                        family=socket.AF_INET, type=socket.SOCK_STREAM,
                    ), timeout=1,
                )
                urls = {f"http://{item[4][0]}:{self.port}" for item in addresses}
            except (OSError, asyncio.TimeoutError):
                LOG.warning("DNS-opslag mislykkedes; prøver igen næste runde")
                return  # Behold sidste kendte liste ved en midlertidig DNS-fejl.
        replies = await asyncio.gather(*(
            self.send("GET", url + "/status")
            for url in urls if url and url != self.me["url"]
        ))
        self.peers = [reply["node"] for reply in replies if reply]

    def start_election(self):
        # En pod må kun have ét valg kørende ad gangen.
        if self.election_task is None or self.election_task.done():
            self.election_task = asyncio.create_task(self.elect())

    async def elect(self):
        while True:
            self.leader = None
            self.coordinator_received.clear()
            await self.discover()
            higher = [p for p in self.peers if p["id"] > self.me["id"]]
            LOG.info("ELECTION node=%s higher=%s", self.me["id"], [p["id"] for p in higher])
            replies = await asyncio.gather(*(
                self.send("POST", p["url"] + "/election", self.me) for p in higher
            ))
            if self.coordinator_received.is_set():
                return
            if not any(replies):
                # Ingen højere pod svarede OK. Jeg bliver leder og fortæller de andre det.
                self.leader = self.me
                LOG.info("LEADER id=%s pod=%s", self.me["id"], self.me["name"])
                await asyncio.gather(*(
                    self.send("POST", p["url"] + "/coordinator", self.me)
                    for p in self.peers
                ))
                return
            try:
                # OK betyder: En højere pod overtager valget.
                await asyncio.wait_for(self.coordinator_received.wait(), timeout=2)
                return
            except asyncio.TimeoutError:
                LOG.info("Ingen COORDINATOR; starter valget igen")

    async def monitor(self):
        await asyncio.sleep(2)  # Lad HTTP-serverne starte, før første valg.
        while True:
            await self.discover()
            election_running = self.election_task and not self.election_task.done()
            if not election_running:
                if self.leader is None:
                    self.start_election()
                elif any(p["id"] > self.leader["id"] for p in self.peers):
                    self.start_election()  # En højere pod er kommet tilbage.
                elif self.leader != self.me:
                    reply = await self.send("GET", self.leader["url"] + "/status")
                    if not reply or reply["leader"] != self.leader:
                        LOG.info("LEADER_FAILED id=%s", self.leader["id"])
                        self.start_election()
            await asyncio.sleep(1)

    async def status(self, request):
        return web.json_response({"node": self.me, "leader": self.leader})

    async def election(self, request):
        sender = await request.json()
        if sender["id"] >= self.me["id"]:
            raise web.HTTPBadRequest(text="Election skal sendes til et højere ID")
        LOG.info("OK from=%s to=%s", self.me["id"], sender["id"])
        self.start_election()
        return web.json_response({"answer": "OK"})

    async def coordinator(self, request):
        candidate = await request.json()
        if candidate["id"] < self.me["id"]:
            self.start_election()
            raise web.HTTPConflict(text="Jeg har et højere ID")
        self.leader = candidate
        self.coordinator_received.set()
        LOG.info("COORDINATOR id=%s", candidate["id"])
        return web.json_response({"answer": "OK"})

    async def health(self, request):
        # Followers skal også være Ready, så service discovery ikke låser sig fast.
        return web.Response(text="ok")

    async def website(self, request):
        if self.leader == self.me:
            headers = {"Cache-Control": "no-store"}
            if request.path == "/":
                return web.Response(
                    text=(ROOT / "index.html").read_text(encoding="utf-8"),
                    content_type="text/html", headers=headers,
                )
            return web.json_response(
                {"fortune": random.choice(self.cookies), "leader": self.me}, headers=headers,
            )
        # Service kan vælge en follower. Den videresender højst én gang til lederen.
        # Headeren forhindrer en proxy-løkke, hvis pods kortvarigt er uenige.
        if self.leader and "X-Forwarded-By-Pod" not in request.headers:
            try:
                async with self.session.get(
                    self.leader["url"] + request.path,
                    headers={"X-Forwarded-By-Pod": self.me["name"]},
                    timeout=aiohttp.ClientTimeout(total=3),
                ) as response:
                    return web.Response(
                        body=await response.read(), status=response.status,
                        headers={"Content-Type": response.headers["Content-Type"],
                                 "Cache-Control": "no-store"},
                    )
            except (aiohttp.ClientError, asyncio.TimeoutError):
                self.start_election()
        return web.Response(status=503, text="Leder vælges. Prøv igen om lidt.",
                            headers={"Retry-After": "1", "Cache-Control": "no-store"})

    async def background(self, app):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=0.7))
        monitor_task = asyncio.create_task(self.monitor())
        try:
            yield
        finally:
            tasks = [monitor_task, self.election_task]
            for task in tasks:
                if task:
                    task.cancel()
            for task in tasks:
                if task:
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
            await self.session.close()

    def application(self):
        app = web.Application()
        app.add_routes([
            web.get("/", self.website), web.get("/fortune", self.website),
            web.get("/status", self.status), web.get("/health", self.health),
            web.post("/election", self.election), web.post("/coordinator", self.coordinator),
        ])
        app.cleanup_ctx.append(self.background)
        return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    node = Bully()
    web.run_app(node.application(), host="0.0.0.0", port=node.port, access_log=None)

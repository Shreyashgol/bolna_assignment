#!/usr/bin/env python3
"""
OpenAI Status Monitor — Web Dashboard Backend
==============================================
FastAPI server with:
  • REST endpoints for status data (/api/status, /api/incidents)
  • WebSocket endpoint (/ws) for real-time push to browser clients
  • Background poller that fetches from Atlassian Statuspage API
  • Serves the static frontend from ./static/

Run:
    python app.py
    # → http://localhost:8000
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("status_dashboard")


class ConnectionManager:
    """Manages WebSocket connections and broadcasts data to all clients."""

    def __init__(self) -> None:
        self._connections: list[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._connections.append(ws)
        logger.info("WebSocket client connected (%d total)", len(self._connections))

    def disconnect(self, ws: WebSocket) -> None:
        self._connections.remove(ws)
        logger.info("WebSocket client disconnected (%d total)", len(self._connections))

    async def broadcast(self, data: dict[str, Any]) -> None:
        """Send JSON payload to all connected clients."""
        dead: list[WebSocket] = []
        for ws in self._connections:
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._connections.remove(ws)

    @property
    def count(self) -> int:
        return len(self._connections)


manager = ConnectionManager()


class StatusStore:
    """Thread-safe in-memory store for the latest status data."""

    def __init__(self) -> None:
        self.components: list[dict[str, Any]] = []
        self.incidents: list[dict[str, Any]] = []
        self.page_status: dict[str, str] = {
            "description": "Loading…",
            "indicator": "none",
        }
        self.last_updated: str = ""
        self._seen_updates: set[tuple[str, str]] = set()

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serialisable snapshot of the current state."""
        return {
            "type": "full_update",
            "page_status": self.page_status,
            "components": self.components,
            "incidents": self.incidents,
            "last_updated": self.last_updated,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    def has_new_update(self, incident_id: str, update_id: str) -> bool:
        key = (incident_id, update_id)
        if key in self._seen_updates:
            return False
        self._seen_updates.add(key)
        return True


store = StatusStore()


BASE_URL = "https://status.openai.com"
POLL_INTERVAL = 30  # seconds


async def poll_status_api() -> None:
    """Background task: poll OpenAI Statuspage and push updates via WS."""
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(15.0, connect=10.0),
        follow_redirects=True,
    ) as client:
        interval = POLL_INTERVAL
        while True:
            try:
                changed = False

                resp = await client.get(f"{BASE_URL}/api/v2/summary.json")
                if resp.status_code == 429:
                    retry = int(resp.headers.get("Retry-After", "60"))
                    logger.warning("Rate-limited on summary — retry in %ds", retry)
                    await asyncio.sleep(retry)
                    continue
                resp.raise_for_status()
                summary = resp.json()

                new_components = summary.get("components", [])
                new_page_status = summary.get("status", store.page_status)

                if (
                    new_page_status != store.page_status
                    or _components_changed(store.components, new_components)
                ):
                    changed = True

                store.components = new_components
                store.page_status = new_page_status

                resp = await client.get(f"{BASE_URL}/api/v2/incidents.json")
                if resp.status_code == 429:
                    retry = int(resp.headers.get("Retry-After", "60"))
                    logger.warning("Rate-limited on incidents — retry in %ds", retry)
                    await asyncio.sleep(retry)
                    continue
                resp.raise_for_status()
                incidents_data = resp.json()

                new_incidents = incidents_data.get("incidents", [])

                for inc in new_incidents:
                    for upd in inc.get("incident_updates", []):
                        if store.has_new_update(inc["id"], upd["id"]):
                            changed = True

                store.incidents = new_incidents
                store.last_updated = datetime.now(timezone.utc).isoformat()

                if changed and manager.count > 0:
                    await manager.broadcast(store.snapshot())

                interval = POLL_INTERVAL

            except httpx.HTTPError as exc:
                logger.error("Poll error: %s", exc)
                interval = min(interval * 2, 300)
            except json.JSONDecodeError:
                logger.error("Malformed JSON from API")
                interval = min(interval * 2, 300)
            except Exception as exc:
                logger.exception("Unexpected poll error: %s", exc)
                interval = min(interval * 2, 300)

            await asyncio.sleep(interval)


def _components_changed(
    old: list[dict[str, Any]], new: list[dict[str, Any]]
) -> bool:
    """Quick check: did any component status change?"""
    old_map = {c.get("id"): c.get("status") for c in old}
    for c in new:
        if old_map.get(c.get("id")) != c.get("status"):
            return True
    return False


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start the background poller on startup."""
    import os
    # Only run background task in local development, not on Vercel
    if os.getenv("VERCEL") != "1":
        task = asyncio.create_task(poll_status_api())
        logger.info("Background poller started.")
        yield
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    else:
        yield


app = FastAPI(
    title="OpenAI Status Monitor",
    description="Real-time dashboard for OpenAI service status",
    lifespan=lifespan,
)


async def fetch_live_status():
    """Fetch status directly from API (for serverless environments)."""
    async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as client:
        try:
            resp = await client.get(f"{BASE_URL}/api/v2/summary.json")
            resp.raise_for_status()
            summary = resp.json()
            
            resp_inc = await client.get(f"{BASE_URL}/api/v2/incidents.json")
            resp_inc.raise_for_status()
            incidents_data = resp_inc.json()
            
            return {
                "type": "full_update",
                "page_status": summary.get("status", {}),
                "components": summary.get("components", []),
                "incidents": incidents_data.get("incidents", []),
                "last_updated": datetime.now(timezone.utc).isoformat(),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        except Exception as e:
            logger.error(f"Error fetching live status: {e}")
            return store.snapshot()


@app.get("/api/status")
async def get_status():
    """Return the full status snapshot."""
    import os
    if os.getenv("VERCEL") == "1":
        return await fetch_live_status()
    return store.snapshot()


@app.get("/api/incidents")
async def get_incidents():
    """Return the latest incidents list."""
    return {
        "incidents": store.incidents,
        "last_updated": store.last_updated,
    }


@app.get("/api/components")
async def get_components():
    """Return the component status list."""
    return {
        "components": store.components,
        "page_status": store.page_status,
        "last_updated": store.last_updated,
    }


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    """Real-time push: send full snapshot on connect, then deltas."""
    import os
    if os.getenv("VERCEL") == "1":
        await ws.close(code=1008, reason="WebSockets not supported on Vercel")
        return
    
    await manager.connect(ws)
    try:
        await ws.send_json(store.snapshot())
        while True:
            data = await ws.receive_text()
            # Client can send "ping" to keep alive
            if data == "ping":
                await ws.send_json({"type": "pong"})
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)


@app.get("/")
async def serve_index():
    return FileResponse("static/index.html")


app.mount("/static", StaticFiles(directory="static"), name="static")


if __name__ == "__main__":
    import uvicorn

    print("🚀  Starting OpenAI Status Monitor Dashboard")
    print("   → http://localhost:8000\n")
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")

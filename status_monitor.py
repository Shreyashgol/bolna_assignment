#!/usr/bin/env python3
"""
OpenAI Status Page Monitor
==========================
An event-driven, async monitor for Atlassian Statuspage providers.
Monitors incidents, outages, and component degradation in real-time.

Usage:
    python status_monitor.py

The StatusPageMonitor class is reusable — pass any Atlassian Statuspage
base URL to monitor a different provider.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import sys
from datetime import datetime, timezone
from typing import Any

import httpx


try:
    from rich.console import Console
    from rich.text import Text

    _console = Console(stderr=False)

    def _print_styled(message: str, *, style: str = "") -> None:
        """Print a styled message using Rich."""
        _console.print(Text(message, style=style))

except ImportError:
    def _print_styled(message: str, *, style: str = "") -> None:
        """Fallback: plain print when Rich is unavailable."""
        print(message)

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("statuspage_monitor")

class StatusPageMonitor:
    """Async monitor for an Atlassian Statuspage provider.

    Parameters
    ----------
    base_url : str
        Root URL of the status page, e.g. ``"https://status.openai.com"``.
    poll_interval : float
        Base polling interval in seconds (default 30).
    max_interval : float
        Upper bound for exponential-backoff interval (default 300 = 5 min).
    """

    _INCIDENTS_PATH = "/api/v2/incidents.json"
    _SUMMARY_PATH = "/api/v2/summary.json"

    def __init__(
        self,
        base_url: str,
        *,
        poll_interval: float = 30.0,
        max_interval: float = 300.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.poll_interval = poll_interval
        self.max_interval = max_interval

        self._seen_incident_updates: set[tuple[str, str]] = set()
        self._component_status: dict[str, str] = {}

        self._running = True

    async def start(self) -> None:
        """Start monitoring.  Tries SSE first, falls back to polling."""
        provider_name = self.base_url.split("//")[-1]
        _print_styled(
            f"🚀  Starting monitor for {provider_name}",
            style="bold cyan",
        )

        # Attempt SSE; if it's not supported, fall back to polling
        sse_available = await self._try_sse()
        if not sse_available:
            logger.info("SSE not available — falling back to async polling.")
            _print_styled(
                f"ℹ️  SSE not available for {provider_name}, using async polling "
                f"(base interval {self.poll_interval}s)",
                style="yellow",
            )
            await self._poll_loop()

    async def _try_sse(self) -> bool:
        """Attempt an SSE connection.  Returns True if SSE is active.

        Atlassian Statuspage does NOT currently expose a public SSE
        endpoint, so this will almost always fall back.  The method is
        kept for forward-compatibility (some Statuspage installations
        *do* offer SSE via plugins).
        """
        sse_url = f"{self.base_url}{self._INCIDENTS_PATH}"
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                async with client.stream(
                    "GET",
                    sse_url,
                    headers={"Accept": "text/event-stream"},
                ) as response:
                    content_type = response.headers.get("content-type", "")
                    if "text/event-stream" not in content_type:
                        return False

                    _print_styled(
                        "✅  Connected to SSE stream",
                        style="bold green",
                    )
                    try:
                        await self._consume_sse_stream(response)
                    except (httpx.ReadTimeout, httpx.RemoteProtocolError):
                        logger.warning("SSE stream closed — reconnecting…")
                    return True

        except (httpx.HTTPError, OSError) as exc:
            logger.warning("SSE probe failed: %s", exc)
            return False

    async def _consume_sse_stream(
        self, response: httpx.Response
    ) -> None:
        """Read lines from an SSE stream and dispatch events."""
        buffer = ""
        async for chunk in response.aiter_text():
            buffer += chunk
            while "\n\n" in buffer:
                raw_event, buffer = buffer.split("\n\n", 1)
                data_lines = [
                    line.removeprefix("data: ")
                    for line in raw_event.splitlines()
                    if line.startswith("data:")
                ]
                if not data_lines:
                    continue
                payload = "\n".join(data_lines)
                try:
                    event_data = json.loads(payload)
                    self._process_incident_data(event_data)
                except json.JSONDecodeError:
                    logger.warning("Malformed SSE JSON payload — skipped.")


    async def _poll_loop(self) -> None:
        """Poll incidents and component status with smart backoff."""
        current_interval = self.poll_interval

        async with httpx.AsyncClient(
            timeout=httpx.Timeout(15.0, connect=10.0),
            follow_redirects=True,
        ) as client:
            await self._fetch_and_process_incidents(client, initial=True)
            await self._fetch_and_process_components(client, initial=True)

            while self._running:
                await asyncio.sleep(current_interval)

                success = True

                if not await self._fetch_and_process_incidents(client):
                    success = False

                if not await self._fetch_and_process_components(client):
                    success = False

                if success:
                    current_interval = self.poll_interval
                else:
                    current_interval = min(
                        current_interval * 2, self.max_interval
                    )
                    logger.info(
                        "Backoff — next poll in %.0fs", current_interval
                    )

    async def _fetch_and_process_incidents(
        self,
        client: httpx.AsyncClient,
        *,
        initial: bool = False,
    ) -> bool:
        """Fetch incidents from the JSON API.  Returns True on success."""
        url = f"{self.base_url}{self._INCIDENTS_PATH}"
        try:
            response = await client.get(url)

            if response.status_code == 429:
                retry_after = int(
                    response.headers.get("Retry-After", "60")
                )
                logger.warning(
                    "Rate-limited (429) — will retry after %ds", retry_after
                )
                await asyncio.sleep(retry_after)
                return False

            response.raise_for_status()
            data = response.json()

        except httpx.HTTPStatusError as exc:
            logger.error("HTTP error fetching incidents: %s", exc)
            return False
        except httpx.HTTPError as exc:
            logger.error("Network error fetching incidents: %s", exc)
            return False
        except json.JSONDecodeError:
            logger.error("Malformed JSON from incidents endpoint.")
            return False

        incidents: list[dict[str, Any]] = data.get("incidents", [])
        self._process_incidents(incidents, initial=initial)
        return True

    def _process_incidents(
        self,
        incidents: list[dict[str, Any]],
        *,
        initial: bool = False,
    ) -> None:
        """Deduplicate and print incident updates."""
        for incident in incidents:
            incident_id: str = incident.get("id", "unknown")
            incident_name: str = incident.get("name", "Unknown Incident")
            incident_status: str = incident.get("status", "unknown")

            components = incident.get("components", [])
            if components:
                component_name = ", ".join(
                    c.get("name", "Unknown") for c in components
                )
            else:
                component_name = incident_name

            updates: list[dict[str, Any]] = incident.get(
                "incident_updates", []
            )
            if not updates:
                continue

            latest_update = updates[0]
            update_id: str = latest_update.get("id", "")
            update_body: str = (
                latest_update.get("body", "").strip()
                or f"Status changed to {latest_update.get('status', 'unknown')}"
            )
            update_status: str = latest_update.get("status", "unknown")
            update_time_raw: str = latest_update.get(
                "display_at",
                latest_update.get("created_at", ""),
            )

            dedup_key = (incident_id, update_id)
            if dedup_key in self._seen_incident_updates:
                continue  

            self._seen_incident_updates.add(dedup_key)

            if initial and incident_status == "resolved":
                continue

            timestamp_str = self._format_timestamp(update_time_raw)

            _print_styled(
                f"[{timestamp_str}] Product: {component_name}",
                style="bold white",
            )
            _print_styled(
                f"Status: {update_body}",
                style="yellow",
            )
            _print_styled(
                f"Incident: {incident_name} | State: {update_status}",
                style="bold magenta",
            )
            _print_styled("─" * 40, style="dim")

    def _process_incident_data(self, data: dict[str, Any]) -> None:
        """Process a single incident event (used by SSE path)."""
        incidents = data.get("incidents", [data] if "id" in data else [])
        self._process_incidents(incidents)

    async def _fetch_and_process_components(
        self,
        client: httpx.AsyncClient,
        *,
        initial: bool = False,
    ) -> bool:
        """Fetch summary and flag any degraded components."""
        url = f"{self.base_url}{self._SUMMARY_PATH}"
        try:
            response = await client.get(url)

            if response.status_code == 429:
                retry_after = int(
                    response.headers.get("Retry-After", "60")
                )
                logger.warning(
                    "Rate-limited on summary endpoint — retry in %ds",
                    retry_after,
                )
                await asyncio.sleep(retry_after)
                return False

            response.raise_for_status()
            data = response.json()

        except httpx.HTTPStatusError as exc:
            logger.error("HTTP error fetching summary: %s", exc)
            return False
        except httpx.HTTPError as exc:
            logger.error("Network error fetching summary: %s", exc)
            return False
        except json.JSONDecodeError:
            logger.error("Malformed JSON from summary endpoint.")
            return False

        components: list[dict[str, Any]] = data.get("components", [])
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

        for component in components:
            comp_id: str = component.get("id", "unknown")
            comp_name: str = component.get("name", "Unknown")
            comp_status: str = component.get("status", "unknown")
            prev_status = self._component_status.get(comp_id)

            self._component_status[comp_id] = comp_status

            should_print = False
            if initial and comp_status != "operational":
                should_print = True
            elif prev_status is not None and prev_status != comp_status:
                should_print = True

            if should_print:
                status_labels = {
                    "operational": "✅ Operational",
                    "degraded_performance": "⚠️  Degraded Performance",
                    "partial_outage": "🟡 Partial Outage",
                    "major_outage": "🔴 Major Outage",
                    "under_maintenance": "🔧 Under Maintenance",
                }
                friendly = status_labels.get(comp_status, comp_status)

                _print_styled(
                    f"[{now_str}] Product: {comp_name}",
                    style="bold white",
                )
                _print_styled(
                    f"Status: {friendly}",
                    style="yellow" if comp_status == "operational" else "bold red",
                )
                _print_styled(
                    f"Incident: Component degradation detected | State: {comp_status}",
                    style="bold magenta",
                )
                _print_styled("─" * 40, style="dim")

        if initial:
            page_status = data.get("status", {})
            description = page_status.get("description", "Unknown")
            _print_styled(
                f"📊  Overall status: {description}",
                style="bold green" if description == "All Systems Operational" else "bold yellow",
            )
            _print_styled("─" * 40, style="dim")

        return True

    def stop(self) -> None:
        """Signal the monitor to stop after the current poll cycle."""
        self._running = False

    @staticmethod
    def _format_timestamp(iso_string: str) -> str:
        """Convert an ISO-8601 timestamp to ``YYYY-MM-DD HH:MM:SS``."""
        if not iso_string:
            return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        try:
            dt = datetime.fromisoformat(iso_string.replace("Z", "+00:00"))
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except (ValueError, TypeError):
            return iso_string


async def _main() -> None:
    """Entry point: creates one or more monitors and runs them."""

    providers = [
        "https://status.openai.com",
    ]

    monitors: list[StatusPageMonitor] = []
    for url in providers:
        monitors.append(StatusPageMonitor(url))

    loop = asyncio.get_running_loop()

    def _shutdown_handler() -> None:
        _print_styled("\n⏹  Shutting down monitors…", style="bold red")
        for m in monitors:
            m.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown_handler)
        except NotImplementedError:
            pass

    _print_styled(
        f"🔍  Monitoring {len(providers)} provider(s)…\n",
        style="bold cyan",
    )
    await asyncio.gather(*(m.start() for m in monitors))


if __name__ == "__main__":
    monitor = StatusPageMonitor("https://status.openai.com")
    try:
        asyncio.run(monitor.start())
    except KeyboardInterrupt:
        _print_styled("\n👋  Monitor stopped by user.", style="bold red")

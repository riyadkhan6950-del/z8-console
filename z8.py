import asyncio
import re
import time
from datetime import datetime
from typing import Tuple
from urllib.parse import urlparse

try:
    import aiohttp
    from aiohttp import ClientTimeout, TCPConnector
except ImportError:
    raise SystemExit("Error: Please install 'aiohttp' (pip install aiohttp)")

COLORS = {
    "GREEN": "\033[38;5;82m",
    "MINT": "\033[38;5;120m",
    "CYAN": "\033[96m",
    "RED": "\033[91m",
    "YELLOW": "\033[93m",
    "BOLD": "\033[1m",
    "DIM": "\033[90m",
    "RESET": "\033[0m",
    "WHITE": "\033[97m",
}

ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def visible_len(text: str) -> int:
    return len(ANSI_RE.sub("", text))


class AsyncEndpointMonitor:
    def __init__(self, concurrency: int = 4, timeout_sec: float = 5.0):
        self.concurrency = max(1, concurrency)
        self.timeout = ClientTimeout(total=timeout_sec)
        self.stats = {"ok": 0, "err": 0, "rtt_sum": 0.0}

    def clear_screen(self) -> None:
        print("\033[2J\033[H", end="")

    def draw_box(self, lines: list[str], width: int = 72, title_color: str = COLORS["CYAN"]) -> None:
        inner = width - 4
        print(f"{title_color}╔{'═' * (width - 2)}╗{COLORS['RESET']}")
        for line in lines:
            pad = max(0, inner - visible_len(line))
            print(
                f"{title_color}║{COLORS['RESET']} {line}{' ' * pad} "
                f"{title_color}║{COLORS['RESET']}"
            )
        print(f"{title_color}╚{'═' * (width - 2)}╝{COLORS['RESET']}")

    def parse_target(self, raw: str) -> Tuple[str, str, int]:
        cleaned = raw.strip() or "http://127.0.0.1:8000"
        if "://" not in cleaned:
            cleaned = f"http://{cleaned}"
        parsed = urlparse(cleaned)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        return parsed.geturl(), host, port

    async def _worker(self, session: aiohttp.ClientSession, url: str, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            start = time.perf_counter()
            try:
                async with session.get(url, timeout=self.timeout) as resp:
                    await resp.read()
                    elapsed_ms = (time.perf_counter() - start) * 1000
                    if 200 <= resp.status < 500:
                        self.stats["ok"] += 1
                    else:
                        self.stats["err"] += 1
                    self.stats["rtt_sum"] += elapsed_ms
            except Exception:
                self.stats["err"] += 1
            await asyncio.sleep(0.5)

    async def run_monitor(self, endpoint: str, host: str, port: int, duration_sec: int = 15) -> None:
        self.stats = {"ok": 0, "err": 0, "rtt_sum": 0.0}
        stop_event = asyncio.Event()
        start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        self.clear_screen()
        self.draw_box([
            f"{COLORS['GREEN']}{COLORS['BOLD']}ASYNC ENDPOINT MONITOR{COLORS['RESET']}",
            f"{COLORS['BOLD']}Target :{COLORS['RESET']} {endpoint} ({host}:{port})",
            f"{COLORS['BOLD']}Started:{COLORS['RESET']} {start_time}   {COLORS['MINT']}Workers:{COLORS['RESET']} {self.concurrency}",
        ])
        print()

        connector = TCPConnector(limit=self.concurrency, ssl=True)
        async with aiohttp.ClientSession(connector=connector) as session:
            workers = [
                asyncio.create_task(self._worker(session, endpoint, stop_event))
                for _ in range(self.concurrency)
            ]

            deadline = time.monotonic() + duration_sec
            try:
                while time.monotonic() < deadline:
                    total = self.stats["ok"] + self.stats["err"]
                    avg_rtt = (self.stats["rtt_sum"] / self.stats["ok"]) if self.stats["ok"] else 0.0
                    ratio = min(1.0, self.stats["ok"] / total) if total else 0.0
                    bar_len = int(ratio * 24)
                    bar = "█" * bar_len + "░" * (24 - bar_len)

                    print(
                        f"\r{COLORS['GREEN']}[{bar}]{COLORS['RESET']} "
                        f"{COLORS['WHITE']}OK:{self.stats['ok']}{COLORS['RESET']} | "
                        f"{COLORS['RED']}ERR:{self.stats['err']}{COLORS['RESET']} | "
                        f"{COLORS['MINT']}AVG:{avg_rtt:.1f}ms{COLORS['RESET']} | "
                        f"{COLORS['DIM']}TOTAL:{total}{COLORS['RESET']}   ",
                        end="",
                        flush=True,
                    )
                    await asyncio.sleep(0.25)
            finally:
                stop_event.set()
                await asyncio.gather(*workers, return_exceptions=True)

        print(f"\n{COLORS['CYAN']}Done.{COLORS['RESET']}")

    async def main_loop(self) -> None:
        while True:
            self.clear_screen()
            self.draw_box([
                f"{COLORS['GREEN']}{COLORS['BOLD']}ENDPOINT HEALTH ROUTER{COLORS['RESET']}",
                f"{COLORS['MINT']}Enter URL or 'exit' to quit{COLORS['RESET']}",
            ])
            raw = input(f"\n{COLORS['CYAN']}Target URL: {COLORS['RESET']}").strip()
            if raw.lower() in {"exit", "quit"}:
                break

            endpoint, host, port = self.parse_target(raw)
            raw_dur = input(f"{COLORS['CYAN']}Duration (sec, default 15): {COLORS['RESET']}").strip()
            try:
                duration = max(1, int(raw_dur or "15"))
            except ValueError:
                duration = 15

            await self.run_monitor(endpoint, host, port, duration_sec=duration)
            input(f"\n{COLORS['DIM']}Press ENTER to continue...{COLORS['RESET']}")


if __name__ == "__main__":
    app = AsyncEndpointMonitor(concurrency=4, timeout_sec=5.0)
    try:
        asyncio.run(app.main_loop())
    except KeyboardInterrupt:
        print("\nExited.")

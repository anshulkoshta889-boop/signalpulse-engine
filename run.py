"""SignalPulse launcher (port 8001).

    python run.py                 # serve on 0.0.0.0:8001
    python run.py --fresh         # wipe the local SQLite ledger first
    python run.py --port 8001 --host 127.0.0.1

Milestone 2 services start automatically from the application lifespan:
  * RelayBridgeWorker       always (HTTP webhooks; Redis Streams when REDIS_URL is reachable)
  * TelegramCoPilotBot      only when TELEGRAM_BOT_TOKEN and ADMIN_TELEGRAM_ID are both set
"""

import argparse
import os
import sys

from signalpulse import __service_name__, __version__
from signalpulse.service import Settings, delete_db_files
from signalpulse.telegram_copilot import TelegramConfig


def banner() -> str:
    settings = Settings.from_env()
    tg = TelegramConfig.from_env()
    gemini = bool(os.environ.get("GEMINI_API_KEY") or os.environ.get("OPENROUTER_API_KEY"))
    lines = [
        f"{__service_name__} {__version__}",
        f"  ledger        : {settings.db_path}",
        f"  council       : {'live LLM tiers' if gemini else 'simulated_council (offline)'}",
        f"  delivery      : {'HTTP webhooks ON' if settings.deliver_webhooks else 'OFF (outbox only)'}",
        f"  bridge        : {'Redis Streams (REDIS_URL set)' if settings.redis_url else 'HTTP webhook'}",
        f"  telegram      : {tg.mode + ' mode' if tg.enabled else 'disabled (set TELEGRAM_BOT_TOKEN + ADMIN_TELEGRAM_ID)'}",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the SignalPulse engine")
    parser.add_argument("--host", default=os.environ.get("SIGNALPULSE_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("SIGNALPULSE_PORT", "8001")))
    parser.add_argument("--fresh", action="store_true", help="delete the SQLite ledger before starting")
    args = parser.parse_args(argv)

    if args.fresh:
        delete_db_files(Settings.from_env().db_path)
    print(banner())

    try:
        import uvicorn
    except ImportError:
        print("uvicorn is required: pip install uvicorn", file=sys.stderr)
        return 1
    uvicorn.run("signalpulse.api:get_app", factory=True, host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

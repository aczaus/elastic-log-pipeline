"""
Generates synthetic web traffic logs in Combined Log Format and writes them to a file.
Simulates realistic traffic patterns including bots, errors, and geographic distribution.

Usage:
    python log_generator.py [--output PATH] [--rate LOGS_PER_SECOND] [--count N]
"""

import argparse
import random
import time
from datetime import datetime, timezone
from pathlib import Path

# ── Traffic profile ────────────────────────────────────────────────────────────

ENDPOINTS = [
    ("/",                          "GET",  200, 0.25),
    ("/search",                    "GET",  200, 0.15),
    ("/api/products",              "GET",  200, 0.12),
    ("/api/products/search",       "GET",  200, 0.08),
    ("/api/cart",                  "GET",  200, 0.05),
    ("/api/cart",                  "POST", 201, 0.04),
    ("/api/checkout",              "POST", 200, 0.03),
    ("/api/users/login",           "POST", 200, 0.04),
    ("/api/users/login",           "POST", 401, 0.02),
    ("/api/users/profile",         "GET",  200, 0.03),
    ("/static/app.js",             "GET",  200, 0.05),
    ("/static/styles.css",         "GET",  200, 0.04),
    ("/health",                    "GET",  200, 0.02),
    ("/api/admin/users",           "GET",  403, 0.01),
    ("/not-found-page",            "GET",  404, 0.02),
    ("/api/products/99999",        "GET",  404, 0.01),
    ("/api/internal/crash",        "GET",  500, 0.01),
    ("/api/products",              "POST", 500, 0.01),
    ("/.env",                      "GET",  404, 0.005),
    ("/wp-admin/",                 "GET",  404, 0.005),
]

# Weights derived from the 4th column above
_ENDPOINTS_WEIGHTS = [e[3] for e in ENDPOINTS]

USER_AGENTS = [
    # Chrome / Windows
    ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36", False),
    # Firefox / Linux
    ("Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0", False),
    # Safari / macOS
    ("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15", False),
    # Chrome / Android
    ("Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.6367.82 Mobile Safari/537.36", False),
    # Googlebot
    ("Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)", True),
    # curl (script/bot)
    ("curl/8.7.1", True),
    # Python requests (script/bot)
    ("python-requests/2.31.0", True),
]

_UA_WEIGHTS = [3, 2, 2, 2, 0.5, 0.3, 0.2]

# Fake IP pools by "region" — purely for geo diversity in demo data
IP_POOLS = {
    "US": ["54.236.{}.{}".format(random.randint(1, 254), random.randint(1, 254)) for _ in range(30)],
    "DE": ["85.214.{}.{}".format(random.randint(1, 254), random.randint(1, 254)) for _ in range(15)],
    "JP": ["103.4.{}.{}".format(random.randint(1, 254), random.randint(1, 254)) for _ in range(15)],
    "BR": ["177.23.{}.{}".format(random.randint(1, 254), random.randint(1, 254)) for _ in range(10)],
    "AU": ["1.128.{}.{}".format(random.randint(1, 254), random.randint(1, 254)) for _ in range(10)],
    "BOT": ["66.249.{}.{}".format(random.randint(64, 95), random.randint(1, 254)) for _ in range(5)],
}

_IP_REGION_WEIGHTS = [40, 20, 15, 10, 10, 5]
_IP_REGIONS = list(IP_POOLS.keys())

REFERRERS = [
    "-",
    "https://www.google.com/",
    "https://www.bing.com/",
    "https://t.co/",
    "https://www.reddit.com/",
    "-",
    "-",
    "-",
]

HOST = "shop.example.com"


# ── Log line builders ──────────────────────────────────────────────────────────

def _random_ip() -> str:
    region = random.choices(_IP_REGIONS, weights=_IP_REGION_WEIGHTS)[0]
    return random.choice(IP_POOLS[region])


def _random_response_bytes(status: int, method: str) -> int:
    if status in (301, 302, 304):
        return 0
    if status == 204:
        return 0
    if method == "GET" and status == 200:
        return random.randint(512, 65536)
    if status >= 400:
        return random.randint(100, 512)
    return random.randint(100, 2048)


def _random_response_time_ms() -> int:
    """Roughly log-normal response time distribution (ms)."""
    base = random.lognormvariate(5.5, 0.8)  # median ~245ms
    return max(1, int(base))


def generate_log_line() -> str:
    ip = _random_ip()
    path, method, status, _ = random.choices(ENDPOINTS, weights=_ENDPOINTS_WEIGHTS)[0]
    ua_string, _ = random.choices(USER_AGENTS, weights=_UA_WEIGHTS)[0]
    referrer = random.choice(REFERRERS)
    response_bytes = _random_response_bytes(status, method)
    response_time_ms = _random_response_time_ms()

    now = datetime.now(timezone.utc)
    timestamp = now.strftime("%d/%b/%Y:%H:%M:%S +0000")

    # Combined Log Format + response time extension
    return (
        f'{ip} - - [{timestamp}] '
        f'"{method} {path} HTTP/1.1" '
        f'{status} {response_bytes} '
        f'"{referrer}" '
        f'"{ua_string}" '
        f'{response_time_ms}'
    )


# ── Entry point ────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic web access logs")
    parser.add_argument("--output", default="logs/access.log", help="Output file path")
    parser.add_argument("--rate", type=float, default=5.0, help="Log lines per second")
    parser.add_argument("--count", type=int, default=0, help="Total lines to generate (0 = infinite)")
    args = parser.parse_args()

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    interval = 1.0 / args.rate
    generated = 0

    print(f"Writing logs to {output} at {args.rate} lines/sec...")
    if args.count:
        print(f"Will generate {args.count} lines then stop.")

    with open(output, "a", buffering=1) as fh:
        while True:
            line = generate_log_line()
            fh.write(line + "\n")
            generated += 1

            if args.count and generated >= args.count:
                break

            time.sleep(interval)

    print(f"Done. Generated {generated} log lines.")


if __name__ == "__main__":
    main()

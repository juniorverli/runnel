#!/usr/bin/env python3
"""A loopback HTTP server for the end-to-end checks of the orchestrator examples.

Serves one directory with the standard library server. `--delay` holds every GET for that many
seconds before it answers, so a run that reads from it stays in flight long enough for a second
run to find the pipeline's lease held.
"""

from __future__ import annotations

import argparse
import functools
import http.server
import time


class Handler(http.server.SimpleHTTPRequestHandler):
    delay = 0.0

    def do_GET(self) -> None:  # noqa: N802 (the name the base class calls)
        if self.delay > 0:
            time.sleep(self.delay)
        super().do_GET()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--delay", type=float, default=0.0)
    args = parser.parse_args()
    Handler.delay = args.delay
    handler = functools.partial(Handler, directory=args.directory)
    http.server.ThreadingHTTPServer((args.bind, args.port), handler).serve_forever()


if __name__ == "__main__":
    main()

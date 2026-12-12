#!/usr/bin/env python3
"""Builds request bodies for POST /pubsub, shaped like a Pub/Sub push.

Run with `python3 -I`.

  envelope.py MESSAGE_ID [--data TEXT] [--attribute KEY=VALUE]... [--subscription NAME]
      a push envelope; `data` is the base64 of TEXT
  envelope.py --oversize BYTES
      a well-formed envelope padded with an attribute to exactly BYTES bytes
  envelope.py --malformed
      a body that is not JSON

The body is written to stdout without a trailing newline, so `curl --data-binary @-` sends it as is.
"""

import base64
import json
import sys


def envelope(message_id, data, attributes, subscription):
    return {
        "message": {
            "data": base64.b64encode(data.encode("utf-8")).decode("ascii"),
            "attributes": attributes,
            "messageId": message_id,
            "publishTime": "2026-11-17T00:00:00.000Z",
        },
        "subscription": subscription,
    }


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def main(argv):
    subscription = "projects/example-project/subscriptions/e2e-push"
    if argv[1:2] == ["--malformed"]:
        sys.stdout.buffer.write(b"not json {")
        return 0
    if argv[1:2] == ["--oversize"]:
        target = int(argv[2])
        base = encode(envelope("1000000900", "", {"pad": ""}, subscription))
        padding = target - len(base)
        if padding < 0:
            sys.stderr.write("target is smaller than the envelope itself\n")
            return 2
        sys.stdout.buffer.write(encode(envelope("1000000900", "", {"pad": "A" * padding}, subscription)))
        return 0
    if len(argv) < 2:
        sys.stderr.write(__doc__)
        return 2
    message_id = argv[1]
    data = ""
    attributes = {}
    rest = argv[2:]
    while rest:
        flag = rest.pop(0)
        if flag == "--data":
            data = rest.pop(0)
        elif flag == "--attribute":
            key, _, value = rest.pop(0).partition("=")
            attributes[key] = value
        elif flag == "--subscription":
            subscription = rest.pop(0)
        else:
            sys.stderr.write(f"unknown argument {flag}\n")
            return 2
    sys.stdout.buffer.write(encode(envelope(message_id, data, attributes, subscription)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

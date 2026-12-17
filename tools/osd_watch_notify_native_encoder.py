#!/usr/bin/env python3
"""Build the pinned watch notify native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_watch_notify_native_encoder", "encoded-watch-notify",
         "sixteen freshly constructed native WATCH/NOTIFY messages directly encoded and separately decoded; decoded objects never re-encoded",
         versions={44: 3}, count=16)

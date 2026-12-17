#!/usr/bin/env python3
"""Build the pinned backoff native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_backoff_native_encoder", "encoded-backoff",
         "five freshly constructed native MOSDBackoff messages directly encoded and separately decoded; decoded objects never re-encoded",
         version=1)

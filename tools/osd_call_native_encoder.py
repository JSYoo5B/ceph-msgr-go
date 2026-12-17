#!/usr/bin/env python3
"""Build the pinned call native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_call_native_encoder", "encoded-call",
         "five freshly constructed native CALL messages directly encoded and separately decoded; decoded objects never re-encoded")

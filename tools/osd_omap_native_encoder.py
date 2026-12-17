#!/usr/bin/env python3
"""Build the pinned omap native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_omap_native_encoder", "encoded-omap",
         "five freshly constructed native OMAP read messages directly encoded and separately decoded; decoded objects never re-encoded")

#!/usr/bin/env python3
"""Build the pinned omap range native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_omap_range_native_encoder", "encoded-omap-range",
         "five freshly constructed native OMAPRMKEYRANGE messages directly encoded and separately decoded; decoded objects never re-encoded")

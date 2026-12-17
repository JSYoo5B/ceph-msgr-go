#!/usr/bin/env python3
"""Build the pinned omap cmp native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_omap_cmp_native_encoder", "encoded-omap-cmp",
         "five freshly constructed native OMAP_CMP messages directly encoded and separately decoded; decoded objects never re-encoded")

#!/usr/bin/env python3
"""Build the pinned omap write native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_omap_write_native_encoder", "encoded-omap-writes",
         "five freshly constructed native OMAP header/write messages directly encoded and separately decoded; decoded objects never re-encoded")

#!/usr/bin/env python3
"""Build the pinned snap native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_snap_native_encoder", "encoded-snap",
         "eight freshly constructed native snapshot context, ROLLBACK and LIST_SNAPS messages directly encoded and separately decoded; decoded objects never re-encoded",
         message=True, count=8)

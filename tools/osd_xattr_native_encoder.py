#!/usr/bin/env python3
"""Build the pinned xattr native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_xattr_native_encoder", "encoded-xattr",
         "five freshly constructed native xattr messages directly encoded and separately decoded; decoded objects never re-encoded")

#!/usr/bin/env python3
"""Build the pinned truncate native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_truncate_native_encoder", "encoded-truncate",
         "six freshly constructed native READ, WRITE and TRUNCATE messages carrying truncate_size/truncate_seq directly encoded and separately decoded; decoded objects never re-encoded",
         message=True, count=6)

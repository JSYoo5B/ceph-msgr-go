#!/usr/bin/env python3
"""Build the pinned pg list v8 native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_pg_list_v8_native_encoder", "encoded-pg-list-v8",
         "five freshly constructed native PGNLS v8 request/v6 reply messages directly encoded and separately decoded; decoded objects never re-encoded",
         versions={42: 8})

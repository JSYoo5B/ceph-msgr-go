#!/usr/bin/env python3
"""Build the pinned mutation native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_mutation_native_encoder", "encoded",
         "five freshly constructed native messages directly encoded; no imported front/data",
         decode=False)

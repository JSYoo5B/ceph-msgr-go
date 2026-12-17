#!/usr/bin/env python3
"""Build the pinned alloc hint native vectors in a disposable container."""
from native_builder import main
from native_builder import COMMIT, IMAGE, command, build as build_vectors


def build(root, wrapper, build_target="osd_alloc_hint_native_encoder", output_name="encoded-alloc-hint",
          status="five freshly constructed native SETALLOCHINT messages directly encoded and separately decoded; decoded objects never re-encoded"):
    return build_vectors(root, wrapper, build_target, output_name, status, driver=__file__, run=command)


if __name__ == "__main__":
    main(__file__, "osd_alloc_hint_native_encoder", "encoded-alloc-hint",
         "five freshly constructed native SETALLOCHINT messages directly encoded and separately decoded; decoded objects never re-encoded")

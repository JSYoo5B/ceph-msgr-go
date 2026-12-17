#!/usr/bin/env python3
"""Build the pinned reply v8 native vectors in a disposable container."""
from native_builder import main


if __name__ == "__main__":
    main(__file__, "osd_reply_v8_native_encoder", "encoded-reply-v8",
         "five freshly constructed native MOSDOpReply v8 messages directly encoded and separately decoded; decoded objects never re-encoded",
         version=8)

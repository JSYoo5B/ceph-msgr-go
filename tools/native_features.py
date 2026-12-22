"""Read the same offline policy projections as the C++ wrappers."""
from pathlib import Path
import re

_header = Path(__file__).with_suffix(".h").read_text()
_masks = {name: int(value, 16) for name, value in re.findall(
    r"constexpr std::uint64_t (\w+) = (0x[0-9a-f]+)ULL;", _header)}
MON_FEATURES = _masks["offlineMonFeatures"]
FEATURES = {6: _masks["OSDFeatures"], 8: _masks["replicatedPGReplyV8Features"],
            9: _masks["replicatedPGRequestV9Features"]}
CACHE_FEATURES = {version: mask | (1 << 35) for version, mask in FEATURES.items()}


def receipt_mask(name):
    """Format a named header mask as a fixed-width uint64 receipt field."""
    return f"0x{_masks[name]:016x}"

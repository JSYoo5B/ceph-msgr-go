"""An OSD row stages the native OSD clients exactly when it selects a test
that needs one.

The tests of native_test_results.STAGED_CLIENT_TESTS compare the Go client
with an independent native client and skip without it. A row asks the native
workflow to stage the clients with osd_native_clients=1
(tools/osd_native_clients.py, native-scenarios.yml), and the result gate then
requires each of them the job selects to pass. A row without an OSD fixture
(osd is not 1) skips every OSD test and cannot stage a client (the fixture
refuses one). This check reads the effective selector the fixture reports
for each admitted row and refuses:

- an OSD row whose selector selects one of those tests without
  osd_native_clients=1, whose run would pass on the skip;
- a row with osd_native_clients=1 without an OSD fixture, routed to an RGW
  checkpoint or whose selector selects none of them, which would stage
  clients no test uses;
- any other value than "1".

The whole selection of a row's configuration counts, not the part a suite
part runs: which part holds a test follows the listing, so every part of a
configuration that selects one of them stages the clients.
"""
import re

import native_test_results

PARAMETER = "osd_native_clients"


def staged_tests(selector, listing):
    """The tests of STAGED_CLIENT_TESTS that Go lists and selector selects."""
    pattern = re.compile(selector)
    listed = {name for names in listing.values() for name in names}
    return sorted(name for name in native_test_results.STAGED_CLIENT_TESTS
                  if name in listed and pattern.search(name))


def problems(scenarios, selectors, listing):
    found = []
    for entry in scenarios:
        sid, value = entry["id"], entry["params"].get(PARAMETER)
        if value is not None and value != "1":
            found.append("%s: %s=%r; the only value is 1" % (sid, PARAMETER, value))
            continue
        if sid not in selectors:
            continue
        routed, selector = selectors[sid]
        osd = entry["params"].get("osd") == "1"
        tests = [] if routed or not osd else staged_tests(selector, listing)
        if tests and value != "1":
            found.append("%s selects %s, which need staged native clients, without %s=1"
                         % (sid, ", ".join(tests), PARAMETER))
        elif value == "1" and not tests:
            found.append("%s sets %s=1 but runs none of %s on an OSD fixture"
                         % (sid, PARAMETER, ", ".join(sorted(native_test_results.STAGED_CLIENT_TESTS))))
    return found


def check(context):
    return problems(context.scenarios, context.selectors, context.listing)

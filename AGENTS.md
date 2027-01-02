# Project instructions

## Product scope

- Implement Ceph Messenger communication in native Go, independently of OS-specific Ceph installations: the client roles, and the protocols a daemon role (MON, MGR, OSD, MDS) uses to talk to other daemons. `SPEC.md` "Protocol stages" defines the three stages of this scope.
- In every stage this is a protocol and communication library, not a higher-level library. A daemon-role protocol provides wire encoding, identity, authentication, sessions and bounded delivery; the consumer supplies the role's decisions and data (readiness, capabilities, beacon and report contents, command results), and aggregation, placement, modules, elections and orchestration stay above it.
- A fake daemon that drives a daemon-role path for testing is a test fixture under `integration/fixture/`. Product code never grows daemon behaviour beyond the protocol boundary above to make such a fixture work.
- The stages are scope, not gates. Work on a later stage starts whenever its own prerequisites exist, while an earlier stage is still open; do not hold it back until an earlier stage is complete.
- Product builds, runtime, and transitive dependencies must not require CGO, go-ceph, librados, Ceph CLI subprocesses, or other native libraries.
- Follow the release scopes in `SPEC.md`. Tentacle (20.2) is the reference for all existing scope. See the per-family verification limits in `SPEC.md`. Target Umbrella (21.2) for clients and existing daemon roles, and Squid (19.2), Reef (18.2) and Quincy (17.2, from 17.2.8 with AES keys) for clients only. Pacific (16.2) and earlier are unplanned.
- Pin each family's source and image, review wire differences and require implementation and native evidence for the claimed paths before declaring support. Keep current MonMap admission separate from planned coverage.
- Reject requests to preserve older public APIs when APIs change. Do not add compatibility wrappers, deprecated aliases, or legacy behavior for that purpose unless the user explicitly changes this policy.
- This repository implements the communication layer: authentication, Messenger framing, raw commands, wire messages/maps, subscriptions, session handling, bounded OSD/MDS requests and, for daemon roles, the matching accepting and daemon-to-daemon sessions. Keep supported configurations and incomplete paths explicit in `SPEC.md` and the relevant contracts.
- Actual use belongs to a separate layer and repository: command construction and schema/result interpretation, text keyring/configuration loading, typed management operations, module/configuration policy, and operational workflows are outside the product scope. Keep raw command input/output and decoded wire metadata available to that layer.
- The final test-environment goal is to reproduce all Messenger-based communication and I/O paths within the selected family's scope, as defined in SPEC.md: MON/MGR/OSD/MDS, object mutations, CephFS/RBD underlying I/O, and real daemon-to-daemon paths. Track future fixture requirements separately from current Go implementation support; a limited successful profile is not the final environment boundary.
- Callers supply OSD placement and routing metadata. Do not turn this repository into an autonomous RADOS client.
- CRUSH placement, automatic object routing and retry policy, and typed storage workflows remain outside the product scope. Wire support does not establish a complete RBD or CephFS client.

## Design and verification

- Read `SPEC.md` for the reference Ceph tag, technical scope, and verification requirements. Distinguish product requirements from implementation proposals and unverified support.
- Use Go-friendly APIs with per-operation contexts. Cancellation of a local wait does not imply remote cancellation or rollback.
- Preserve raw command output, server error codes, and unknown execution outcomes. Do not automatically re-execute uncertain mutation commands in a new session.
- Never advertise unimplemented protocol features or silently downgrade authentication or connection security.
- MON admission allows narrow exceptions for CRUSH, HASHPSPOOL and upmap, even for command-only clients. Pair upmap with OSDMAP_ENC on client, MDS, MGR and OSD connections to MON so full maps preserve choose arguments. Offer SERVER_REEF (bit 31 with incarnation markers 28 and 57) by default on those connections. This admits sessions when `pg_upmap_primaries` is populated and preserves primary overrides in raw MON maps. These offers grant no subscription, placement or object I/O capability.
- Negotiate OSD features independently. Client, MDS and OSD object sessions offer CRUSH_V2 (36) for EC rule admission and SERVER_REEF for primary override admission by default. The caller must target the effective primary, including overrides. Classic OSD map shares omit them. Use the MON maps for placement. OSD cluster links also offer SERVER_REEF with OSDMAP_ENC for raw map shares.
- On connections to OSDs, offer default tunables and straw2 bits 18, 25, 41 and 48 only with `EnableOSDDefaultCrush`. The caller must evaluate these features and primary affinity. The client option requires a v8 reply profile that already carries bit 58. The MDS and OSD options add all five bits, including CRUSH_TUNABLES5 (58), to daemon object sessions and, for OSDs, both directions of cluster and heartbeat links. On object sessions negotiated bit 58 selects v8 replies. Reject other unsupported feature requirements explicitly and state the configurations actually verified.
- Distinguish Messenger framing, CephX, message encoding, and command schema changes. Implement the wire contract independently in Go.
- Current Tentacle authentication includes the new `aes256k` key type. Legacy-key-only testing does not prove current authentication support.
- Claim compatibility only for configurations actually verified. A Messenger feature bit does not establish the Ceph release family.
- Ceph fixtures, CLI tools, and containers may be used for development and independent interoperability tests; they must not become product dependencies.
- Development tests may construct commands, interpret responses, and change disposable cluster configuration to verify communication. Keep these consumer helpers in test-only files, without exporting them as product APIs.
- Test actual Ceph interoperability, authentication renewal, MON/MGR failover, concurrency, cancellation, and shutdown. For OSD work, compare replies and object bytes with an independent native client on a disposable fixture, and preserve map epochs, request identity and uncertain outcomes. Do not rely solely on self-generated encoder/decoder round trips.
- Keep source provenance and check the licenses of any code or fixtures incorporated into this project.

## Source provenance

- Read the pinned Ceph source to determine wire facts such as field order, sizes, message numbers and feature bits, and to establish protocol behaviour.
- Do not transliterate C or C++ code or copy upstream comments. Design Go functions independently. Do not mirror upstream function boundaries or reuse identifiers beyond names required by the wire format or documented protocol.
- Generate numeric tables and constants from their definitions. Do not copy them from upstream source. Test the generated values against the pinned upstream definitions.
- Record the Ceph tag, commit, source paths and applicable license. Describe wire facts as “determined from” the source and results as “verified against” the named evidence. State that the Go implementation was written independently. Never describe it as “translated from” or “ported from” Ceph.

## Privacy review

Before publishing source, documentation, fixtures, commit messages, release notes,
pull requests, issues or GitHub discussions, search for private
execution-environment details. Review matches in context, including hidden CI
files and generated reports. These rules apply to internal code as well as
pull request and issue descriptions, reviews and comments.

- Omit actual personal hostnames, private domains and addresses, account-specific
  filesystem paths, remote-access helpers, checkout locations and private log names.
- When describing paths, use only file paths within this repository or related
  repositories. Do not expose unrelated filesystem locations or unnecessary
  arbitrary paths.
- Software versions, architecture and hardware specifications may remain when they
  explain reproducibility, compatibility or performance. Remove their association
  with an identifiable private host or access path.
- Preserve functional platform strings, synthetic test inputs, public CI runner
  information, general product requirements and public author attribution or image
  namespaces. Do not globally replace operating-system or architecture strings.
- When logs or other diagnostic information must be shown as examples, mask
  information unrelated to the point being demonstrated. Retain only the details
  needed to explain or reproduce that point.

## Quality checks

- Follow [the contributor checks](CONTRIBUTING.md#pull-request-checks). Code checks and native tests block a merge. Only the structural review and benchmark comparison reports are advisory. Their metrics point at where to look and are never targets or acceptance criteria.
- The vulnerability policy is `.github/scripts/check_vulns.py`: package- and symbol-level findings fail, module-only findings are informational. The scans use the oldest and the latest Go release that get security fixes. The product also supports Go 1.25, whose standard library is not scanned; that does not certify it as safe, and release builds use a patched toolchain. Fix a finding by upgrading the dependency; never suppress an advisory ID.
- These checks do not establish protocol correctness or native interoperability. A skipped check is not a pass.

## Performance

Treat CPU per request, heap allocations, payload copies, retained memory, lock
contention and tail latency as review criteria for the client data path: framing,
request encoding, admission, dispatch and reply decoding. Prefer steady-state
paths that allocate only what the caller will own. Zero allocations is not a
goal in itself, and no benchmark result is a CI gate.

- Keep security, ownership, cancellation and protocol semantics unchanged. Never
  reuse storage a caller can still read, borrow an input past its documented
  lifetime or weaken authentication, nonce handling or frame limits to save work.
- Bound any storage kept between operations and count it per idle connection.
  Pools and per-connection buffers need evidence from bursts followed by idling,
  as well as from a steady loop.
- Compare before and after with the same toolchain, host, load and iteration
  count, following [allocation coverage](CONTRIBUTING.md#allocation-coverage) and
  [integrated client measurements](CONTRIBUTING.md#integrated-client-measurements).
  Cover small and bulk operations and report what got worse, including under
  concurrent load. Allocated bytes, copied bytes and live heap are different
  quantities.
- Leave `GOGC` and `GOMEMLIMIT` to the application. Product code never sets
  them. See the Go [GC guide](https://go.dev/doc/gc-guide) and
  [diagnostics](https://go.dev/doc/diagnostics).

These controls bound work or wire data. None of them is a limit on process
memory. The field docs hold the exact accounting.

| Control | Scope | Default or zero value | Tradeoff |
| --- | --- | --- | --- |
| `MaxInFlight` | Concurrent calls of one client, or object requests or OSD commands of one daemon role | 64 | More concurrency also means more pending requests and replies held at once. A low value adds admission delay |
| `MaxInFlightBytes` | Admitted input bytes across one client and its connections | Zero disables byte admission | Smooths write bursts by making callers wait. Replies, headers and caller-held results are not charged |
| `MaxFrameSize` | Logical segment bytes of one frame | 16 MiB | Admits larger operations at the cost of larger single allocations. Too low a value refuses server bootstrap frames and maps |
| `MaxBufferedBytes` | Undelivered data of one stream or peer | `MaxFrameSize` | Tolerates a slower consumer. What happens on overflow is defined by each stream or peer |
| `MaxQueuedBytes` | Outbound frame bytes of one lossless link, including unacknowledged sends | Zero leaves only the message count and frame size limits | Limits retransmission storage and makes senders meet the bound sooner while a peer is slow |

Document a new option on its field: the unit and scope it counts, the default,
what zero does, the accepted range, whether reaching it waits, refuses or ends a
session, and what it excludes. Add it to this table if it affects the data path.

## Documentation

- Write documentation, code comments, commit messages, release notes and issue/PR descriptions in English. Preserve intentional non-ASCII test inputs.
- Describe current behavior, supported configurations and explicit limitations. Keep planned work separate from implemented and independently verified behavior.
- Give each document one purpose. `README.md` introduces the module, the order of use and its limits. `SPEC.md` defines product scope, protocol requirements and evidence boundaries. `AGENTS.md` sets project rules. `THIRD_PARTY_NOTICES.md` records attribution and licenses. `docs/contributing/testing.md` explains how to run and add tests, and `docs/contributing/ci.md` what CI runs.
- Contributor documents such as `CONTRIBUTING.md`, the pull request template and the release procedure describe process. Keep contracts in Go doc and reproducible recipes, oracles and limits in the doc comments of the tests or fixtures they describe. Do not add Markdown beside the code for either purpose.
- Put package documentation in `doc.go` (or `<pkg>.go` in a single-file package). Start with the purpose in one sentence. State what belongs elsewhere and explain shared rules such as context lifetimes, partial results and cleanup. Start command docs with `Command <name>`.
- Give each export a self-contained contract covering applicable preconditions, ownership, errors and uncertain outcomes. Name related code by package and identifier in plain text. Keep repository Go filenames, links and issue numbers out of doc comments, including tests and fixtures. A plain upstream source path may follow a contract as provenance. Keep markup and walkthroughs out of symbol docs. Use `# Heading` only in package docs and write complete sentences instead of label paragraphs.
- Refer to repository documents by unambiguous paths from the module root. Keep issue numbers out of contracts. Leave development history to Git and release notes.
- Record protocol references, licensing, test selectors, image versions and relevant observations. Keep private execution details and incidental diagnostic metadata out of examples.
- Match verification claims to the tested source and configuration. Unit tests, native codec parity, live daemon interoperability and CI are distinct evidence. Do not treat a later pass as the explanation of an earlier failure.
- Run substantial checks and Docker integration on an authorized Linux runner.

## Issues and pull requests

- Use Bug for defects and suspected failures, Feature for new capabilities and Task for maintenance or research without a suspected defect. Add relevant area labels. Reserve `bugfix` for pull requests.
- GitHub applies the forms in `.github/ISSUE_TEMPLATE/` to web submissions. For CLI and API submissions use the selected form's field labels as headings in order. Write "unknown" or "not applicable" for missing information. Keep the field list in the forms alone. Blank research issues remain available and a maintainer assigns the type.
- Verify the saved type. REST may silently ignore `type` without push permission. `gh issue create --type` creates the issue before setting its type in another request. If that request fails, find the existing issue and set its type before considering another submission.
- Follow `.github/pull_request_template.md` for all pull requests. Check GitHub dependencies, the issue description and recent comments. Only a closed prerequisite clears a blocker. Use closing keywords in titles, descriptions and commits only when all prerequisites are closed and the issue is complete. Use `Refs` or `Part of` otherwise.

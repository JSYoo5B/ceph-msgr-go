package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

// The RBD mirror checkpoint's journal-mode phases, after
// journal-group-snapshot, on its journal-mirrored image jpath:
//
//   - journal-cut first lets the source journal settle, the mirror peer
//     client's commit position equal to the image client's, and records
//     `rbd journal status`, the destination's and the source's data
//     object; it then drops the packets the source OSD sends to the
//     daemon, as the cut does, writes a distinguishable patch to jpath
//     through librbd and flushes it (journaled under the primary's own
//     tag as one AioWrite and one AioFlush event) and samples
//     the destination's data object, which must not change, and the
//     source journal's status, whose peer client must stay where it was.
//   - journal-restore restores the network profile, records the lease's
//     refusal and the absence of its helpers, and polls until the
//     destination's data object is the source's and the journal has
//     settled again, with the destination replaying no entry behind.
//
// The journal-mode migration phases then migrate a second journal-mirrored
// image jmig to jmig2 in the mirrored pool while the daemon runs:
//
//   - migration-prepare creates jmig (layering, exclusive-lock,
//     journaling), enables its journal-mode mirroring, writes it, polls
//     until the destination replays it, then runs `rbd migration prepare`
//     and polls, within rbdMirrorMigrationBound, until the destination no
//     longer lists its replica of jmig.
//   - migration-execute runs `rbd migration execute`.
//   - migration-commit runs `rbd migration commit` and polls until the
//     destination replays jmig2 with no entry behind and jmig2's data
//     object is the source's.
//
// Each phase records the source's `rbd status` migration section and `rbd
// info` mirroring section of both images, and the destination's listing.
// At v20.2.4: librbd/api/Migration.cc (prepare disables the source's
// mirroring, the commit enables the destination's with a new global ID),
// tools/rbd_mirror/image_replayer/BootstrapRequest.cc (a linked
// non-primary image whose primary is gone finishes with -ENOLINK) and
// tools/rbd_mirror/ImageReplayer.cc (which moves that local image to the
// trash), tools/rbd/action/Journal.cc and Status.cc. What the records mean
// is the test's to judge.

const (
	// rbdMirrorJournalPatchAt and rbdMirrorJournalPatchSize place the
	// journal-cut patch within jpath's one object; rbdMirrorJournalSeedPatch
	// is its payload's seed.
	rbdMirrorJournalPatchAt   = 512 << 10
	rbdMirrorJournalPatchSize = 8 << 10
	rbdMirrorJournalSeedPatch = 55
	// rbdMirrorJournalCutWindow is how long the journal cut is sampled.
	rbdMirrorJournalCutWindow = 20 * time.Second
	// rbdMirrorJournalSettleBound bounds each wait for the journal's peer
	// client to reach the image client's commit position.
	rbdMirrorJournalSettleBound = time.Minute
	// The migration's source and target in the mirrored pool, and the bound
	// of each destination poll.
	rbdMirrorMigrationSource = "jmig"
	rbdMirrorMigrationTarget = "jmig2"
	rbdMirrorMigrationBound  = 3 * time.Minute
)

// rbdMirrorJournalPosition is one object position of `rbd journal status`.
type rbdMirrorJournalPosition struct {
	Object uint64 `json:"object_number"`
	Tag    uint64 `json:"tag_tid"`
	Entry  uint64 `json:"entry_tid"`
}

// rbdMirrorJournalClient is one registered client of `rbd journal status`:
// its ID ("" for the image client) and its commit position's object
// positions, newest first.
type rbdMirrorJournalClient struct {
	ID        string                     `json:"id"`
	State     string                     `json:"state"`
	Positions []rbdMirrorJournalPosition `json:"positions"`
}

// rbdMirrorJournalStatus is `rbd journal status --format json`.
type rbdMirrorJournalStatus struct {
	MinimumSet uint64                   `json:"minimum_set"`
	ActiveSet  uint64                   `json:"active_set"`
	Clients    []rbdMirrorJournalClient `json:"clients"`
}

// parseRBDMirrorJournalStatus projects `rbd journal status --format json`
// (cls/journal/cls_journal_types.cc Client::dump, ObjectSetPosition::dump),
// every field required.
func parseRBDMirrorJournalStatus(raw []byte) (rbdMirrorJournalStatus, error) {
	var listed struct {
		MinimumSet *uint64 `json:"minimum_set"`
		ActiveSet  *uint64 `json:"active_set"`
		Clients    []struct {
			ID       *string `json:"id"`
			State    string  `json:"state"`
			Position *struct {
				Objects []struct {
					Object *uint64 `json:"object_number"`
					Tag    *uint64 `json:"tag_tid"`
					Entry  *uint64 `json:"entry_tid"`
				} `json:"object_positions"`
			} `json:"commit_position"`
		} `json:"registered_clients"`
	}
	if len(raw) > 64<<10 || json.Unmarshal(raw, &listed) != nil || listed.MinimumSet == nil || listed.ActiveSet == nil || listed.Clients == nil || len(listed.Clients) > 8 {
		return rbdMirrorJournalStatus{}, fmt.Errorf("native journal status is malformed: %q", raw)
	}
	s := rbdMirrorJournalStatus{MinimumSet: *listed.MinimumSet, ActiveSet: *listed.ActiveSet, Clients: []rbdMirrorJournalClient{}}
	for _, c := range listed.Clients {
		if c.ID == nil || c.State == "" || c.Position == nil || c.Position.Objects == nil || len(c.Position.Objects) > 16 {
			return rbdMirrorJournalStatus{}, fmt.Errorf("native journal client is malformed: %q", raw)
		}
		client := rbdMirrorJournalClient{ID: *c.ID, State: c.State, Positions: []rbdMirrorJournalPosition{}}
		for _, p := range c.Position.Objects {
			if p.Object == nil || p.Tag == nil || p.Entry == nil {
				return rbdMirrorJournalStatus{}, fmt.Errorf("native journal position is malformed: %q", raw)
			}
			client.Positions = append(client.Positions, rbdMirrorJournalPosition{*p.Object, *p.Tag, *p.Entry})
		}
		s.Clients = append(s.Clients, client)
	}
	return s, nil
}

// settled says whether the journal has its image client and exactly one
// other, the mirror peer, whose newest commit position is the image
// client's.
func (s rbdMirrorJournalStatus) settled() bool {
	image, peer := s.client(""), s.peer()
	return len(s.Clients) == 2 && image != nil && peer != nil && len(image.Positions) != 0 && len(peer.Positions) != 0 && peer.Positions[0] == image.Positions[0]
}

func (s rbdMirrorJournalStatus) client(id string) *rbdMirrorJournalClient {
	at := slices.IndexFunc(s.Clients, func(c rbdMirrorJournalClient) bool { return c.ID == id })
	if at < 0 {
		return nil
	}
	return &s.Clients[at]
}

// peer is the one registered client other than the image client.
func (s rbdMirrorJournalStatus) peer() *rbdMirrorJournalClient {
	var found *rbdMirrorJournalClient
	for i := range s.Clients {
		if s.Clients[i].ID != "" {
			if found != nil {
				return nil
			}
			found = &s.Clients[i]
		}
	}
	return found
}

// rbdMirrorJournalFaultReceipt is the journal-cut and journal-restore
// receipt.
type rbdMirrorJournalFaultReceipt struct {
	Image              string `json:"image"`
	SourceImageID      string `json:"source_image_id"`
	DestinationImageID string `json:"destination_image_id"`
	// Before is the settled journal before the fault, SettlePolls the
	// looks it took; BeforeSourceSHA256 and BeforeDestinationSHA256 the
	// data object on each side then.
	Before                  rbdMirrorJournalStatus `json:"before"`
	SettlePolls             int                    `json:"settle_polls"`
	BeforeSourceSHA256      string                 `json:"before_source_sha256"`
	BeforeDestinationSHA256 string                 `json:"before_destination_sha256"`
	Peer                    string                 `json:"peer"`
	HelperContainers        int                    `json:"helper_containers"`
	PatchOffset             int                    `json:"patch_offset"`
	PatchBytes              int                    `json:"patch_bytes"`
	// Samples are the destination's data object digests and mirror states
	// during the cut, During the journal's status at its end.
	Samples       []rbdMirrorJournalSample `json:"samples"`
	SampleSeconds float64                  `json:"sample_seconds"`
	During        rbdMirrorJournalStatus   `json:"during"`
	SourceSHA256  string                   `json:"source_sha256"`
	Applied       bool                     `json:"applied"`
	Loss          float64                  `json:"loss"`
	Drops         uint64                   `json:"drops"`
	// The restore.
	DropsBeforeRestore     uint64                 `json:"drops_before_restore"`
	AppliedBeforeRestore   bool                   `json:"applied_before_restore"`
	Restored               bool                   `json:"restored"`
	StatusAfter            string                 `json:"lease_status_after_restore"`
	HelperContainersAfter  int                    `json:"helper_containers_after_restore"`
	CatchUpSeconds         float64                `json:"catch_up_seconds"`
	DestinationSHA256      string                 `json:"destination_sha256"`
	After                  rbdMirrorJournalStatus `json:"after"`
	AfterPolls             int                    `json:"after_polls"`
	State                  string                 `json:"state"`
	Description            string                 `json:"description"`
	EntriesBehind          *int64                 `json:"entries_behind_primary"`
	AfterDestinationSample string                 `json:"after_destination_object_sha256"`
}

// rbdMirrorJournalSample is one look at the destination during the cut.
type rbdMirrorJournalSample struct {
	DestinationSHA256 string `json:"destination_object_sha256"`
	State             string `json:"state"`
}

// rbdMirrorJournalImageInfo is the mirroring section of `rbd info --format
// json` and the image's ID.
type rbdMirrorJournalImageInfo struct {
	ID       string   `json:"id"`
	Features []string `json:"features"`
	Mirror   *struct {
		Mode     string `json:"mode"`
		State    string `json:"state"`
		GlobalID string `json:"global_id"`
		Primary  bool   `json:"primary"`
	} `json:"mirroring"`
}

// rbdMirrorMigrationStatus is the migration section of `rbd status --format
// json`.
type rbdMirrorMigrationStatus struct {
	SourceImageName string `json:"source_image_name"`
	SourceImageID   string `json:"source_image_id"`
	DestImageName   string `json:"dest_image_name"`
	DestImageID     string `json:"dest_image_id"`
	State           string `json:"state"`
}

// rbdMirrorMigrationReceipt is the migration phases' receipt.
type rbdMirrorMigrationReceipt struct {
	Source string `json:"source"`
	Target string `json:"target"`
	// Created is the source's info once mirrored, Replica the destination's
	// info of it and ReplicaSHA256 its data object once replayed.
	Created       rbdMirrorJournalImageInfo `json:"created"`
	Replica       rbdMirrorJournalImageInfo `json:"replica"`
	ReplicaSHA256 string                    `json:"replica_sha256"`
	SourceSHA256  string                    `json:"source_sha256"`
	// Prepared, Executed and Committed are the target's `rbd status`
	// migration sections after each step (none after the commit).
	Prepared  *rbdMirrorMigrationStatus `json:"prepared"`
	Executed  *rbdMirrorMigrationStatus `json:"executed"`
	Committed *rbdMirrorMigrationStatus `json:"committed"`
	// DestinationListed is the destination pool's images once its replica
	// of jmig was gone, RemovalPolls the looks.
	DestinationListed []string `json:"destination_listed"`
	RemovalPolls      int      `json:"removal_polls"`
	RemovalSeconds    float64  `json:"removal_seconds"`
	// After the commit: jmig2's info at the source and at the destination,
	// the destination's mirror state, and jmig2's data object on each side.
	TargetInfo               rbdMirrorJournalImageInfo `json:"target_info"`
	TargetReplica            rbdMirrorJournalImageInfo `json:"target_replica"`
	TargetSHA256             string                    `json:"target_sha256"`
	TargetReplicaSHA256      string                    `json:"target_replica_sha256"`
	State                    string                    `json:"state"`
	Description              string                    `json:"description"`
	EntriesBehind            *int64                    `json:"entries_behind_primary"`
	CommitPolls              int                       `json:"commit_polls"`
	CommitSeconds            float64                   `json:"commit_seconds"`
	DestinationListedCommit  []string                  `json:"destination_listed_after_commit"`
	SourceListedAfterCommit  []string                  `json:"source_listed_after_commit"`
	SourceListedAfterPrepare []string                  `json:"source_listed_after_prepare"`
}

// rbdMirrorSourceJournalStatus reads `rbd journal status` of a source image.
func (c *fixtureCluster) rbdMirrorSourceJournalStatus(ctx context.Context, image string) (rbdMirrorJournalStatus, error) {
	out, err := c.rbdMirrorSourceShell(ctx, "rbd journal status --pool "+rbdMirrorPool+" --image "+image+" --format json")
	if err != nil {
		return rbdMirrorJournalStatus{}, err
	}
	return parseRBDMirrorJournalStatus(out)
}

// rbdMirrorSourceObject is the digest of one source image's first data
// object, rbdMirrorDestinationObject the destination's.
func (c *fixtureCluster) rbdMirrorSourceObject(ctx context.Context, imageID string) (string, error) {
	out, err := c.rbdMirrorSourceShell(ctx, "set -o pipefail 2>/dev/null; rados -p "+rbdMirrorPool+" get rbd_data."+imageID+".0000000000000000 - | sha256sum")
	if err != nil {
		return "", err
	}
	return rbdMirrorParseDigest(out)
}

func (s *rbdMirrorScope) rbdMirrorDestinationObject(ctx context.Context, imageID string) (string, error) {
	out, _, err := s.destinationShell(ctx, "set -o pipefail 2>/dev/null; rados -p "+rbdMirrorPool+" get rbd_data."+imageID+".0000000000000000 - | sha256sum")
	if err != nil {
		return "", err
	}
	return rbdMirrorParseDigest(out)
}

// rbdMirrorJournalSettled polls the source journal of image until it has
// settled.
func (c *fixtureCluster) rbdMirrorJournalSettled(ctx context.Context, image string) (rbdMirrorJournalStatus, int, error) {
	bounded, stop := context.WithTimeout(ctx, rbdMirrorJournalSettleBound)
	defer stop()
	polls := 0
	var status rbdMirrorJournalStatus
	err := pollUntil(bounded, time.Second, "journal peer catch-up", func(last *pollEvidence) (bool, error) {
		polls++
		got, err := c.rbdMirrorSourceJournalStatus(bounded, image)
		last.record(got, err)
		if err == nil {
			status = got
		}
		return err == nil && got.settled(), nil
	})
	return status, polls, err
}

// rbdMirrorJournalCut is the journal-cut phase.
func (c *fixtureCluster) rbdMirrorJournalCut(ctx context.Context, s *rbdMirrorScope) error {
	g := s.receipt.JournalGroupSnapshot
	f := &s.receipt.JournalFault
	f.Image, f.SourceImageID, f.DestinationImageID, f.Peer = rbdMirrorJournalImage, g.SourceImageID, g.DestinationImageID, s.peer.String()
	if f.SourceImageID == "" || f.DestinationImageID == "" {
		return errors.New("the journal-mirrored image is unknown")
	}
	var err error
	if f.Before, f.SettlePolls, err = c.rbdMirrorJournalSettled(ctx, rbdMirrorJournalImage); err != nil {
		return fmt.Errorf("journal before the fault: %w", err)
	}
	if f.BeforeSourceSHA256, err = c.rbdMirrorSourceObject(ctx, f.SourceImageID); err != nil {
		return err
	}
	if f.BeforeDestinationSHA256, err = s.rbdMirrorDestinationObject(ctx, f.DestinationImageID); err != nil {
		return err
	}
	if f.BeforeDestinationSHA256 != f.BeforeSourceSHA256 {
		return errors.New("the destination's data object differs from the source's before the fault")
	}
	// The same directed fault as the cut: only the packets the source OSD
	// sends to the daemon.
	s.journalLease, err = fault.ApplyNetworkProfile(ctx, c.cluster, s.osd.Container, fault.NetworkProfile{HelperImage: rbdMirrorNetemImage, Plane: ceph.PublicNetworkPlane, Peer: s.peer, Loss: 100})
	if err != nil {
		return fmt.Errorf("apply directed source OSD fault: %w", err)
	}
	if s.journalLease.ContainerID != s.osd.GetContainerID() {
		return fmt.Errorf("netem lease targets %s, not the source OSD container", s.journalLease.ContainerID)
	}
	if f.HelperContainers, err = rbdMirrorHelperContainers(ctx, s.journalLease.HelperImageID, s.journalLease.ContainerID); err != nil {
		return err
	}
	if f.HelperContainers == 0 {
		return errors.New("no netem helper shares the source OSD's network namespace while the journal fault holds")
	}
	patch := rbdMirrorPayload(rbdMirrorJournalPatchSize, rbdMirrorJournalSeedPatch)
	f.PatchOffset, f.PatchBytes = rbdMirrorJournalPatchAt, len(patch)
	if err := c.CopyToContainer(ctx, patch, "/tmp/rbd-mirror-jpatch", 0o600); err != nil {
		return err
	}
	spec := rbdMirrorPool + "/" + rbdMirrorJournalImage
	// One librbd write and one user flush, journaled as an AioWrite and an
	// AioFlush event. The flush matters for the daemon's commit: librbd's
	// journal Replay completes a replayed write's on_safe only once its
	// local image is flushed, and the daemon schedules its periodic flush
	// only after an entry became safe (librbd/journal/Replay.cc;
	// tools/rbd_mirror/image_replayer/journal/Replayer.cc
	// handle_process_entry_safe, schedule_flush_local_replay_task), so a
	// last write with no flush after it is replayed but not committed.
	write := fmt.Sprintf("python3 -c '%s' %s %s %d && rm -f /tmp/rbd-mirror-jpatch", mirrorWriter, rbdMirrorPool, rbdMirrorJournalImage, rbdMirrorJournalPatchAt)
	if _, err := c.rbdMirrorSourceShell(ctx, write); err != nil {
		return fmt.Errorf("native journaled patch write: %w", err)
	}
	if f.SampleSeconds, err = sampleWindow(ctx, rbdMirrorJournalCutWindow, rbdMirrorSampleEvery, rbdMirrorCutMinSamples, func() error {
		var err error
		sample := rbdMirrorJournalSample{}
		if sample.DestinationSHA256, err = s.rbdMirrorDestinationObject(ctx, f.DestinationImageID); err != nil {
			return err
		}
		if sample.State, _, _, err = s.journalStatus(ctx, spec); err != nil {
			return err
		}
		f.Samples = append(f.Samples, sample)
		if sample.DestinationSHA256 != f.BeforeDestinationSHA256 {
			return errors.New("the destination's data object changed during the journal fault")
		}
		return nil
	}); err != nil {
		return err
	}
	if f.During, err = c.rbdMirrorSourceJournalStatus(ctx, rbdMirrorJournalImage); err != nil {
		return err
	}
	if f.SourceSHA256, err = c.rbdMirrorSourceObject(ctx, f.SourceImageID); err != nil {
		return err
	}
	held, err := s.journalLease.Status(ctx)
	if err != nil {
		return err
	}
	f.Applied, f.Loss, f.Drops = held.Applied, held.Loss, held.Drops
	if !held.Applied || held.Drops == 0 {
		return fmt.Errorf("netem status during the journal fault: applied=%t drops=%d", held.Applied, held.Drops)
	}
	return nil
}

// rbdMirrorJournalRestore is the journal-restore phase.
func (c *fixtureCluster) rbdMirrorJournalRestore(ctx context.Context, s *rbdMirrorScope) error {
	f := &s.receipt.JournalFault
	held, err := s.journalLease.Status(ctx)
	if err != nil {
		return err
	}
	f.DropsBeforeRestore, f.AppliedBeforeRestore = held.Drops, held.Applied
	if !held.Applied || held.Drops < f.Drops {
		return fmt.Errorf("netem status before the journal restore: applied=%t drops=%d", held.Applied, held.Drops)
	}
	if err := s.journalLease.Restore(ctx); err != nil {
		return fmt.Errorf("restore directed source OSD fault: %w", err)
	}
	f.Restored = true
	if _, statusErr := s.journalLease.Status(ctx); statusErr == nil {
		return errors.New("netem lease still reports status after the journal restore")
	} else {
		f.StatusAfter = statusErr.Error()
	}
	if f.HelperContainersAfter, err = rbdMirrorHelperContainers(ctx, s.journalLease.HelperImageID, s.journalLease.ContainerID); err != nil {
		return err
	}
	if f.HelperContainersAfter != 0 {
		return fmt.Errorf("%d netem helper containers remain after the journal restore", f.HelperContainersAfter)
	}
	started := time.Now()
	bounded, stop := context.WithTimeout(ctx, rbdMirrorSyncBound)
	defer stop()
	if err := waitJournalObject(bounded, f.SourceSHA256, func(call context.Context) (string, error) {
		return s.rbdMirrorDestinationObject(call, f.DestinationImageID)
	}); err != nil {
		return err
	}
	f.DestinationSHA256 = f.SourceSHA256
	f.CatchUpSeconds = time.Since(started).Seconds()
	if f.After, f.AfterPolls, err = c.rbdMirrorJournalSettled(ctx, rbdMirrorJournalImage); err != nil {
		return fmt.Errorf("journal after the restore: %w", err)
	}
	spec := rbdMirrorPool + "/" + rbdMirrorJournalImage
	if f.State, f.Description, f.EntriesBehind, err = s.journalStatus(ctx, spec); err != nil {
		return err
	}
	f.AfterDestinationSample, err = s.rbdMirrorDestinationObject(ctx, f.DestinationImageID)
	return err
}

// rbdMirrorImageInfo reads `rbd info --format json` of one image through
// run.
func rbdMirrorImageInfo(ctx context.Context, run func(context.Context, string) ([]byte, error), spec string) (rbdMirrorJournalImageInfo, error) {
	out, err := run(ctx, "rbd info --format json "+spec)
	if err != nil {
		return rbdMirrorJournalImageInfo{}, err
	}
	var info rbdMirrorJournalImageInfo
	if len(out) > 64<<10 || json.Unmarshal(out, &info) != nil || info.ID == "" {
		return rbdMirrorJournalImageInfo{}, fmt.Errorf("native image info is malformed: %q", out)
	}
	return info, nil
}

// rbdMirrorMigrationStatusOf reads the migration section of `rbd status`.
func (c *fixtureCluster) rbdMirrorMigrationStatusOf(ctx context.Context, image string) (*rbdMirrorMigrationStatus, error) {
	out, err := c.rbdMirrorSourceShell(ctx, "rbd status --format json "+rbdMirrorPool+"/"+image)
	if err != nil {
		return nil, err
	}
	var status struct {
		Migration *rbdMirrorMigrationStatus `json:"migration"`
	}
	if len(out) > 64<<10 || json.Unmarshal(out, &status) != nil {
		return nil, fmt.Errorf("native image status is malformed: %q", out)
	}
	return status.Migration, nil
}

// rbdMirrorListed lists one pool's images through run.
func rbdMirrorListed(ctx context.Context, run func(context.Context, string) ([]byte, error)) ([]string, error) {
	out, err := run(ctx, "rbd ls --format json "+rbdMirrorPool)
	if err != nil {
		return nil, err
	}
	var names []string
	if len(out) > 16<<10 || json.Unmarshal(out, &names) != nil || names == nil {
		return nil, fmt.Errorf("native image listing is malformed: %q", out)
	}
	slices.Sort(names)
	return names, nil
}

func (c *fixtureCluster) rbdMirrorSourceRun(ctx context.Context, script string) ([]byte, error) {
	return c.rbdMirrorSourceShell(ctx, script)
}

func (s *rbdMirrorScope) destinationRun(ctx context.Context, script string) ([]byte, error) {
	stdout, _, err := s.destinationShell(ctx, script)
	return stdout, err
}

// rbdMirrorMigrationPrepare is the migration-prepare phase.
func (c *fixtureCluster) rbdMirrorMigrationPrepare(ctx context.Context, s *rbdMirrorScope) error {
	m := &s.receipt.Migration
	m.Source, m.Target = rbdMirrorMigrationSource, rbdMirrorMigrationTarget
	source, target := rbdMirrorPool+"/"+rbdMirrorMigrationSource, rbdMirrorPool+"/"+rbdMirrorMigrationTarget
	create := fmt.Sprintf("rbd create %s --size %s --object-size 1M --image-feature layering,exclusive-lock,journaling && rbd mirror image enable %s journal && "+
		"rbd bench --io-type write --io-size %d --io-total %d --io-pattern seq %s >/dev/null", source, rbdMirrorJournalImageSize, source, rbdMirrorJournalWriteSize,
		rbdMirrorJournalWrites*rbdMirrorJournalWriteSize, source)
	if _, err := c.rbdMirrorSourceShell(ctx, create); err != nil {
		return fmt.Errorf("native journal-mirrored migration source: %w", err)
	}
	var err error
	if m.Created, err = rbdMirrorImageInfo(ctx, c.rbdMirrorSourceRun, source); err != nil {
		return err
	}
	if m.SourceSHA256, err = c.rbdMirrorSourceObject(ctx, m.Created.ID); err != nil {
		return err
	}
	// The destination bootstraps the replica and replays the writes.
	bounded, stop := context.WithTimeout(ctx, rbdMirrorSyncBound)
	defer stop()
	if err := pollUntil(bounded, 2*time.Second, "destination replay of "+source, func(last *pollEvidence) (bool, error) {
		state, description, behind, statusErr := s.journalStatus(bounded, source)
		if statusErr == nil && state == "up+replaying" && behind != nil && *behind == 0 {
			if m.Replica, statusErr = rbdMirrorImageInfo(bounded, s.destinationRun, source); statusErr == nil {
				if m.ReplicaSHA256, statusErr = s.rbdMirrorDestinationObject(bounded, m.Replica.ID); statusErr == nil && m.ReplicaSHA256 == m.SourceSHA256 {
					return true, nil
				}
			}
		}
		last.record(fmt.Sprintf("state=%s description=%s digest=%s", state, description, m.ReplicaSHA256), statusErr)
		return false, nil
	}); err != nil {
		return err
	}
	if _, err := c.rbdMirrorSourceShell(ctx, "rbd migration prepare "+source+" "+target); err != nil {
		return fmt.Errorf("native migration prepare: %w", err)
	}
	if m.Prepared, err = c.rbdMirrorMigrationStatusOf(ctx, rbdMirrorMigrationTarget); err != nil {
		return err
	}
	if m.SourceListedAfterPrepare, err = rbdMirrorListed(ctx, c.rbdMirrorSourceRun); err != nil {
		return err
	}
	// The daemon finds the primary gone and moves its linked replica to the
	// trash.
	started := time.Now()
	removal, stopRemoval := context.WithTimeout(ctx, rbdMirrorMigrationBound)
	defer stopRemoval()
	if err := pollUntil(removal, 2*time.Second, "removal of "+source, func(last *pollEvidence) (bool, error) {
		m.RemovalPolls++
		listed, err := rbdMirrorListed(removal, s.destinationRun)
		last.record(listed, err)
		if err == nil && !slices.Contains(listed, rbdMirrorMigrationSource) {
			m.DestinationListed = listed
			return true, nil
		}
		return false, nil
	}); err != nil {
		return err
	}
	m.RemovalSeconds = time.Since(started).Seconds()
	return nil
}

// rbdMirrorMigrationExecute is the migration-execute phase.
func (c *fixtureCluster) rbdMirrorMigrationExecute(ctx context.Context, s *rbdMirrorScope) error {
	m := &s.receipt.Migration
	if _, err := c.rbdMirrorSourceShell(ctx, "rbd migration execute "+rbdMirrorPool+"/"+rbdMirrorMigrationTarget+" --no-progress"); err != nil {
		return fmt.Errorf("native migration execute: %w", err)
	}
	var err error
	m.Executed, err = c.rbdMirrorMigrationStatusOf(ctx, rbdMirrorMigrationTarget)
	return err
}

// rbdMirrorMigrationCommit is the migration-commit phase.
func (c *fixtureCluster) rbdMirrorMigrationCommit(ctx context.Context, s *rbdMirrorScope) error {
	m := &s.receipt.Migration
	target := rbdMirrorPool + "/" + rbdMirrorMigrationTarget
	if _, err := c.rbdMirrorSourceShell(ctx, "rbd migration commit "+target+" --no-progress"); err != nil {
		return fmt.Errorf("native migration commit: %w", err)
	}
	var err error
	if m.Committed, err = c.rbdMirrorMigrationStatusOf(ctx, rbdMirrorMigrationTarget); err != nil {
		return err
	}
	if m.TargetInfo, err = rbdMirrorImageInfo(ctx, c.rbdMirrorSourceRun, target); err != nil {
		return err
	}
	if m.TargetSHA256, err = c.rbdMirrorSourceObject(ctx, m.TargetInfo.ID); err != nil {
		return err
	}
	if m.SourceListedAfterCommit, err = rbdMirrorListed(ctx, c.rbdMirrorSourceRun); err != nil {
		return err
	}
	// The destination bootstraps the new global ID and replays it.
	started := time.Now()
	bounded, stop := context.WithTimeout(ctx, rbdMirrorMigrationBound)
	defer stop()
	if err := pollUntil(bounded, 2*time.Second, "destination replay of "+target, func(last *pollEvidence) (bool, error) {
		m.CommitPolls++
		var statusErr error
		m.State, m.Description, m.EntriesBehind, statusErr = s.journalStatus(bounded, target)
		if statusErr == nil && m.State == "up+replaying" && m.EntriesBehind != nil && *m.EntriesBehind == 0 {
			if m.TargetReplica, statusErr = rbdMirrorImageInfo(bounded, s.destinationRun, target); statusErr == nil {
				if m.TargetReplicaSHA256, statusErr = s.rbdMirrorDestinationObject(bounded, m.TargetReplica.ID); statusErr == nil && m.TargetReplicaSHA256 == m.TargetSHA256 {
					return true, nil
				}
			}
		}
		last.record(fmt.Sprintf("state=%s description=%s digest=%s", m.State, m.Description, m.TargetReplicaSHA256), statusErr)
		return false, nil
	}); err != nil {
		return err
	}
	m.CommitSeconds = time.Since(started).Seconds()
	m.DestinationListedCommit, err = rbdMirrorListed(ctx, s.destinationRun)
	return err
}

func waitJournalObject(ctx context.Context, want string, read func(context.Context) (string, error)) error {
	var last pollFailures

	var mismatch error
	failure := func(err error) error {
		return fmt.Errorf("destination journal catch-up (want %.64q): %w", want, errors.Join(err, mismatch, last.observation, last.interruption))
	}
	for {
		got, err := read(ctx)
		if err == nil && got == want {
			return nil
		}
		// An interrupted read says nothing about the object. Keep the
		// previous observation alongside the error that ended the wait.
		if err != nil && errors.Is(err, ctx.Err()) {
			return failure(err)
		}
		if err != nil {
			last.record(fmt.Errorf("last destination object read: %w", err))
		} else {
			mismatch = fmt.Errorf("last destination object read: digest mismatch, got %.64q", got)
			// A completed read supersedes any earlier missing-object error.
			last = pollFailures{}
		}
		if err := sleepContext(ctx, 2*time.Second); err != nil {
			return failure(err)
		}
	}
}

//go:embed drivers/rbd_mirror_journal.py
var mirrorWriter string

package apiinventory

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// publicErrorKinds maps every exported sentinel of an internal package,
// keyed by its directory and name, to the public sentinel it matches with
// errors.Is. Each of them can reach a caller of a public package, so a
// caller classifies it by the public sentinel. The frame-layer kinds are
// installed by messenger's initialization, which this test links.
var publicErrorKinds = map[string]struct {
	internal, public error
	message          string
}{
	"internal/transport.ErrAuthentication":      {transport.ErrAuthentication, ceph.ErrAuthentication, "ceph messenger: frame authentication failed"},
	"internal/transport.ErrCRC":                 {transport.ErrCRC, messenger.ErrCRC, "ceph messenger: CRC mismatch"},
	"internal/transport.ErrAborted":             {transport.ErrAborted, messenger.ErrAborted, "ceph messenger: aborted frame"},
	"internal/transport.ErrNonce":               {transport.ErrNonce, messenger.ErrNonce, "ceph messenger: nonce counter exhausted"},
	"internal/transport.ErrCompression":         {transport.ErrCompression, messenger.ErrCompression, "ceph messenger: compression"},
	"internal/cephx.ErrTicket":                  {cephx.ErrTicket, ceph.ErrTicket, "cephx: missing, expired or malformed ticket"},
	"internal/cephx.ErrTicketIssue":             {cephx.ErrTicketIssue, ceph.ErrTicketIssue, "cephx: ticket cannot be issued"},
	"internal/cephx.ErrRotating":                {cephx.ErrRotating, ceph.ErrRotating, "cephx: invalid rotating secrets reply"},
	"internal/cephx.ErrKey":                     {cephx.ErrKey, ceph.ErrKey, "cephx: invalid or unsupported key"},
	"internal/cephx.ErrIntegrity":               {cephx.ErrIntegrity, ceph.ErrIntegrity, "cephx: ciphertext integrity check failed"},
	"internal/cephx.ErrMonPeerSecret":           {cephx.ErrMonPeerSecret, ceph.ErrMonPeerSecret, "cephx: invalid MON-role authorizer secret"},
	"internal/proto/osd.ErrRequest":             {osdproto.ErrRequest, cephosd.ErrRequest, "ceph osd: invalid object request"},
	"internal/proto/osd.ErrRequestVersion":      {osdproto.ErrRequestVersion, cephosd.ErrRequestVersion, "ceph osd: MOSDOp version not written to this session"},
	"internal/proto/osd.ErrFeatures":            {osdproto.ErrFeatures, cephosd.ErrFeatures, "ceph osd: unsupported negotiated encoding features"},
	"internal/proto/mgr.ErrServiceRegistration": {mgrproto.ErrServiceRegistration, cephmgr.ErrServiceRegistration, "ceph messenger: invalid MGR service registration data"},
	"internal/proto/mds.ErrMap":                 {mdsproto.ErrMap, cephmds.ErrMap, "ceph mds: invalid current map wire data"},
	"internal/proto/mds.ErrOptionalMetadata":    {mdsproto.ErrOptionalMetadata, cephmds.ErrOptionalMetadata, "ceph mds: invalid InodeStat optional metadata"},
	"internal/proto/mds.ErrRequest":             {mdsproto.ErrRequest, cephmds.ErrRequest, "ceph mds: invalid client request or reply wire data"},
	"internal/proto/mds.ErrSession":             {mdsproto.ErrSession, cephmds.ErrSession, "ceph mds: invalid client session wire data"},
}

// internalSentinels lists the exported package-level Err* variables declared
// in non-test files of the module's internal packages, keyed as in
// publicErrorKinds. Test-double packages (names ending in "test") and
// testcluster are excluded: they never reach a caller of a public package.
func internalSentinels(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(filepath.Join(root, "internal"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if name == "testdata" || testHelperName(name) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.VAR {
				continue
			}
			for _, s := range g.Specs {
				for _, id := range s.(*ast.ValueSpec).Names {
					if id.IsExported() && strings.HasPrefix(id.Name, "Err") {
						out = append(out, filepath.ToSlash(rel)+"."+id.Name)
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// TestInternalSentinelsHavePublicKinds fails when an internal package
// declares an exported sentinel that has no public counterpart in
// publicErrorKinds, or when an entry no longer matches its public sentinel.
// Public error kinds live in ceph, ceph/<protocol> and messenger (SPEC.md
// "Public error kinds").
func TestInternalSentinelsHavePublicKinds(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	found := internalSentinels(t, root)
	if len(found) < len(publicErrorKinds)/2 {
		t.Fatalf("found only %d internal sentinels: %v", len(found), found)
	}
	seen := map[string]bool{}
	for _, name := range found {
		seen[name] = true
		if _, ok := publicErrorKinds[name]; !ok {
			t.Errorf("%s has no public counterpart in publicErrorKinds", name)
		}
	}
	for name, kind := range publicErrorKinds {
		if !seen[name] {
			t.Errorf("publicErrorKinds lists %s, which no internal package declares", name)
		}
		if kind.internal == nil || kind.public == nil {
			t.Errorf("%s: nil sentinel", name)
			continue
		}
		if !errors.Is(kind.internal, kind.public) {
			t.Errorf("%s does not match its public sentinel %q", name, kind.public)
		}

		if got := kind.internal.Error(); got != kind.message {
			t.Errorf("%s reads %q, want %q", name, got, kind.message)
		}
	}
}

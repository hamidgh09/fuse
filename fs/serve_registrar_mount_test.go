package fs_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"bazil.org/fuse/fs/fstestutil"
)

// These tests go through the kernel, so they run the request handler and
// receive real FORGETs.

// mountedRegFile refuses the kernel's reference when told to, and reports
// when the kernel has let go of it.
type mountedRegFile struct {
	fstestutil.File
	refuse       bool
	unregistered chan struct{}
}

func (f *mountedRegFile) Register() bool { return !f.refuse }
func (f *mountedRegFile) Unregister()    { close(f.unregistered) }

// mountedRegDir resolves every name to a new file. The first refusals of
// them refuse the kernel's reference.
type mountedRegDir struct {
	fstestutil.Dir
	refusals int

	mu         sync.Mutex
	lookups    int
	last       *mountedRegFile
	registered atomic.Int32
}

func (d *mountedRegDir) Register() bool {
	d.registered.Add(1)
	return true
}

func (d *mountedRegDir) Unregister() {}

func (d *mountedRegDir) Lookup(ctx context.Context, name string) (fs.Node, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lookups++
	d.last = &mountedRegFile{refuse: d.lookups <= d.refusals, unregistered: make(chan struct{})}
	return d.last, nil
}

func (d *mountedRegDir) state() (int, *mountedRegFile) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lookups, d.last
}

func TestRegistrarRootIsRegistered(t *testing.T) {
	maybeParallel(t)
	dir := &mountedRegDir{}
	mnt, err := fstestutil.MountedT(t, fstestutil.SimpleFS{Node: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mnt.Close()

	if _, err := os.Stat(mnt.Dir); err != nil {
		t.Fatal(err)
	}
	if got := dir.registered.Load(); got != 1 {
		t.Fatalf("root was registered %d times, want 1", got)
	}
}

func TestRegistrarRefusedLookupIsRetriedAndForgetUnregisters(t *testing.T) {
	maybeParallel(t)
	dir := &mountedRegDir{refusals: 1}
	mnt, err := fstestutil.MountedT(t, fstestutil.SimpleFS{Node: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mnt.Close()

	if _, err := os.Stat(filepath.Join(mnt.Dir, "child")); err != nil {
		t.Fatalf("stat of a name whose first node was refused: %v", err)
	}
	lookups, file := dir.state()
	if lookups != 2 {
		t.Fatalf("Lookup ran %d times, want 2: once refused, once accepted", lookups)
	}

	if err := mnt.Server.InvalidateEntry(dir, "child"); err != nil {
		t.Fatalf("InvalidateEntry: %v", err)
	}
	select {
	case <-file.unregistered:
	case <-time.After(10 * time.Second):
		t.Fatal("Unregister was not called after the kernel dropped the entry")
	}
}

func TestRegistrarLookupGivesUpOnANodeThatKeepsRefusing(t *testing.T) {
	maybeParallel(t)
	dir := &mountedRegDir{refusals: 1 << 30}
	mnt, err := fstestutil.MountedT(t, fstestutil.SimpleFS{Node: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mnt.Close()

	_, err = os.Stat(filepath.Join(mnt.Dir, "child"))
	if !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stat = %v, want ESTALE", err)
	}
	// The kernel may repeat a lookup that failed with ESTALE, so the count is
	// a small multiple of the attempts made for one request.
	if lookups, _ := dir.state(); lookups == 0 || lookups > 16 {
		t.Fatalf("Lookup ran %d times, want a bounded number", lookups)
	}
}

// createRegDir has no entries. Every file created in it refuses the kernel's
// reference.
type createRegDir struct {
	fstestutil.Dir
	created  atomic.Int32
	released atomic.Int32
}

type createRegHandle struct {
	dir *createRegDir
}

func (h *createRegHandle) Release(ctx context.Context, req *fuse.ReleaseRequest) error {
	h.dir.released.Add(1)
	return nil
}

func (d *createRegDir) Lookup(ctx context.Context, name string) (fs.Node, error) {
	return nil, syscall.ENOENT
}

func (d *createRegDir) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fs.Node, fs.Handle, error) {
	d.created.Add(1)
	return &mountedRegFile{refuse: true, unregistered: make(chan struct{})}, &createRegHandle{dir: d}, nil
}

func TestRegistrarRefusedCreateReleasesItsHandle(t *testing.T) {
	maybeParallel(t)
	dir := &createRegDir{}
	mnt, err := fstestutil.MountedT(t, fstestutil.SimpleFS{Node: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mnt.Close()

	f, err := os.OpenFile(filepath.Join(mnt.Dir, "new"), os.O_CREATE|os.O_WRONLY, 0o644)
	if err == nil {
		f.Close()
		t.Fatal("create of a file whose node was refused succeeded")
	}
	if !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("create = %v, want ESTALE", err)
	}
	created, released := dir.created.Load(), dir.released.Load()
	if created == 0 || released != created {
		t.Fatalf("%d handles created, %d released: every handle the kernel never received must be released", created, released)
	}
}

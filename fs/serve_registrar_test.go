package fs

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"bazil.org/fuse"
)

// regNode refuses the kernel's reference once it has been unregistered,
// the way a file system does that never reuses a forgotten node.
type regNode struct {
	dir  *regDir
	dead atomic.Bool
}

func (*regNode) Attr(ctx context.Context, a *fuse.Attr) error { return nil }

func (n *regNode) Register() bool {
	if n.dead.Load() {
		return false
	}
	if live := n.dir.live.Add(1); live != 1 {
		n.dir.violations.Add(1)
	}
	return true
}

func (n *regNode) Unregister() {
	n.dead.Store(true)
	n.dir.live.Add(-1)
}

// regDir holds the one node its single name resolves to.
type regDir struct {
	mu         sync.Mutex
	current    *regNode
	live       atomic.Int64
	violations atomic.Int64
}

func (d *regDir) lookup() *regNode {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.current == nil || d.current.dead.Load() {
		d.current = &regNode{dir: d}
	}
	return d.current
}

func TestRegistrarRefusedNodeIsNotSaved(t *testing.T) {
	s := New(nil, nil)
	s.node = append(s.node, nil)
	n := &regNode{dir: &regDir{}}
	n.dead.Store(true)

	if _, _, ok := s.saveNode(2, n); ok {
		t.Fatal("saveNode accepted a node whose Register returned false")
	}
	if _, ok := s.nodeRef[n]; ok {
		t.Fatal("refused node is in the node table")
	}
}

func TestRegistrarFollowsReferenceCount(t *testing.T) {
	s := New(nil, nil)
	s.node = append(s.node, nil)
	d := &regDir{}
	n := d.lookup()

	id, _, _ := s.saveNode(2, n)
	s.saveNode(2, n)
	if got := d.live.Load(); got != 1 {
		t.Fatalf("live after two references = %d, want 1", got)
	}
	s.dropNode(id, 1)
	if n.dead.Load() {
		t.Fatal("Unregister called while a reference remained")
	}
	s.dropNode(id, 1)
	if !n.dead.Load() {
		t.Fatal("Unregister not called after the last reference was dropped")
	}
}

// Lookups and forgets of one name race each other. At no moment may the
// kernel hold two different nodes for it.
func TestRegistrarLookupForgetRace(t *testing.T) {
	s := New(nil, nil)
	s.node = append(s.node, nil)
	d := &regDir{}

	const workers = 16
	const rounds = 2000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				var id fuse.NodeID
				for {
					var ok bool
					if id, _, ok = s.saveNode(2, d.lookup()); ok {
						break
					}
				}
				s.dropNode(id, 1)
			}
		}()
	}
	wg.Wait()

	if v := d.violations.Load(); v != 0 {
		t.Fatalf("%d times the kernel was given a second node for the same name", v)
	}
	if live := d.live.Load(); live != 0 {
		t.Fatalf("live = %d after every reference was dropped, want 0", live)
	}
}

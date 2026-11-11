// Package sdk is the Go side of Karavel's SDK door (docs/ARCHITECTURE.md
// §8, crates/karavel-gateway/src/sdk.rs): a co-located process maps the
// store's arena and watch ring read-only and reads objects in place, by
// the optimistic protocol (sequence, copy, sequence again), with no
// stream and no cgo; it writes by encoding a batch into a staging region
// it shares with the gateway and naming the range in one small message.
//
// This file is the raw client: bytes, offsets and versions. Follower and
// Store (follow.go) keep typed, indexed copies current from the ring.
//
// The layouts are the gateway build's (ABI below); the SDK and the
// gateway are built from the same tree.
package sdk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

const (
	magic = 0x4b52564c53444b31 // "KRVLSDK1"
	// ABI is the door's layout version; Dial fails against another.
	ABI = 1

	opSubmit = 1
	opList   = 2
	opFetch  = 3

	entryHeader = 24
	recordSize  = 64
)

// Status of one staged write.
type Status uint64

const (
	OK Status = iota
	// Conflict: the object is at another version (Result.RV).
	Conflict
	NotFound
	// Exists: a create of a key that is there (Result.RV is its version).
	Exists
	// Invalid: the door refused the entry (the key does not name the
	// object in the bytes, an unknown kind, bytes that do not decode).
	Invalid
	// Capacity: the store's declared capacity is exhausted.
	Capacity
	// Unavailable: the store is replicated and had no leader, or its
	// leader changed while the write was in flight. The write may or may
	// not have happened: read before retrying.
	Unavailable
)

func (s Status) String() string {
	switch s {
	case OK:
		return "ok"
	case Conflict:
		return "conflict"
	case NotFound:
		return "not found"
	case Exists:
		return "already exists"
	case Invalid:
		return "invalid"
	case Capacity:
		return "capacity exceeded"
	case Unavailable:
		return "unavailable"
	}
	return fmt.Sprintf("status %d", uint64(s))
}

// Any is the expected version of an unconditional write. 0 means "must
// not exist"; anything else is the version the object must be at.
const Any = ^uint64(0)

// Ring operations.
const (
	OpPut    = 1
	OpDelete = 2
)

// Record is one operation in the watch ring, in the gateway's layout.
type Record struct {
	// Index is the operation's log index: the object's new
	// resourceVersion, or the version of the deletion.
	Index  uint64
	Offset uint64
	Seq    uint64
	PrevRV uint64
	NsID   uint32
	NameID uint32
	Kind   uint8
	Op     uint8
	_      [22]byte
}

// Entry is one object in a List: where its bytes are and at what version.
type Entry struct {
	NsID   uint32
	NameID uint32
	Offset uint64
	Seq    uint64
	RV     uint64
}

// ErrGone: the ring no longer holds the records asked for; list again.
var ErrGone = errors.New("karavel sdk: ring position truncated")

// Client is one connection to the door. Reads of the arena and the ring
// are lock-free and safe from any goroutine; socket requests and batch
// commits are serialized.
type Client struct {
	mu   sync.Mutex
	conn *net.UnixConn

	arena   []byte
	ring    []byte
	staging []byte

	headerSize uint64
	largeBit   uint64
	ringHeader uint64
	headAt     uint64
	ringCap    uint64

	// Fallbacks counts optimistic reads that lost the race or pointed
	// outside the arena file.
	Fallbacks atomic.Uint64
}

// Dial connects to the door at path. stagingMiB sizes the write staging
// region (0: the gateway's default, 64 MiB); a batch larger than the
// region is committed in several submissions.
func Dial(path string, stagingMiB int) (*Client, error) {
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	var hello [16]byte
	binary.LittleEndian.PutUint64(hello[0:], magic)
	binary.LittleEndian.PutUint32(hello[8:], ABI)
	binary.LittleEndian.PutUint32(hello[12:], uint32(stagingMiB))
	if _, err := conn.Write(hello[:]); err != nil {
		conn.Close()
		return nil, err
	}
	var h [96]byte
	oob := make([]byte, syscall.CmsgSpace(3*4))
	n, oobn, _, _, err := conn.ReadMsgUnix(h[:], oob)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if n < 32 || binary.LittleEndian.Uint64(h[0:]) != magic {
		// A refusal is an ordinary response: status, count, x, length.
		msg := make([]byte, 64)
		m, _ := conn.Read(msg)
		conn.Close()
		return nil, fmt.Errorf("karavel sdk: door refused the connection (its ABI %d, ours %d): %s",
			binary.LittleEndian.Uint64(h[16:]), ABI, append(h[32:n], msg[:m]...))
	}
	if n < len(h) {
		if _, err := io.ReadFull(conn, h[n:]); err != nil {
			conn.Close()
			return nil, err
		}
	}
	cmsgs, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil || len(cmsgs) != 1 {
		conn.Close()
		return nil, fmt.Errorf("karavel sdk: no descriptors in the hello: %v", err)
	}
	fds, err := syscall.ParseUnixRights(&cmsgs[0])
	if err != nil || len(fds) != 3 {
		conn.Close()
		return nil, fmt.Errorf("karavel sdk: want 3 descriptors, got %d: %v", len(fds), err)
	}
	defer func() {
		for _, fd := range fds {
			syscall.Close(fd)
		}
	}()
	f := func(i int) uint64 { return binary.LittleEndian.Uint64(h[8*i:]) }
	c := &Client{
		conn:       conn,
		headerSize: f(8),
		largeBit:   f(9),
		ringHeader: f(10),
		headAt:     f(11),
		ringCap:    f(5),
	}
	if c.arena, err = syscall.Mmap(fds[0], 0, int(f(2)), syscall.PROT_READ, syscall.MAP_SHARED); err != nil {
		conn.Close()
		return nil, fmt.Errorf("map arena: %w", err)
	}
	if c.ring, err = syscall.Mmap(fds[1], 0, int(f(4)), syscall.PROT_READ, syscall.MAP_SHARED); err != nil {
		conn.Close()
		return nil, fmt.Errorf("map ring: %w", err)
	}
	if c.staging, err = syscall.Mmap(fds[2], 0, int(f(7)), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED); err != nil {
		conn.Close()
		return nil, fmt.Errorf("map staging: %w", err)
	}
	return c, nil
}

// Close ends the connection. The mappings are left in place: a reader on
// another goroutine may be in them.
func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) request(op, a uint32, b, cc uint64, extra []byte) (status, count, x uint64, payload []byte, err error) {
	req := make([]byte, 32, 32+len(extra))
	binary.LittleEndian.PutUint32(req[0:], op)
	binary.LittleEndian.PutUint32(req[4:], a)
	binary.LittleEndian.PutUint64(req[8:], b)
	binary.LittleEndian.PutUint64(req[16:], cc)
	req = append(req, extra...)
	if _, err = c.conn.Write(req); err != nil {
		return
	}
	var h [32]byte
	if _, err = io.ReadFull(c.conn, h[:]); err != nil {
		return
	}
	status = binary.LittleEndian.Uint64(h[0:])
	count = binary.LittleEndian.Uint64(h[8:])
	x = binary.LittleEndian.Uint64(h[16:])
	payload = make([]byte, binary.LittleEndian.Uint64(h[24:]))
	_, err = io.ReadFull(c.conn, payload)
	return
}

// List returns every object of a kind as of one log index: where each
// one's bytes are, not the bytes. prefix narrows by name (the opaque
// kind is one keyspace, named by etcd key). Read each entry; one that
// has changed since has a ring record above the index.
func (c *Client) List(kind uint8, prefix string) (index uint64, entries []Entry, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, n, index, p, err := c.request(opList, uint32(kind), uint64(len(prefix)), 0, []byte(prefix))
	if err != nil {
		return 0, nil, err
	}
	if st != 0 || uint64(len(p)) != n*32 {
		return 0, nil, fmt.Errorf("karavel sdk: list: status %d", st)
	}
	entries = make([]Entry, n)
	for i := range entries {
		b := p[i*32:]
		entries[i] = Entry{
			NsID:   binary.LittleEndian.Uint32(b[0:]),
			NameID: binary.LittleEndian.Uint32(b[4:]),
			Offset: binary.LittleEndian.Uint64(b[8:]),
			Seq:    binary.LittleEndian.Uint64(b[16:]),
			RV:     binary.LittleEndian.Uint64(b[24:]),
		}
	}
	return index, entries, nil
}

// Fetch asks the gateway for the current object under a record's ids, by
// copy: the fallback when Read fails and no later record explains why
// (an object over 64 KB lives outside the arena file).
func (c *Client) Fetch(kind uint8, nsID, nameID uint32) (b []byte, rv uint64, found bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, _, rv, p, err := c.request(opFetch, uint32(kind), uint64(nsID), uint64(nameID), nil)
	if err != nil {
		return nil, 0, false, err
	}
	return p, rv, st == 0, nil
}

func (c *Client) word(b []byte, at uint64) *uint64 {
	return (*uint64)(unsafe.Pointer(&b[at]))
}

// InFile reports whether an offset is in the arena file (false: a large
// object, which only Fetch reaches).
func (c *Client) InFile(offset uint64) bool {
	return offset&c.largeBit == 0 && offset+c.headerSize <= uint64(len(c.arena))
}

// Read copies the object at (offset, seq) out of the arena, if the slot
// still holds that version: the sequence is read, the bytes copied, the
// sequence read again. false means the slot was reused, so the object
// has since been replaced or deleted and the ring says which.
func (c *Client) Read(offset, seq uint64) ([]byte, bool) {
	if !c.InFile(offset) {
		return nil, false
	}
	// Slot header: seq, rv, len, class.
	sp := c.word(c.arena, offset)
	if atomic.LoadUint64(sp) != seq {
		c.Fallbacks.Add(1)
		return nil, false
	}
	n := atomic.LoadUint64(c.word(c.arena, offset+16))
	body := offset + c.headerSize
	if n > 1<<16 || body+n > uint64(len(c.arena)) {
		c.Fallbacks.Add(1)
		return nil, false
	}
	out := make([]byte, n)
	copy(out, c.arena[body:body+n])
	if atomic.LoadUint64(sp) != seq {
		c.Fallbacks.Add(1)
		return nil, false
	}
	return out, true
}

// firstAt is where the ring's header holds the log index of position 0.
// It changes when the gateway restores its state from a snapshot (a
// replica catching up): the ring is emptied and every reader lists again.
const firstAt = 16

// FirstIndex is the log index of ring position 0.
func (c *Client) FirstIndex() uint64 {
	return atomic.LoadUint64(c.word(c.ring, firstAt))
}

// Head is the log index the ring has reached: every operation at or
// below it has a record (while the ring still holds it).
func (c *Client) Head() uint64 {
	return c.FirstIndex() + atomic.LoadUint64(c.word(c.ring, c.headAt)) - 1
}

// ReadRing copies the records for log indexes from `from` on into out
// and returns how many. ErrGone if the ring has dropped them.
func (c *Client) ReadRing(from uint64, out []Record) (int, error) {
	first := c.FirstIndex()
	if first == ^uint64(0) || from < first {
		return 0, ErrGone
	}
	pos := from - first
	head := atomic.LoadUint64(c.word(c.ring, c.headAt))
	if head > c.ringCap && pos < head-c.ringCap {
		return 0, ErrGone
	}
	end := min(head, pos+uint64(len(out)))
	n := 0
	for i := pos; i < end; i++ {
		at := c.ringHeader + (i&(c.ringCap-1))*recordSize
		out[n] = *(*Record)(unsafe.Pointer(&c.ring[at]))
		n++
	}
	// The writer may have lapped the copy, or reset the ring under it.
	head = atomic.LoadUint64(c.word(c.ring, c.headAt))
	if c.FirstIndex() != first || (head > c.ringCap && pos < head-c.ringCap) {
		return 0, ErrGone
	}
	return n, nil
}

// WaitRing blocks until the ring holds a record for log index `from` or
// the timeout passes. The head is a futex the applier wakes once per
// batch; the wait is on this process's read-only mapping of it.
func (c *Client) WaitRing(from uint64, timeout time.Duration) {
	first := c.FirstIndex()
	head := atomic.LoadUint64(c.word(c.ring, c.headAt))
	if first == ^uint64(0) || from < first || first+head > from {
		return
	}
	ts := syscall.NsecToTimespec(int64(timeout))
	const futexWait = 0
	_, _, errno := syscall.Syscall6(syscall.SYS_FUTEX,
		uintptr(unsafe.Pointer(&c.ring[c.headAt])), futexWait, uintptr(uint32(head)),
		uintptr(unsafe.Pointer(&ts)), 0, 0)
	switch errno {
	case 0, syscall.EAGAIN, syscall.ETIMEDOUT, syscall.EINTR:
	default:
		// No futex on this mapping: poll.
		time.Sleep(200 * time.Microsecond)
	}
}

type staged struct {
	op       uint8
	kind     uint8
	ns, name string
	value    []byte
	expected uint64
}

// Batch is a set of writes submitted together. Values are referenced,
// not copied, until Commit.
type Batch struct {
	c       *Client
	entries []staged
}

// Result of one write: on OK the new version (for a delete, the
// deletion's); on Conflict or Exists the object's current version.
type Result struct {
	Status Status
	RV     uint64
}

func (c *Client) NewBatch() *Batch { return &Batch{c: c} }

// Put stages a write of the stored bytes of an object under its key.
func (b *Batch) Put(kind uint8, ns, name string, value []byte, expected uint64) {
	b.entries = append(b.entries, staged{OpPut, kind, ns, name, value, expected})
}

func (b *Batch) Delete(kind uint8, ns, name string, expected uint64) {
	b.entries = append(b.entries, staged{OpDelete, kind, ns, name, nil, expected})
}

func (b *Batch) Len() int { return len(b.entries) }

func (e *staged) size() int {
	return (entryHeader + len(e.ns) + len(e.name) + len(e.value) + 7) &^ 7
}

// Commit encodes the batch into the staging region and submits it: one
// round trip, and one applier batch unless the applier was mid-batch.
// Results are in staging order. Each write stands alone (a conflict
// fails that write, not the batch). An error is the connection's.
func (b *Batch) Commit() ([]Result, error) {
	c := b.c
	c.mu.Lock()
	defer c.mu.Unlock()
	results := make([]Result, 0, len(b.entries))
	for start := 0; start < len(b.entries); {
		at, n := 0, 0
		for i := start; i < len(b.entries); i++ {
			e := &b.entries[i]
			sz := e.size()
			if at+sz > len(c.staging) {
				break
			}
			h := c.staging[at:]
			h[0], h[1] = e.op, e.kind
			binary.LittleEndian.PutUint16(h[2:], uint16(len(e.ns)))
			binary.LittleEndian.PutUint32(h[4:], uint32(len(e.name)))
			binary.LittleEndian.PutUint32(h[8:], uint32(len(e.value)))
			binary.LittleEndian.PutUint32(h[12:], 0)
			binary.LittleEndian.PutUint64(h[16:], e.expected)
			p := entryHeader
			p += copy(h[p:], e.ns)
			p += copy(h[p:], e.name)
			copy(h[p:], e.value)
			at += sz
			n++
		}
		if n == 0 {
			return results, fmt.Errorf("karavel sdk: a write of %d bytes does not fit the %d-byte staging region",
				b.entries[start].size(), len(c.staging))
		}
		st, count, _, p, err := c.request(opSubmit, uint32(n), 0, uint64(at), nil)
		if err != nil {
			return results, err
		}
		if st != 0 || int(count) != n || len(p) != n*16 {
			return results, fmt.Errorf("karavel sdk: submit refused: %s", p)
		}
		for i := 0; i < n; i++ {
			results = append(results, Result{
				Status: Status(binary.LittleEndian.Uint64(p[i*16:])),
				RV:     binary.LittleEndian.Uint64(p[i*16+8:]),
			})
		}
		start += n
	}
	b.entries = b.entries[:0]
	return results, nil
}

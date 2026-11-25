package neighbor

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	wireTag          = "RQv1"
	chunkSize        = 24 << 10
	fragmentHeader   = 56
	MaxMessage       = 16 << 20
	maxAssemblies    = 128
	maxAssemblyBytes = 32 << 20
)

type MessageKind uint8

const (
	Greeting MessageKind = 1 + iota
	LinkState
	ProbeRequest
	ProbeReply
	Inventory
)

func (k MessageKind) valid() bool {
	return k >= Greeting && k <= Inventory
}

type Packet struct {
	From RouterID
	Kind MessageKind
	Body []byte
}

type Fabric struct {
	path    string
	fd      *net.UnixConn
	paths   map[RouterID]string
	peers   map[string]RouterID
	close   sync.Once
	writeMu sync.Mutex
	expire  time.Duration
}

func Address(dir string, id RouterID, kind string) string {
	return filepath.Join(dir, string(id)+"."+kind)
}

func OpenFabric(dir string, id RouterID, routers []Router) (*Fabric, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	f := &Fabric{paths: make(map[RouterID]string), peers: make(map[string]RouterID), expire: 3 * time.Second}
	for _, r := range routers {
		path := Address(dir, r.ID, "wire")
		if len(path) > 103 {
			return nil, fmt.Errorf("Unix socket path too long: %s", path)
		}
		f.paths[r.ID] = path
		f.peers[path] = r.ID
	}
	f.path = f.paths[id]
	if f.path == "" {
		return nil, fmt.Errorf("unknown local router %s", id)
	}
	addr := &net.UnixAddr{Name: f.path, Net: "unixgram"}
	f.fd, err = net.ListenUnixgram("unixgram", addr)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func RemoveStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("refusing to replace non-socket %s", path)
	}
	return os.Remove(path)
}

func (f *Fabric) Close() {
	f.close.Do(func() {
		f.fd.Close()
		RemoveStaleSocket(f.path)
	})
}

func (f *Fabric) Send(to RouterID, kind MessageKind, body []byte) error {
	target, ok := f.paths[to]
	if !ok || target == f.path || !kind.valid() || len(body) == 0 || len(body) > MaxMessage {
		return fmt.Errorf("invalid fabric destination, kind or size")
	}
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	check := sha256.Sum256(body)
	total := len(body)
	for start := 0; start < total; start += chunkSize {
		end := min(start+chunkSize, total)
		packet := make([]byte, fragmentHeader+end-start)
		copy(packet, wireTag)
		packet[4] = byte(kind)
		copy(packet[8:16], token[:])
		binary.BigEndian.PutUint32(packet[16:], uint32(total))
		binary.BigEndian.PutUint32(packet[20:], uint32(start))
		copy(packet[24:56], check[:])
		copy(packet[56:], body[start:end])
		f.writeMu.Lock()
		err := f.fd.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
		if err == nil {
			var n int
			n, err = f.fd.WriteToUnix(packet, &net.UnixAddr{Name: target, Net: "unixgram"})
			if err == nil && n != len(packet) {
				err = fmt.Errorf("short fabric datagram")
			}
		}
		f.writeMu.Unlock()
		if err != nil {
			return fmt.Errorf("send to %s: %w", to, err)
		}
	}
	return nil
}

// Receive assembles messages on one reader goroutine. A partial message is
// never delivered, and old partial work can be discarded on the next packet.
func (f *Fabric) Receive(deliver func(Packet)) error {
	buffer := make([]byte, fragmentHeader+chunkSize+1)
	assembler := newAssembler(f.expire)
	for {
		n, addr, err := f.fd.ReadFromUnix(buffer)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if addr == nil {
			continue
		}
		source, known := f.peers[filepath.Clean(addr.Name)]
		if !known || addr.Name == f.path {
			continue
		}
		if out, ok := assembler.add(source, buffer[:n], time.Now()); ok {
			deliver(out)
		}
	}
}

type assemblyKey struct {
	sender RouterID
	kind   MessageKind
	token  [8]byte
}

type assembly struct {
	total     int
	check     [32]byte
	until     time.Time
	data      []byte
	chunks    []bool
	remaining int
}

type assembler struct {
	work map[assemblyKey]*assembly
	used int
	ttl  time.Duration
}

func newAssembler(ttl time.Duration) *assembler {
	return &assembler{work: make(map[assemblyKey]*assembly), ttl: ttl}
}

func (a *assembler) drop(key assemblyKey) {
	a.used -= a.work[key].total
	delete(a.work, key)
}

func (a *assembler) add(from RouterID, b []byte, now time.Time) (Packet, bool) {
	for key, p := range a.work {
		if !p.until.After(now) {
			a.drop(key)
		}
	}
	if len(b) <= fragmentHeader || len(b) > fragmentHeader+chunkSize || !bytes.Equal(b[:4], []byte(wireTag)) ||
		b[5] != 0 || b[6] != 0 || b[7] != 0 {
		return Packet{}, false
	}
	kind := MessageKind(b[4])
	if !kind.valid() {
		return Packet{}, false
	}
	key := assemblyKey{sender: from, kind: kind, token: [8]byte(b[8:16])}
	total := int(binary.BigEndian.Uint32(b[16:]))
	start := int(binary.BigEndian.Uint32(b[20:]))
	check := [32]byte(b[24:56])
	payload := b[56:]
	if total < 1 || total > MaxMessage || start >= total || start%chunkSize != 0 ||
		len(payload) != min(chunkSize, total-start) {
		return Packet{}, false
	}
	state := a.work[key]
	if total == len(payload) {
		if sha256.Sum256(payload) != check {
			return Packet{}, false
		}
		return Packet{From: from, Kind: kind, Body: bytes.Clone(payload)}, true
	}
	if state == nil {
		if len(a.work) >= maxAssemblies || total > maxAssemblyBytes-a.used {
			return Packet{}, false
		}
		chunks := (total-1)/chunkSize + 1
		state = &assembly{total: total, check: check, until: now.Add(a.ttl),
			data: make([]byte, total), chunks: make([]bool, chunks), remaining: chunks}
		a.work[key] = state
		a.used += total
	} else if state.total != total || state.check != check {
		a.drop(key)
		return Packet{}, false
	}
	i := start / chunkSize
	if state.chunks[i] {
		if !bytes.Equal(state.data[start:start+len(payload)], payload) {
			a.drop(key)
		}
		return Packet{}, false
	}
	state.chunks[i] = true
	state.remaining--
	copy(state.data[start:], payload)
	if state.remaining > 0 {
		return Packet{}, false
	}
	a.drop(key)
	if sha256.Sum256(state.data) != check {
		return Packet{}, false
	}
	return Packet{From: from, Kind: kind, Body: state.data}, true
}

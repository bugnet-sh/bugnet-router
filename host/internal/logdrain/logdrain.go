// Package logdrain is bugnet-host logs, which drains every VM's VMM log and metrics pipes (3.9)
// The core opens each pipe's read end and passes it over a Unix socket by SCM_RIGHTS (S5)
// Each pipe keeps a file of its own, its lines past a per-minute count dropped and its size capped
package logdrain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// The drain's places and caps (spec 3.9)
const (
	// Socket is the core's socket the drain dials for the pipes' read ends
	Socket = "/run/bugnet-host/sock/logs.sock"
	// Dir holds one log file per VM and one metrics file beside it
	Dir = "/var/lib/bugnet-host/logs"
	// PerMinute is how many lines a pipe keeps in any one minute
	PerMinute = 50
	// CapBytes is what a VM's two files hold together at most
	CapBytes = 256 << 10
	// MaxLine is the longest line kept, a longer one cut to it
	MaxLine = 16 << 10
)

// Pipe names which of a VM's two pipes a read end drains
type Pipe byte

// The two pipes of a VM, its VMM log and its metrics
const (
	PipeLog     Pipe = 'l'
	PipeMetrics Pipe = 'm'
)

// maxID caps a VM id, which names its files
const maxID = 64

// msgSize is one message, the pipe byte, the id's length and the id padded to maxID
const msgSize = 2 + maxID

// readSize is what one read from a pipe takes
const readSize = 4096

// redial is how long the drain waits before it dials the core again
var redial = time.Second

// idRE is a VM id fit to name a file, never a dot or a slash
var idRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// name is the file a pipe of the VM id writes
func (p Pipe) name(id string) string {
	if p == PipeMetrics {
		return id + ".metrics"
	}
	return id
}

func checkPipe(id string, p Pipe) error {
	if !idRE.MatchString(id) {
		return fmt.Errorf("logdrain: VM id %q", id)
	}
	if p != PipeLog && p != PipeMetrics {
		return fmt.Errorf("logdrain: pipe %q", byte(p))
	}
	return nil
}

// Pass sends the read end f of a VM's pipe to the drain on c, as the core does, leaving f open
func Pass(c *net.UnixConn, id string, p Pipe, f *os.File) error {
	if err := checkPipe(id, p); err != nil {
		return err
	}
	msg := make([]byte, msgSize)
	msg[0], msg[1] = byte(p), byte(len(id))
	copy(msg[2:], id)
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var werr error
	// Control lends the descriptor without the blocking mode Fd would set on it
	if err := rc.Control(func(fd uintptr) {
		var n, oobn int
		oob := unix.UnixRights(int(fd))
		n, oobn, werr = c.WriteMsgUnix(msg, oob, nil)
		if werr == nil && (n != len(msg) || oobn != len(oob)) {
			werr = io.ErrShortWrite
		}
	}); err != nil {
		return err
	}
	return werr
}

// Run drains the pipes the core passes on sock into logDir until ctx ends, redialling the core
func Run(ctx context.Context, sock, logDir string, perMinute int, capBytes int64,
	maxPipes int) error {
	switch {
	case perMinute < 1:
		return fmt.Errorf("logdrain: %d lines a minute", perMinute)
	case capBytes < 4*(MaxLine+1):
		return fmt.Errorf("logdrain: a cap of %d bytes holds too few lines", capBytes)
	case maxPipes < 1:
		return fmt.Errorf("logdrain: %d pipes", maxPipes)
	}
	if err := os.MkdirAll(logDir, 0o750); err != nil {
		return err
	}
	d := &drain{dir: logDir, perMinute: perMinute, fileCap: capBytes / 2, maxPipes: maxPipes,
		now: time.Now, pipes: map[key]*pipe{}}
	defer d.closeAll()
	last := ""
	for {
		var dialer net.Dialer
		c, err := dialer.DialContext(ctx, "unix", sock)
		if err == nil {
			last = ""
			stop := context.AfterFunc(ctx, func() { _ = c.Close() })
			err = d.serve(c.(*net.UnixConn))
			stop()
			_ = c.Close()
		}
		if ctx.Err() != nil {
			return nil
		}
		// The same failure once a second, as while the core is down, is told once
		if err != nil && !errors.Is(err, io.EOF) && err.Error() != last {
			last = err.Error()
			fmt.Fprintf(os.Stderr, "bugnet-host logs: %s\n", last)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(redial):
		}
	}
}

// key is one pipe of one VM
type key struct {
	id   string
	pipe Pipe
}

// pipe is a read end the drain holds and the goroutine draining it
type pipe struct {
	f    *os.File
	done chan struct{}
}

type drain struct {
	dir       string
	perMinute int
	fileCap   int64
	maxPipes  int
	now       func() time.Time

	mu    sync.Mutex
	pipes map[key]*pipe
	wg    sync.WaitGroup
}

// serve takes read ends from one connection to the core until it ends
func (d *drain) serve(c *net.UnixConn) error {
	buf := make([]byte, msgSize)
	oob := make([]byte, unix.CmsgSpace(4*4))
	for {
		n, oobn, flags, _, err := c.ReadMsgUnix(buf, oob)
		fds := rights(oob[:oobn])
		if err == nil && (n != msgSize || flags&unix.MSG_CTRUNC != 0 || len(fds) != 1) {
			err = fmt.Errorf("logdrain: a message of %d bytes with %d descriptors", n, len(fds))
		}
		var k key
		if err == nil {
			k, err = parse(buf)
		}
		if err != nil {
			for _, fd := range fds {
				_ = unix.Close(fd)
			}
			return err
		}
		d.add(k, fds[0])
	}
}

// rights reads the descriptors a message carried
func rights(oob []byte) []int {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return nil
	}
	var fds []int
	for i := range msgs {
		got, err := unix.ParseUnixRights(&msgs[i])
		if err == nil {
			fds = append(fds, got...)
		}
	}
	return fds
}

func parse(msg []byte) (key, error) {
	n := int(msg[1])
	if n > maxID || bytes.IndexFunc(msg[2+n:], func(r rune) bool { return r != 0 }) >= 0 {
		return key{}, errors.New("logdrain: a message with a bad id")
	}
	k := key{id: string(msg[2 : 2+n]), pipe: Pipe(msg[0])}
	return k, checkPipe(k.id, k.pipe)
}

// add drains fd as k, replacing a pipe already held as k, refusing one past maxPipes
func (d *drain) add(k key, fd int) {
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO ||
		unix.SetNonblock(fd, true) != nil {
		_ = unix.Close(fd)
		fmt.Fprintf(os.Stderr, "bugnet-host logs: %s came as no pipe\n", k.pipe.name(k.id))
		return
	}
	unix.CloseOnExec(fd)
	// A non-blocking descriptor goes to the poller, so a read waits without a thread
	f := os.NewFile(uintptr(fd), k.pipe.name(k.id))
	d.mu.Lock()
	old := d.pipes[k]
	if old == nil && len(d.pipes) >= d.maxPipes {
		d.mu.Unlock()
		_ = f.Close()
		fmt.Fprintf(os.Stderr, "bugnet-host logs: %d pipes held, %s dropped\n", d.maxPipes,
			f.Name())
		return
	}
	delete(d.pipes, k)
	d.mu.Unlock()
	if old != nil {
		_ = old.f.Close()
		<-old.done
	}
	lf, err := openLog(d.dir, k.pipe.name(k.id), d.perMinute, d.fileCap, d.now)
	if err != nil {
		_ = f.Close()
		fmt.Fprintf(os.Stderr, "bugnet-host logs: %v\n", err)
		return
	}
	p := &pipe{f: f, done: make(chan struct{})}
	d.mu.Lock()
	d.pipes[k] = p
	d.wg.Add(1)
	d.mu.Unlock()
	go d.read(k, p, lf)
}

// closeAll closes every pipe and waits for their goroutines
func (d *drain) closeAll() {
	d.mu.Lock()
	for _, p := range d.pipes {
		_ = p.f.Close()
	}
	d.mu.Unlock()
	d.wg.Wait()
}

// read drains one pipe line by line into its file until its writer leaves or it is closed
func (d *drain) read(k key, p *pipe, lf *logFile) {
	defer d.wg.Done()
	defer close(p.done)
	defer func() { _ = lf.close() }()
	defer func() {
		d.mu.Lock()
		if d.pipes[k] == p {
			delete(d.pipes, k)
		}
		d.mu.Unlock()
		_ = p.f.Close()
	}()
	rc, err := p.f.SyscallConn()
	if err != nil {
		return
	}
	var lines lineCutter
	buf := make([]byte, readSize)
	for {
		n, err := readPipe(p.f, rc, buf)
		lines.feed(buf[:n], lf.keep)
		if err != nil {
			lines.flush(lf.keep)
			return
		}
	}
}

// lineCutter splits a byte stream into lines, cutting each at MaxLine and dropping the rest
type lineCutter struct {
	line []byte
	cut  bool
}

// feed passes each line b completes, newline included, to keep
func (c *lineCutter) feed(b []byte, keep func([]byte) error) {
	for len(b) > 0 {
		i := bytes.IndexByte(b, '\n')
		part := b
		if i >= 0 {
			part, b = b[:i], b[i+1:]
		} else {
			b = nil
		}
		if !c.cut {
			if room := MaxLine - len(c.line); len(part) > room {
				c.line = append(c.line, part[:room]...)
				c.emit(keep)
				c.cut = true
			} else {
				c.line = append(c.line, part...)
			}
		}
		if i >= 0 {
			if !c.cut {
				c.emit(keep)
			}
			c.line, c.cut = c.line[:0], false
		}
	}
}

// flush passes a last line the pipe ended inside
func (c *lineCutter) flush(keep func([]byte) error) {
	if len(c.line) > 0 && !c.cut {
		c.emit(keep)
	}
	c.line, c.cut = c.line[:0], false
}

func (c *lineCutter) emit(keep func([]byte) error) {
	// A file that cannot take a line loses that line, never the pipe
	_ = keep(append(c.line, '\n'))
	c.line = c.line[:0]
}

// logFile is one pipe's file, the lines it kept in the last minute and its size
type logFile struct {
	dir, name string
	f         *os.File
	size      int64
	capBytes  int64
	perMinute int
	now       func() time.Time
	kept      []time.Time
	head      int
}

// openLog opens or makes a pipe's file in dir for appending, never through a symlink
func openLog(dir, name string, perMinute int, capBytes int64,
	now func() time.Time) (*logFile, error) {
	f, err := os.OpenFile(filepath.Join(dir, name),
		os.O_RDWR|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW, 0o640)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &logFile{dir: dir, name: name, f: f, size: info.Size(), capBytes: capBytes,
		perMinute: perMinute, now: now}, nil
}

func (l *logFile) close() error { return l.f.Close() }

// allow takes a line when fewer than perMinute were kept in the minute before it
func (l *logFile) allow() bool {
	t := l.now()
	if len(l.kept) < l.perMinute {
		l.kept = append(l.kept, t)
		return true
	}
	if t.Sub(l.kept[l.head]) < time.Minute {
		return false
	}
	l.kept[l.head] = t
	l.head = (l.head + 1) % len(l.kept)
	return true
}

// keep appends line unless the minute's lines are spent, rotating first when it would pass the cap
func (l *logFile) keep(line []byte) error {
	if !l.allow() {
		return nil
	}
	if int64(len(line)) > l.capBytes/2 {
		line = append(line[:l.capBytes/2-1:l.capBytes/2-1], '\n')
	}
	if l.size+int64(len(line)) > l.capBytes {
		if err := l.rotate(); err != nil {
			return err
		}
	}
	n, err := l.f.Write(line)
	l.size += int64(n)
	return err
}

// rotate replaces the file with its newest lines up to half its cap, through a rename
func (l *logFile) rotate() error {
	tail := min(l.size, l.capBytes/2)
	start := l.size - tail
	b := make([]byte, tail+1)
	from := start - 1
	if start == 0 {
		b, from = b[1:], 0
	}
	if _, err := l.f.ReadAt(b, from); err != nil {
		return err
	}
	if start > 0 {
		// The tail starts on a line when the byte before it ends one, else after its first newline
		if b[0] == '\n' {
			b = b[1:]
		} else if i := bytes.IndexByte(b, '\n'); i >= 0 {
			b = b[i+1:]
		} else {
			b = nil
		}
	}
	tmp := filepath.Join(l.dir, l.name+".new")
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND|syscall.O_NOFOLLOW,
		0o640)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(l.dir, l.name)); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	_ = l.f.Close()
	l.f, l.size = f, int64(len(b))
	return nil
}

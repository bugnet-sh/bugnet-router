package templates

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Probe is what one fresh clone of a template shows, read by ProbeScript (spec 3.5, R14, R32)
type Probe struct {
	Tmp, Rand, Machine, Boot, Hostname, Hosts, HostKey string
}

// ProbeScript prints one key=value line each, /tmp first so nothing of the probe lands there
const ProbeScript = `set -e
printf 'tmp=%s %s\n' "$(stat -c %a /tmp)" "$(ls -A /tmp | wc -l | tr -d ' ')"
printf 'rand=%s\n' "$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
printf 'machine=%s\n' "$(cat /etc/machine-id)"
printf 'boot=%s\n' "$(cat /proc/sys/kernel/random/boot_id)"
printf 'hostname=%s\n' "$(cat /etc/hostname)"
printf 'hosts=%s\n' "$(grep -c '^127\.0\.1\.1[[:space:]][[:space:]]*bugnet$' /etc/hosts || true)"
k=/root/.bugnet-check-key
rm -f "$k" "$k.pub"
if command -v ssh-keygen >/dev/null 2>&1; then
	ssh-keygen -q -t ed25519 -N '' -f "$k" >/dev/null
	printf 'hostkey=%s\n' "$(cut -d' ' -f2 "$k.pub")"
	rm -f "$k" "$k.pub"
else
	printf 'hostkey=\n'
fi
`

// NoHostKey is the problem of a clone with no ssh-keygen, whose host keys go unchecked
const NoHostKey = "the clones have no ssh-keygen, so no host key was compared"

// ParseProbe reads ProbeScript's lines, each key once
func ParseProbe(out []byte) (Probe, error) {
	var p Probe
	fields := map[string]*string{"tmp": &p.Tmp, "rand": &p.Rand, "machine": &p.Machine,
		"boot": &p.Boot, "hostname": &p.Hostname, "hosts": &p.Hosts, "hostkey": &p.HostKey}
	seen := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimRight(string(out), "\n"), "\n") {
		k, v, ok := strings.Cut(line, "=")
		dst, known := fields[k]
		if !ok || !known || seen[k] {
			return Probe{}, fmt.Errorf("templates: the probe printed %q", line)
		}
		seen[k], *dst = true, v
	}
	if len(seen) != len(fields) {
		return Probe{}, fmt.Errorf("templates: the probe printed %d of %d lines", len(seen),
			len(fields))
	}
	return p, nil
}

// ImageProblems lists what one clone shows that the image must not, none for a good clone
func (p Probe) ImageProblems() []string {
	var out []string
	if p.Tmp != "1777 0" {
		out = append(out, fmt.Sprintf("/tmp reads %q, not mode 1777 and empty", p.Tmp))
	}
	if p.Hostname != "bugnet" {
		out = append(out, fmt.Sprintf("/etc/hostname reads %q, not bugnet", p.Hostname))
	}
	if p.Hosts == "" || p.Hosts == "0" {
		out = append(out, "/etc/hosts lacks the line 127.0.1.1 bugnet")
	}
	if len(p.Rand) != 64 {
		out = append(out, "/dev/urandom gave the wrong number of bytes")
	}
	return out
}

// Compare lists what two clones share that each must have of its own (MI 1, spec 3.5)
func Compare(a, b Probe) []string {
	var out []string
	for _, f := range []struct{ name, a, b string }{
		{"random bytes", a.Rand, b.Rand}, {"machine id", a.Machine, b.Machine},
		{"boot id", a.Boot, b.Boot}, {"host key", a.HostKey, b.HostKey},
	} {
		if f.a == "" && f.b == "" && f.name == "host key" {
			out = append(out, NoHostKey)
			continue
		}
		if f.a == "" || f.a == f.b {
			out = append(out, "two clones read the same "+f.name)
		}
	}
	return out
}

// Clones is what a check needs of the core, a fresh VM of a template, a command in it, its end
type Clones interface {
	Clone(ctx context.Context, version, size string) (id string, err error)
	Exec(ctx context.Context, id string, argv []string) ([]byte, error)
	End(ctx context.Context, id string) error
}

// Check clones a template twice, probes both and lists the problems, every clone ended after
func Check(ctx context.Context, c Clones, version, size string) (_ []string, err error) {
	var probes []Probe
	for range 2 {
		id, err := c.Clone(ctx, version, size)
		if err != nil {
			return nil, err
		}
		out, xerr := c.Exec(ctx, id, []string{"sh", "-c", ProbeScript})
		err = errors.Join(xerr, c.End(context.WithoutCancel(ctx), id))
		if err != nil {
			return nil, err
		}
		p, err := ParseProbe(out)
		if err != nil {
			return nil, err
		}
		probes = append(probes, p)
	}
	var out []string
	for i, p := range probes {
		for _, line := range p.ImageProblems() {
			out = append(out, fmt.Sprintf("clone %d: %s", i+1, line))
		}
	}
	return append(out, Compare(probes[0], probes[1])...), nil
}

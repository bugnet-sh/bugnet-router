package ctl

import (
	"errors"
	"fmt"
	"net/netip"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// Kind is what a value must be
type Kind int

// The kinds of values a command takes
const (
	// KindVMID is vm- and 20 hex
	KindVMID Kind = iota + 1
	// KindTime is an RFC 3339 time
	KindTime
	// KindTimeOrClear is an RFC 3339 time or the word clear
	KindTimeOrClear
	// KindIPv4 is an IPv4 address
	KindIPv4
	// KindDuration is 1 minute to 24 hours, such as 2h
	KindDuration
	// KindPort is 1 to 65535
	KindPort
	// KindDigest is the sha256 prefix with its colon and 64 hex
	KindDigest
	// KindSHA256 is 64 lowercase hex
	KindSHA256
	// KindImageVersion is an image version such as 2026.12.1
	KindImageVersion
	// KindFCVersion is a Firecracker version such as 1.18.1
	KindFCVersion
	// KindSize is a size name such as 2x2
	KindSize
	// KindText is printable text of at most 200 bytes
	KindText
	// KindPath is a clean absolute path
	KindPath
	// KindDevice is a clean absolute path under /dev
	KindDevice
)

// Param is one value a command takes, by its name
type Param struct {
	Name     string
	Kind     Kind
	Optional bool
}

// Command is one bugnet-hostctl command
type Command struct {
	// Name is its words, such as template build
	Name string
	// Args are its positional values in order
	Args []Param
	// Flags are its --name values
	Flags []Param
	// Argv takes a command line after --
	Argv bool
	// Local runs in bugnet-hostctl itself with no core
	Local bool
}

// Parsed is a command's values after their checks
type Parsed struct {
	Args  []string
	Flags map[string]string
	Argv  []string
}

func arg(name string, k Kind) Param { return Param{Name: name, Kind: k} }

func opt(name string, k Kind) Param { return Param{Name: name, Kind: k, Optional: true} }

// Commands is every bugnet-hostctl command
var Commands = []Command{
	{Name: "status"},
	{Name: "cordon", Flags: []Param{opt("reason", KindText)}},
	{Name: "uncordon"},
	{Name: "drain-by", Args: []Param{arg("when", KindTimeOrClear)}},
	{Name: "destroy", Args: []Param{arg("id", KindVMID)}},
	{Name: "pool init", Local: true,
		Flags: []Param{arg("meta", KindDevice), arg("data", KindDevice)}},
	// image pull takes what the build record says of the version's self base (spec 4.2)
	{Name: "image pull", Args: []Param{arg("digest", KindDigest)},
		Flags: []Param{arg("version", KindImageVersion), arg("base-sha256", KindSHA256),
			arg("kernel-sha256", KindSHA256)}},
	{Name: "template build",
		Flags: []Param{arg("version", KindImageVersion), opt("size", KindSize)}},
	// template check clones each template twice and compares them (spec 4.4 step 3)
	{Name: "template check",
		Flags: []Param{arg("version", KindImageVersion), opt("size", KindSize)}},
	{Name: "template retire", Args: []Param{arg("version", KindImageVersion)}},
	{Name: "template list"},
	{Name: "allow", Args: []Param{arg("ip", KindIPv4)}, Flags: []Param{arg("for", KindDuration)}},
	{Name: "certs"},
	{Name: "certs put", Args: []Param{arg("chain", KindPath), arg("key", KindPath)}},
	{Name: "lab create", Flags: []Param{arg("size", KindSize), opt("version", KindImageVersion)}},
	{Name: "lab exec", Args: []Param{arg("id", KindVMID)}, Argv: true},
	{Name: "lab destroy", Args: []Param{arg("id", KindVMID)}},
	{Name: "whois", Args: []Param{arg("port", KindPort), arg("at", KindTime)}},
	{Name: "window now"},
	// window run is the window timer's, acting only at the announced window with a fix pending
	{Name: "window run"},
	// fc-security writes its mark itself, which the core reads each sweep
	{Name: "fc-security", Args: []Param{arg("version", KindFCVersion)}, Local: true},
	// fc-watch reads Firecracker's release feed into fc-release.json, the weekly timer's
	{Name: "fc-watch", Local: true},
	// ping asks the core for its problem lines, which bugnet-hostctl sends to the heartbeat
	{Name: "ping"},
}

// Find names a command by its words
func Find(name string) (Command, bool) {
	i := slices.IndexFunc(Commands, func(c Command) bool { return c.Name == name })
	if i < 0 {
		return Command{}, false
	}
	return Commands[i], true
}

// Lookup finds the command whose words lead argv, two words before one, and the rest of argv
func Lookup(argv []string) (Command, []string, bool) {
	for n := min(2, len(argv)); n >= 1; n-- {
		if c, ok := Find(strings.Join(argv[:n], " ")); ok {
			return c, argv[n:], true
		}
	}
	return Command{}, nil, false
}

// Usage is the command's synopsis, such as template build --version V [--size S]
func (c Command) Usage() string {
	parts := []string{c.Name}
	for _, a := range c.Args {
		parts = append(parts, "<"+a.Name+">")
	}
	for _, f := range c.Flags {
		s := "--" + f.Name + " " + strings.ToUpper(f.Name[:1])
		if f.Optional {
			s = "[" + s + "]"
		}
		parts = append(parts, s)
	}
	if c.Argv {
		parts = append(parts, "-- argv")
	}
	return strings.Join(parts, " ")
}

// Parse checks args against the command, positional values, flags once each, then -- argv
func (c Command) Parse(args []string) (Parsed, error) {
	p := Parsed{Flags: map[string]string{}}
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--" && c.Argv:
			p.Argv = args[i+1:]
			if len(p.Argv) == 0 {
				return Parsed{}, errors.New("-- needs a command line after it")
			}
			i = len(args)
		case strings.HasPrefix(a, "--"):
			name, value, hasValue := strings.Cut(a[2:], "=")
			f, ok := c.flag(name)
			if !ok {
				return Parsed{}, fmt.Errorf("no flag --%s", name)
			}
			if _, dup := p.Flags[name]; dup {
				return Parsed{}, fmt.Errorf("--%s is given twice", name)
			}
			if !hasValue {
				if i+1 >= len(args) {
					return Parsed{}, fmt.Errorf("--%s needs a value", name)
				}
				i++
				value = args[i]
			}
			if err := check(f, value); err != nil {
				return Parsed{}, err
			}
			p.Flags[name] = value
		default:
			if len(p.Args) == len(c.Args) {
				return Parsed{}, fmt.Errorf("%q is one value too many", a)
			}
			if err := check(c.Args[len(p.Args)], a); err != nil {
				return Parsed{}, err
			}
			p.Args = append(p.Args, a)
		}
	}
	if len(p.Args) < len(c.Args) {
		return Parsed{}, fmt.Errorf("<%s> is missing", c.Args[len(p.Args)].Name)
	}
	for _, f := range c.Flags {
		if _, ok := p.Flags[f.Name]; !ok && !f.Optional {
			return Parsed{}, fmt.Errorf("--%s is missing", f.Name)
		}
	}
	if c.Argv && len(p.Argv) == 0 {
		return Parsed{}, errors.New("-- and a command line are missing")
	}
	return p, nil
}

func (c Command) flag(name string) (Param, bool) {
	i := slices.IndexFunc(c.Flags, func(f Param) bool { return f.Name == name })
	if i < 0 {
		return Param{}, false
	}
	return c.Flags[i], true
}

var (
	digestRE    = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	sha256RE    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	fcVersionRE = regexp.MustCompile(`^v?[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}$`)
	sizeRE      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
)

// maxText bounds a text value, maxPath a path
const maxText, maxPath = 200, 4096

// check refuses a value that is not of its kind, naming the value's name
func check(p Param, v string) error {
	ok := false
	switch p.Kind {
	case KindVMID:
		ok = records.ValidID(v)
	case KindTime:
		_, err := time.Parse(time.RFC3339, v)
		ok = err == nil
	case KindTimeOrClear:
		_, err := time.Parse(time.RFC3339, v)
		ok = err == nil || v == "clear"
	case KindIPv4:
		a, err := netip.ParseAddr(v)
		ok = err == nil && a.Is4() && !a.IsUnspecified()
	case KindDuration:
		d, err := time.ParseDuration(v)
		ok = err == nil && d >= time.Minute && d <= 24*time.Hour
	case KindPort:
		n, err := strconv.Atoi(v)
		ok = err == nil && n >= 1 && n <= 65535
	case KindDigest:
		ok = digestRE.MatchString(v)
	case KindSHA256:
		ok = sha256RE.MatchString(v)
	case KindImageVersion:
		ok = records.ValidImageVersion(v)
	case KindFCVersion:
		ok = fcVersionRE.MatchString(v)
	case KindSize:
		ok = sizeRE.MatchString(v)
	case KindText:
		ok = v != "" && len(v) <= maxText && printable(v)
	case KindPath:
		ok = cleanAbs(v)
	case KindDevice:
		ok = cleanAbs(v) && strings.HasPrefix(v, "/dev/")
	}
	if !ok {
		return fmt.Errorf("%s %q is not %s", p.Name, v, kindNames[p.Kind])
	}
	return nil
}

func cleanAbs(v string) bool {
	return len(v) <= maxPath && filepath.IsAbs(v) && filepath.Clean(v) == v && printable(v)
}

func printable(v string) bool {
	if !utf8.ValidString(v) {
		return false
	}
	for _, r := range v {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}

var kindNames = map[Kind]string{
	KindVMID:         "a VM id, vm- and 20 hex",
	KindTime:         "an RFC 3339 time such as 2026-12-08T04:00:00Z",
	KindTimeOrClear:  "an RFC 3339 time or clear",
	KindIPv4:         "an IPv4 address",
	KindDuration:     "a duration from 1m to 24h",
	KindPort:         "a port from 1 to 65535",
	KindDigest:       "sha256: and 64 hex",
	KindSHA256:       "64 lowercase hex",
	KindImageVersion: "an image version such as 2026.12.1",
	KindFCVersion:    "a Firecracker version such as 1.18.1",
	KindSize:         "a size name such as 2x2",
	KindText:         "printable text of at most 200 bytes",
	KindPath:         "a clean absolute path",
	KindDevice:       "a clean absolute path under /dev",
}

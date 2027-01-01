// Package cli is pill-signal's command line.
package cli

import (
	"strings"
	"time"

	"github.com/pill-tech/pill-signal/internal/fault"
)

type flagKind int

const (
	boolean flagKind = iota
	value
)

// flags is every flag there is. A flag is of one kind wherever it stands, so
// the words after it are read one way whatever the command turns out to be.
var flags = map[string]flagKind{
	"json": boolean, "store": value, "read-only": boolean, "quiet": boolean, "verbose": boolean,
	"help": boolean, "version": boolean, "lock-wait": value, "timeout": value,
	"qr-format": value, "device-name": value, "idle-exit": value, "link-timeout": value,
	"follow": boolean, "limit": value, "asc": boolean, "after": value, "before": value, "chat": value,
	"message": value, "output": value, "index": value, "force": boolean,
	"to": value, "reply-to": value, "file": value, "caption": value, "target": value, "emoji": value, "remove": boolean,
}

// global flags go with every command.
var global = map[string]bool{
	"json": true, "store": true, "read-only": true, "quiet": true, "verbose": true, "help": true, "version": true, "lock-wait": true,
}

type parsed struct {
	set   map[string]string
	words []string
}

// parse reads the command line: --flag value, --flag=value, words, and after
// -- words alone. A flag given twice is refused: which of the two counts is
// never left to guess.
func parse(argv []string) (*parsed, error) {
	p := &parsed{set: map[string]string{}}
	for i := 0; i < len(argv); i++ {
		arg := argv[i]
		switch {
		case arg == "--":
			p.words = append(p.words, argv[i+1:]...)
			return p, nil
		case arg == "-h":
			p.set["help"] = "true"
		case strings.HasPrefix(arg, "--"):
			name, val, has := strings.Cut(arg[2:], "=")
			kind, known := flags[name]
			if !known {
				return nil, fault.New(fault.Usage, "unknown flag --%s", name)
			}
			if _, twice := p.set[name]; twice {
				return nil, fault.New(fault.Usage, "--%s is given twice", name)
			}
			if kind == value && !has {
				if i++; i >= len(argv) {
					return nil, fault.New(fault.Usage, "--%s needs a value", name)
				}
				val = argv[i]
			} else if kind == boolean && !has {
				val = "true"
			}
			if kind == boolean {
				on, ok := truth(val)
				if !ok {
					return nil, fault.New(fault.Usage, "--%s is true or false", name)
				}
				val = "false"
				if on {
					val = "true"
				}
			}
			p.set[name] = val
		case strings.HasPrefix(arg, "-") && len(arg) > 1:
			return nil, fault.New(fault.Usage, "unknown flag %s (put -- before words that start with a dash)", arg)
		default:
			p.words = append(p.words, arg)
		}
	}
	return p, nil
}

// wantsJSON says whether a command line asks for JSON, also one parse refuses:
// whoever asked reads the refusal too. It reads flags as parse does, so a
// --json that is another flag's value or comes after -- asks for nothing.
func wantsJSON(argv []string) bool {
	for i := 0; i < len(argv) && argv[i] != "--"; i++ {
		flag, isFlag := strings.CutPrefix(argv[i], "--")
		if !isFlag {
			continue
		}
		name, val, has := strings.Cut(flag, "=")
		if name == "json" {
			if on, _ := truth(val); on || !has {
				return true
			}
		} else if flags[name] == value && !has {
			i++
		}
	}
	return false
}

func truth(v string) (on, ok bool) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off", "":
		return false, true
	}
	return false, false
}

// readOnly says whether this run may only read. The environment and the flag
// each turn it on and neither turns the other off. A value of the
// environment's that is not clearly "off" is on.
func readOnly(p *parsed, env string) bool {
	on, ok := truth(env)
	return on || !ok || p.is("read-only")
}

func (p *parsed) is(name string) bool { return p.set[name] == "true" }

func (p *parsed) has(name string) bool {
	_, ok := p.set[name]
	return ok
}

func (p *parsed) need(name string) (string, error) {
	if v := p.set[name]; v != "" {
		return v, nil
	}
	return "", fault.New(fault.Usage, "--%s is needed", name)
}

func (p *parsed) duration(name string, def, least, most time.Duration) (time.Duration, error) {
	raw, ok := p.set[name]
	if !ok {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < least || d > most {
		return 0, fault.New(fault.Usage, "--%s must be a time from %s to %s, such as 30s", name, least, most)
	}
	return d, nil
}

func (p *parsed) number(name string, def, least, most int64) (int64, error) {
	raw, ok := p.set[name]
	if !ok {
		return def, nil
	}
	n, err := parseInt(raw)
	if err != nil || n < least || n > most {
		return 0, fault.New(fault.Usage, "--%s must be a number from %d to %d", name, least, most)
	}
	return n, nil
}

// moment reads an RFC 3339 time as Unix milliseconds, 0 when not given.
func (p *parsed) moment(name string) (int64, error) {
	raw, ok := p.set[name]
	if !ok {
		return 0, nil
	}
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw))
	if err != nil || t.UnixMilli() <= 0 {
		return 0, fault.New(fault.Usage, "--%s must be an RFC 3339 time, such as 2026-01-31T09:30:00Z", name)
	}
	return t.UnixMilli(), nil
}

package cli

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	p, err := parse([]string{"--store", "/s", "messages", "--limit=5", "search", "--chat", "--json", "--", "-1", "--limit"})
	check(t, err)
	if p.set["store"] != "/s" || p.set["limit"] != "5" || p.set["chat"] != "--json" || p.is("json") || strings.Join(p.words, " ") != "messages search -1 --limit" {
		t.Errorf("%+v", p)
	}
	for _, bad := range []string{"--nope", "-x", "--store a --store b", "--store=a --store b", "--limit", "--json=maybe", "--json --json=false"} {
		if p, err := parse(strings.Fields(bad)); err == nil {
			t.Errorf("%s gave %+v", bad, p)
		}
	}
}

// TestWhoeverAsksForJSONGetsIt also when the command line is refused, and no
// one else does.
func TestWhoeverAsksForJSONGetsIt(t *testing.T) {
	for line, want := range map[string]bool{
		"--nope --json": true, "--nope=x --json": true, "-x --json": true, "--json --json": true, "--json=1 --nope": true,
		"--json --json=false": true, "--limit 5 --json --limit 6": true, "--limit=5 --nope --json": true, "send --json -- x": true,
		"--nope": false, "--json=false --nope": false, "--json=maybe": false, "--message --json --nope": false,
		"--nope -- --json": false, "-x -- --json": false, "--message -- --nope": false, "--message -- --json --nope": true, "json -x": false,
	} {
		argv := strings.Fields(line)
		if got := wantsJSON(argv); got != want {
			t.Errorf("%s: %v", line, got)
		}
		if p, err := parse(argv); err == nil && p.is("json") != want {
			t.Errorf("%s: parse has it as %v", line, p.is("json"))
		}
	}
	b := &box{t: t, dir: filepath.Join(t.TempDir(), "none")}
	for _, args := range [][]string{
		{"send", "text", "--nope", "--message", "--json"}, {"chats", "list", "--nope", "--", "--json"}, {"chats", "list", "--", "--json"},
	} {
		if out, errs, code := b.run(args...); code != 2 || out != "" || !strings.HasPrefix(errs, "pill-signal: ") {
			t.Errorf("%v: exit %d, %q, %q", args, code, out, errs)
		}
	}
	b.fails("USAGE", 2, "chats", "list", "--nope")
	if out, _, code := b.run("chats", "list", "--nope", "--json"); code != 2 || !strings.Contains(out, `"code":"USAGE"`) {
		t.Errorf("exit %d, %q", code, out)
	}
}

func TestReadOnlyFailsSafe(t *testing.T) {
	for env, want := range map[string]bool{"": false, "0": false, "false": false, "Off": false, " no ": false, "1": true, "TRUE": true, "2": true, "enabled": true} {
		if got := readOnly(&parsed{set: map[string]string{"read-only": "false"}}, env); got != want {
			t.Errorf("%q: %v", env, got)
		}
	}
	if !readOnly(&parsed{set: map[string]string{"read-only": "true"}}, "0") {
		t.Error("the environment turned the flag off")
	}
}

func TestNumbersAndTimes(t *testing.T) {
	p := &parsed{set: map[string]string{"limit": "5000", "after": "yesterday", "before": "2026-12-31T10:00:00.5+02:00", "timeout": "1h"}}
	if _, err := p.number("limit", 50, 1, 1000); err == nil {
		t.Error("took a limit over the most")
	}
	if _, err := p.moment("after"); err == nil {
		t.Error("took a word for a time")
	}
	if at, err := p.moment("before"); err != nil || at != 1798704000500 {
		t.Errorf("%d %v", at, err)
	}
	if _, err := p.duration("timeout", 1, 1, 1000); err == nil {
		t.Error("took a time over the most")
	}
}

func TestPrintableDropsEscapes(t *testing.T) {
	if got := printable("a\x1b[2Jb\u009bc\r\nd\te"); got != "a[2Jbc\nd\te" {
		t.Errorf("%q", got)
	}
}

func TestUsage(t *testing.T) {
	b := &box{t: t, dir: filepath.Join(t.TempDir(), "none")}
	out, _, code := b.run("--help")
	if code != 0 || !strings.Contains(out, "pill-signal send text") {
		t.Errorf("exit %d\n%s", code, out)
	}
	out, _, code = b.run("react", "--help")
	if code != 0 || !strings.Contains(out, "--emoji") || strings.Contains(out, "send text") {
		t.Errorf("exit %d\n%s", code, out)
	}
	if out, _, code = b.run("--version"); code != 0 || out != "0.0.0-test\n" {
		t.Errorf("%q %d", out, code)
	}
	b.fails("USAGE", 2, "send")
	b.fails("USAGE", 2, "chats", "list", "extra")
	b.fails("USAGE", 2, "chats", "list", "--emoji", "x")
	b.fails("USAGE", 2, "messages", "search")
	b.fails("NOT_LINKED", 4, "chats", "list")
	b.ok(nil, "auth", "status")
}

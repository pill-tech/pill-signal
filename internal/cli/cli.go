package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/signal"
	"github.com/pill-tech/pill-signal/internal/store"
)

// ReadOnlyEnv turns on the hard read-only mode.
const ReadOnlyEnv = "SIGNAL_READONLY"

type command struct {
	path  string
	args  string
	help  string
	flags []string
	// words is how many words follow the command, at least and at most.
	least, most int
	// reads: allowed in read-only mode. Anything not marked is refused there,
	// so a command added later is until someone decides otherwise.
	reads bool
	run   func(*app) error
}

var commands []*command

func init() {
	commands = []*command{
		{path: "auth", args: "[--device-name <name>] [--qr-format text] [--idle-exit 5s] [--link-timeout 10m]",
			help: "Link this store to a Signal account and bring its history over", flags: []string{"qr-format", "device-name", "idle-exit", "link-timeout"}, run: (*app).auth},
		{path: "auth status", help: "Say which account is linked", reads: true, run: (*app).authStatus},
		{path: "auth logout", help: "Take this device off the account and forget its keys", run: (*app).authLogout},
		{path: "sync", args: "[--follow] [--idle-exit 5s]", help: "Bring the store up to date, and with --follow keep it so", flags: []string{"follow", "idle-exit"}, run: (*app).sync},
		{path: "chats list", args: "[--limit N]", help: "List chats, the latest first", flags: []string{"limit"}, reads: true, run: (*app).chats},
		{path: "messages list", args: "[--chat <id>] [--asc] [--after <time>] [--before <time>] [--limit N]", help: "List messages",
			flags: []string{"chat", "asc", "after", "before", "limit"}, reads: true, run: (*app).messages},
		{path: "messages search", args: "\"<words>\" [--chat <id>] [--limit N]", help: "Find messages by their words",
			flags: []string{"chat", "limit"}, least: 1, most: 1, reads: true, run: (*app).search},
		{path: "contacts list", help: "List contacts", reads: true, run: (*app).contacts},
		{path: "contacts resolve", args: "<aci|phone|username> …", help: "Find a contact by any identity", least: 1, most: 64, reads: true, run: (*app).resolve},
		{path: "groups list", help: "List groups and their members", reads: true, run: (*app).groups},
		{path: "media download", args: "--message <id> --output </path> [--index N] [--force]", help: "Save a message's file",
			flags: []string{"message", "output", "index", "force"}, reads: true, run: (*app).media},
		{path: "send text", args: "--to <id> --message <text> [--reply-to <timestamp>]", help: "Send a message",
			flags: []string{"to", "message", "reply-to", "timeout"}, run: (*app).sendText},
		{path: "send file", args: "--to <id> --file </path> [--caption <text>]", help: "Send a file",
			flags: []string{"to", "file", "caption", "reply-to", "timeout"}, run: (*app).sendFile},
		{path: "react", args: "--to <chat> --target <timestamp> --emoji <emoji> [--remove]", help: "React to a message",
			flags: []string{"to", "target", "emoji", "remove", "timeout"}, run: (*app).react},
		{path: "edit", args: "--to <chat> --target <timestamp> --message <text>", help: "Edit your own message",
			flags: []string{"to", "target", "message", "timeout"}, run: (*app).edit},
		{path: "delete", args: "--to <chat> --target <timestamp>", help: "Delete your own message for everyone",
			flags: []string{"to", "target", "timeout"}, run: (*app).delete},
	}
}

type app struct {
	*parsed
	ctx     context.Context
	version string
	out     io.Writer
	errs    io.Writer
	dir     string
	log     zerolog.Logger
	cmd     *command
	// words the command was given, its own left out.
	rest []string
	// reading: this run may only read.
	reading bool
}

// Run runs one command and returns the process's exit status.
func Run(ctx context.Context, version string, argv []string, getenv func(string) string, out, errs io.Writer) int {
	a := &app{parsed: &parsed{set: map[string]string{}}, ctx: ctx, version: version, out: out, errs: errs}
	err := a.dispatch(argv, getenv)
	if err == nil {
		return 0
	}
	f := a.fault(err)
	if a.cmd != nil && a.cmd.path == "auth" {
		_, _ = fmt.Fprintf(errs, "PILL_SIGNAL_ERROR=%s\n", f.Code)
	}
	if a.is("json") || slices.Contains(argv, "--json") {
		_ = a.write(map[string]any{"success": false, "data": nil, "error": f.Msg, "code": f.Code})
	}
	_, _ = fmt.Fprintf(errs, "pill-signal: %s\n", printable(f.Msg))
	return f.Exit()
}

func (a *app) fault(err error) *fault.Fault {
	var f *fault.Fault
	switch {
	case errors.As(err, &f):
	case errors.Is(err, store.ErrNoStore):
		return fault.New(fault.NotLinked, "%v", err)
	case errors.Is(err, store.ErrLocked), store.IsBusy(err):
		return fault.New(fault.Locked, "%v", store.ErrLocked)
	case errors.Is(err, store.ErrNotFound):
		return fault.New(fault.NotFound, "%v", err)
	case a.ctx.Err() != nil:
		return fault.New(fault.Timeout, "stopped before it was done")
	}
	return fault.Of(err)
}

func (a *app) dispatch(argv []string, getenv func(string) string) error {
	p, err := parse(argv)
	if err != nil {
		return err
	}
	a.parsed = p
	if a.is("version") {
		_, err = fmt.Fprintln(a.out, a.version)
		return err
	}
	for _, c := range commands {
		path := strings.Fields(c.path)
		if len(a.words) >= len(path) && slices.Equal(a.words[:len(path)], path) && (a.cmd == nil || len(c.path) > len(a.cmd.path)) {
			a.cmd, a.rest = c, a.words[len(path):]
		}
	}
	if a.is("help") || len(argv) == 0 {
		return a.usage()
	}
	if a.cmd == nil {
		return fault.New(fault.Usage, "unknown command %q: see pill-signal --help", strings.Join(a.words, " "))
	}
	// Before a flag is looked at, a file opened or a connection made.
	if a.reading = readOnly(p, getenv(ReadOnlyEnv)); a.reading && !a.cmd.reads {
		return fault.New(fault.ReadOnly, "%s is refused: this run is read-only", a.cmd.path)
	}
	for name := range a.set {
		if !global[name] && !slices.Contains(a.cmd.flags, name) {
			return fault.New(fault.Usage, "%s takes no --%s", a.cmd.path, name)
		}
	}
	if len(a.rest) < a.cmd.least {
		return fault.New(fault.Usage, "%s needs more: pill-signal %s %s", a.cmd.path, a.cmd.path, a.cmd.args)
	} else if len(a.rest) > a.cmd.most {
		return fault.New(fault.Usage, "%s does not take %q", a.cmd.path, a.rest[a.cmd.most])
	}
	if a.dir, err = a.storeDir(); err != nil {
		return err
	}
	a.setLog()
	signal.SetVersion(a.version)
	return a.cmd.run(a)
}

func (a *app) storeDir() (string, error) {
	if !a.has("store") {
		return store.DefaultDir()
	}
	dir, err := a.need("store")
	if err != nil {
		return "", err
	}
	return filepath.Abs(dir)
}

// setLog sends the log to stderr. It never goes below info: signalmeow logs
// messages whole at trace, and parts of them at debug.
func (a *app) setLog() {
	level := zerolog.ErrorLevel
	if a.is("verbose") && !a.is("quiet") {
		level = zerolog.InfoLevel
	}
	zerolog.SetGlobalLevel(level)
	a.log = zerolog.New(a.errs).Level(level).With().Timestamp().Logger()
	signalmeow.SetLogger(a.log)
}

func (a *app) usage() error {
	var b strings.Builder
	b.WriteString("pill-signal reads and sends Signal messages as a linked device of your own account.\n\n")
	for _, c := range commands {
		if a.cmd == nil || a.cmd == c {
			fmt.Fprintf(&b, "  pill-signal %s\n      %s\n", strings.TrimSpace(c.path+" "+c.args), c.help)
		}
	}
	b.WriteString(`
Every command also takes:
  --store <dir>       the linked account's folder
  --json              print JSON
  --read-only         refuse everything that writes (also SIGNAL_READONLY=1)
  --lock-wait <time>  how long to wait for another pill-signal (default 10s)
  --verbose           log what it does to stderr; --quiet wins over it
  --version, --help

A chat <id> is an ACI, a phone number, an @username or a group id.
A <timestamp> is a message's "timestamp" as messages list --json prints it.
`)
	_, err := io.WriteString(a.out, b.String())
	return err
}

func (a *app) write(v any) error {
	enc := json.NewEncoder(a.out)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

// print answers with data as JSON, or the lines text writes.
func (a *app) print(data any, text func(line func(format string, args ...any))) error {
	if a.is("json") {
		return a.write(map[string]any{"success": true, "data": data})
	}
	var err error
	text(func(format string, args ...any) {
		if err == nil {
			_, err = fmt.Fprintln(a.out, printable(fmt.Sprintf(format, args...)))
		}
	})
	return err
}

// printable drops what a terminal would act on: messages are other people's
// words, and an escape sequence in one could rewrite the screen.
func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
}

func (a *app) lockWait() (time.Duration, error) {
	return a.duration("lock-wait", 10*time.Second, 0, 10*time.Minute)
}

func (a *app) lock() (*store.Lock, error) {
	wait, err := a.lockWait()
	if err != nil {
		return nil, err
	}
	return store.WaitLock(a.ctx, a.dir, wait)
}

// inStore says whether a path leads into the store's folder, or to one of its
// files under another name. Folders are compared as the system knows them and
// never by how their paths are spelled: the same one can be reached through a
// link, in other letter case on macOS, or below /System/Volumes/Data.
func (a *app) inStore(path string) bool {
	home, err := os.Stat(a.dir)
	if err != nil {
		return false
	}
	// Split by hand: Dir would drop "link/.." as if link were no link.
	dir, name := filepath.Split(path)
	starts := []string{dir, path}
	for i, p := range starts {
		if real, err := filepath.EvalSymlinks(p); err == nil {
			starts[i] = real
		}
	}
	starts = append(starts, filepath.Join(starts[0], name))
	for _, p := range starts {
		for {
			if info, err := os.Stat(p); err == nil && os.SameFile(info, home) {
				return true
			}
			up := filepath.Dir(p)
			if up == p {
				break
			}
			p = up
		}
	}
	// A hard link is in no folder of the store's, and still its file.
	file, err := os.Stat(path)
	if err != nil {
		return false
	}
	entries, _ := os.ReadDir(a.dir)
	for _, e := range entries {
		if info, err := e.Info(); err == nil && os.SameFile(info, file) {
			return true
		}
	}
	return false
}

// exists says whether there is a store at all, so asking about one makes none.
func (a *app) exists() bool {
	_, err := os.Stat(filepath.Join(a.dir, "signal.db"))
	return err == nil
}

func parseInt(s string) (int64, error) { return strconv.ParseInt(strings.TrimSpace(s), 10, 64) }

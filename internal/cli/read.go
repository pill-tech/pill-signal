package cli

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/pill-tech/pill-signal/internal/fault"
	"github.com/pill-tech/pill-signal/internal/signal"
	"github.com/pill-tech/pill-signal/internal/store"
)

func (a *app) reader(fn func(*store.Store) error) error {
	st, err := store.OpenReader(a.ctx, a.dir)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	return fn(st)
}

func (a *app) limit() (int, error) {
	n, err := a.number("limit", 50, 1, 1000)
	return int(n), err
}

func (a *app) chat(st *store.Store) (*store.Chat, error) {
	if !a.has("chat") {
		return nil, nil
	}
	in, err := a.need("chat")
	if err != nil {
		return nil, err
	}
	return resolveChat(a, st, in)
}

func resolveChat(a *app, st *store.Store, in string) (*store.Chat, error) {
	if kind, _ := store.ParseIdent(in); kind == store.IdentUnknown {
		return nil, fault.New(fault.Usage, "%q is not an ACI, phone number, @username or group id", in)
	}
	return st.ResolveChat(a.ctx, in)
}

func (a *app) chats() error {
	limit, err := a.limit()
	if err != nil {
		return err
	}
	return a.reader(func(st *store.Store) error {
		chats, err := st.Chats(a.ctx, limit)
		if err != nil {
			return err
		}
		return a.print(map[string]any{"chats": chats}, func(line func(string, ...any)) {
			for _, c := range chats {
				line("%s  %s  %s", c.LastAt, c.ID, c.Name)
			}
		})
	})
}

func (a *app) messages() error {
	opt := store.ListOptions{Asc: a.is("asc")}
	var err error
	if opt.Limit, err = a.limit(); err != nil {
		return err
	}
	if opt.After, err = a.moment("after"); err != nil {
		return err
	}
	if opt.Before, err = a.moment("before"); err != nil {
		return err
	}
	return a.reader(func(st *store.Store) error {
		if opt.Chat, err = a.chat(st); err != nil {
			return err
		}
		page, err := st.List(a.ctx, opt)
		if err != nil {
			return err
		}
		return a.print(page, func(line func(string, ...any)) { printMessages(line, page.Messages) })
	})
}

func printMessages(line func(string, ...any), msgs []*store.Message) {
	for _, m := range msgs {
		who := m.SenderName
		if m.IsFromMe {
			who = "me"
		} else if who == "" {
			who = m.Sender
		}
		text := ""
		if m.Text != nil {
			text = *m.Text
		}
		if m.MediaType != "" {
			text = strings.TrimSpace(fmt.Sprintf("[%s] %s", m.MediaType, text))
		}
		where := m.ChatName
		if where == "" {
			where = m.ChatID
		}
		line("%s  %d  %s / %s: %s", m.CreatedAt, m.Timestamp, where, who, text)
	}
}

func (a *app) search() error {
	limit, err := a.limit()
	if err != nil {
		return err
	}
	if strings.TrimSpace(a.rest[0]) == "" {
		return fault.New(fault.Usage, "nothing to search for")
	}
	return a.reader(func(st *store.Store) error {
		chat, err := a.chat(st)
		if err != nil {
			return err
		}
		msgs, err := st.Search(a.ctx, a.rest[0], chat, limit)
		if err != nil {
			return err
		}
		return a.print(map[string]any{"messages": msgs}, func(line func(string, ...any)) { printMessages(line, msgs) })
	})
}

func (a *app) contacts() error {
	return a.reader(func(st *store.Store) error {
		contacts, err := st.Contacts(a.ctx)
		if err != nil {
			return err
		}
		return a.print(map[string]any{"contacts": contacts}, func(line func(string, ...any)) {
			for _, c := range contacts {
				line("%s  %s  %s  %s", c.ID(), c.Name, c.Phone, c.Username)
			}
		})
	})
}

type resolved struct {
	Input    string `json:"input"`
	Resolved bool   `json:"resolved"`
	*store.Contact
}

func (a *app) resolve() error {
	for _, in := range a.rest {
		switch kind, _ := store.ParseIdent(in); kind {
		case store.IdentUnknown, store.IdentGroup:
			return fault.New(fault.Usage, "%q is not an ACI, phone number or @username", in)
		}
	}
	return a.reader(func(st *store.Store) error {
		out := []resolved{}
		for _, in := range a.rest {
			c, err := st.ResolveContact(a.ctx, in)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return err
			}
			out = append(out, resolved{Input: in, Resolved: c != nil, Contact: c})
		}
		return a.print(out, func(line func(string, ...any)) {
			for _, r := range out {
				if r.Resolved {
					line("%s  %s  %s  %s  %s", r.Input, r.ID(), r.Name, r.Phone, r.Username)
				} else {
					line("%s  not found", r.Input)
				}
			}
		})
	})
}

func (a *app) groups() error {
	return a.reader(func(st *store.Store) error {
		groups, err := st.Groups(a.ctx)
		if err != nil {
			return err
		}
		names := map[string]string{}
		contacts, err := st.Contacts(a.ctx)
		if err != nil {
			return err
		}
		for _, c := range contacts {
			names[c.ACI] = c.Name
		}
		for _, g := range groups {
			for i := range g.Members {
				g.Members[i].Name = names[g.Members[i].ACI]
			}
		}
		return a.print(map[string]any{"groups": groups}, func(line func(string, ...any)) {
			for _, g := range groups {
				line("%s  %s  %d members", g.ID, g.Title, len(g.Members))
			}
		})
	})
}

func (a *app) media() error {
	id, err := a.need("message")
	if err != nil {
		return err
	}
	out, err := a.need("output")
	if err != nil {
		return err
	} else if !filepath.IsAbs(out) || strings.HasSuffix(out, string(filepath.Separator)) {
		return fault.New(fault.Usage, "--output must be the file's whole path, from /")
	}
	index, err := a.number("index", 0, 0, 1000)
	if err != nil {
		return err
	}
	if a.inStore(out) {
		return fault.New(fault.Refused, "--output cannot be in the store's own folder")
	}
	force := a.is("force")
	if force && a.reading {
		return fault.New(fault.ReadOnly, "--force is refused: this run is read-only, so it replaces nothing")
	}
	if info, err := os.Lstat(out); err == nil && (!force || info.IsDir()) {
		return fault.New(fault.Refused, "%s is already there", out)
	}
	return a.reader(func(st *store.Store) error {
		if !a.has("index") {
			// A long text's own file is numbered too, and is no file to save.
			if index, err = firstFile(a, st, id); err != nil {
				return err
			}
		}
		att, err := st.Media(a.ctx, id, int(index))
		if errors.Is(err, store.ErrNotFound) {
			return fault.New(fault.NotFound, "that message has no such file")
		} else if err != nil {
			return err
		}
		if err = a.save(st, att, out, force); err != nil {
			return err
		}
		return a.print(map[string]any{"path": out, "content_type": att.ContentType, "file_name": att.FileName, "size": att.Size}, func(line func(string, ...any)) {
			line("%s", out)
		})
	})
}

func firstFile(a *app, st *store.Store, id string) (int64, error) {
	index, err := st.FirstMedia(a.ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return 0, fault.New(fault.NotFound, "that message has no file")
	}
	return int64(index), err
}

// save writes the file beside where it goes and moves it there whole: from
// the cache, or from Signal's servers, which needs no sign-in.
func (a *app) save(st *store.Store, att *store.Attachment, out string, force bool) error {
	tmp, err := os.CreateTemp(filepath.Dir(out), ".pill-signal-*")
	if err != nil {
		return fault.New(fault.Usage, "cannot write there: %v", err)
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	blob, err := st.OpenBlob(att)
	if err == nil {
		_, err = io.Copy(tmp, blob)
		_ = blob.Close()
	} else if errors.Is(err, os.ErrNotExist) {
		err = signal.Download(a.log.WithContext(a.ctx), att, tmp)
		if signal.Unavailable(err) {
			return fault.New(fault.NotFound, "the file is no longer on Signal's servers")
		} else if err != nil {
			return fault.New(fault.Network, "failed to fetch the file: %v", err)
		}
	}
	if err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if force {
		return os.Rename(tmp.Name(), out)
	}
	// A link fails if something took the name meanwhile; a rename would
	// replace it.
	if err = os.Link(tmp.Name(), out); errors.Is(err, os.ErrExist) {
		return fault.New(fault.Refused, "%s is already there", out)
	} else if err != nil {
		// A file system without links.
		return os.Rename(tmp.Name(), out)
	}
	return nil
}

package signal

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/pill-tech/pill-signal/internal/store"
)

const (
	profileAge     = 24 * time.Hour
	directoryEvery = 6 * time.Hour
	fetchWait      = 30 * time.Second
	fetchPause     = 250 * time.Millisecond
)

// directory is what is to be looked up on Signal's servers: who people are
// and what groups are called. Each is asked for once, one after another.
type directory struct {
	mu       sync.Mutex
	profiles map[uuid.UUID]struct{}
	groups   map[string]uint32
	// seen is the newest revision of each group asked for, so a group that
	// cannot be read is not asked for with every message in it.
	seen map[string]uint32
	wake chan struct{}
}

func (d *directory) init() {
	d.profiles, d.groups, d.seen = map[uuid.UUID]struct{}{}, map[string]uint32{}, map[string]uint32{}
	d.wake = make(chan struct{}, 1)
}

func (d *directory) poke() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *directory) wantProfile(aci uuid.UUID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.profiles[aci] = struct{}{}
	d.poke()
}

func (d *directory) wantGroup(id string, revision uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if seen, ok := d.seen[id]; ok && seen >= revision {
		return
	}
	d.seen[id], d.groups[id] = revision, revision
	d.poke()
}

func (d *directory) next() (aci uuid.UUID, group string, revision uint32, ok bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for group, revision = range d.groups {
		delete(d.groups, group)
		return uuid.Nil, group, revision, true
	}
	for aci = range d.profiles {
		delete(d.profiles, aci)
		return aci, "", 0, true
	}
	return
}

// runDirectory looks things up until ctx ends.
func (s *Session) runDirectory(ctx context.Context) {
	refresh := time.NewTicker(directoryEvery)
	defer refresh.Stop()
	for {
		aci, group, revision, ok := s.dir.next()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-refresh.C:
				s.RefreshDirectory(ctx)
			case <-s.dir.wake:
			}
			continue
		}
		fetchCtx, cancel := context.WithTimeout(s.log.WithContext(ctx), fetchWait)
		var err error
		if group != "" {
			_, err = s.fetchGroup(fetchCtx, group, revision)
		} else {
			_, err = s.Client.ContactByACIWithRefreshAfter(fetchCtx, aci, profileAge)
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			s.log.Info().Err(err).Msg("Failed to look up a group or profile")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(fetchPause):
		}
	}
}

// fetchGroup reads a group from Signal, at least as new as revision, and
// keeps it.
func (s *Session) fetchGroup(ctx context.Context, id string, revision uint32) (*store.Group, error) {
	g, _, err := s.Client.RetrieveGroupByID(ctx, types.GroupIdentifier(id), revision)
	if err != nil {
		return nil, err
	}
	out := &store.Group{
		ID: id, Title: g.Title, Description: g.Description, Revision: g.Revision,
		AnnouncementsOnly: g.AnnouncementsOnly, ExpireTimer: g.DisappearingMessagesDuration, Members: []store.GroupMember{},
	}
	for _, m := range g.Members {
		out.Members = append(out.Members, store.GroupMember{ACI: m.ACI.String(), Admin: m.Role == signalmeow.GroupMember_ADMINISTRATOR})
	}
	return out, s.Store.PutGroup(ctx, out)
}

// RefreshDirectory reads the account's encrypted contact list, its own
// username and which groups it is in.
func (s *Session) RefreshDirectory(ctx context.Context) {
	ctx, cancel := context.WithTimeout(s.log.WithContext(ctx), 2*time.Minute)
	defer cancel()
	if err := s.refreshDirectory(ctx); err != nil && ctx.Err() == nil {
		s.log.Warn().Err(err).Msg("Failed to refresh contacts")
	}
	groups, err := s.Store.UnreadGroups(ctx)
	if err != nil {
		s.log.Warn().Err(err).Msg("Failed to list groups")
	}
	for _, id := range groups {
		s.dir.wantGroup(id, 0)
	}
}

func (s *Session) refreshDirectory(ctx context.Context) error {
	key, err := s.Store.MasterKey(ctx)
	if err != nil {
		return err
	} else if len(key) == 0 {
		// Asked for on connecting; signalmeow syncs once it comes.
		return s.Store.MergeKnown(ctx)
	}
	s.Client.StorageSync(ctx)
	// signalmeow keeps no usernames, which for an account that shares no
	// number are all there is to find it by.
	update, err := s.Client.FetchStorage(ctx, key, 0, nil)
	if err != nil {
		return err
	} else if update == nil {
		return nil
	}
	return errors.Join(s.applyStorage(ctx, update), s.Store.MergeKnown(ctx))
}

func (s *Session) applyStorage(ctx context.Context, update *signalmeow.StorageUpdate) error {
	return s.Store.Txn(ctx, func(ctx context.Context) error {
		for _, record := range update.NewRecords {
			var err error
			switch r := record.StorageRecord.GetRecord().(type) {
			case *signalpb.StorageRecord_Account:
				err = s.Store.SetMeta(ctx, store.MetaLinkedUsername, r.Account.GetUsername())
			case *signalpb.StorageRecord_Contact:
				aci, _ := signalmeow.ParseStringOrBinaryUUID(r.Contact.GetAci(), r.Contact.GetAciBinary())
				if aci == uuid.Nil {
					continue
				}
				if err = s.Store.SetUsername(ctx, aci.String(), r.Contact.GetUsername()); err == nil {
					err = s.Store.SetArchived(ctx, aci.String(), r.Contact.GetArchived())
				}
			case *signalpb.StorageRecord_GroupV2:
				if len(r.GroupV2.GetMasterKey()) != libsignalgo.GroupMasterKeyLength {
					continue
				}
				id, idErr := libsignalgo.GroupMasterKey(r.GroupV2.GetMasterKey()).GroupIdentifier()
				if idErr != nil {
					continue
				}
				err = s.Store.SetArchived(ctx, id.String(), r.GroupV2.GetArchived())
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// Copyright 2021 The Nakama Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"sync"

	"github.com/gofrs/uuid/v5"
	"github.com/heroiclabs/nakama-common/api"
	"github.com/heroiclabs/nakama-common/rtapi"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
)

var _ StatusRegistry = (*LocalStatusRegistry)(nil)

// StatusRegistry manages follow relationships between sessions and users for
// the purpose of delivering status presence events.
//
// When a session follows a user, it will receive status presence events
// (joins/leaves/updates) for that user. The registry also delegates online
// state queries to the shared OnlineCache.
//
// The StatusRegistry implements PresenceEventListener and is registered with
// the Tracker. When the tracker processes status stream events, it calls
// OnPresenceEvent which updates the online cache and notifies followers.
//
// Flow:
//   Tracker processes status event
//     -> calls StatusRegistry.OnPresenceEvent(joins, leaves)
//       -> OnlineCache.Apply(userID, joins, leaves)
//       -> delivers StatusPresenceEvent to all follower sessions
type StatusRegistry interface {
	Stop()
	Follow(sessionID uuid.UUID, userIDs map[uuid.UUID]struct{})
	Unfollow(sessionID uuid.UUID, userIDs []uuid.UUID)
	UnfollowAll(sessionID uuid.UUID)
	IsOnline(userID uuid.UUID) bool
	FillOnlineUsers(users []*api.User)
	FillOnlineAccounts(accounts []*api.Account)
	FillOnlineFriends(friends []*api.Friend)
	FillOnlineGroupUsers(groupUsers []*api.GroupUserList_GroupUser)
	// OnPresenceEvent is called by the tracker when status stream presences change.
	// It updates the online cache and delivers events to followers.
	OnPresenceEvent(userID uuid.UUID, joins, leaves []*rtapi.UserPresence)
}

// LocalStatusRegistry is the in-process implementation of StatusRegistry.
type LocalStatusRegistry struct {
	sync.RWMutex
	logger             *zap.Logger
	sessionRegistry    SessionRegistry
	protojsonMarshaler *protojson.MarshalOptions
	onlineCache        *OnlineCache

	// bySession maps session ID -> set of user IDs that session follows.
	bySession map[uuid.UUID]map[uuid.UUID]struct{}
	// byUser maps user ID -> set of session IDs that follow them.
	byUser map[uuid.UUID]map[uuid.UUID]struct{}
}

// NewLocalStatusRegistry creates a new local status registry.
// The onlineCache is shared with other components that need to query online state.
func NewLocalStatusRegistry(logger *zap.Logger, sessionRegistry SessionRegistry, protojsonMarshaler *protojson.MarshalOptions, onlineCache *OnlineCache) StatusRegistry {
	return &LocalStatusRegistry{
		logger:             logger,
		sessionRegistry:    sessionRegistry,
		protojsonMarshaler: protojsonMarshaler,
		onlineCache:        onlineCache,
		bySession:          make(map[uuid.UUID]map[uuid.UUID]struct{}),
		byUser:             make(map[uuid.UUID]map[uuid.UUID]struct{}),
	}
}

// Stop is a no-op for the local status registry since it no longer runs a goroutine.
func (s *LocalStatusRegistry) Stop() {}

// Follow registers a session to receive status events for the given user IDs.
func (s *LocalStatusRegistry) Follow(sessionID uuid.UUID, userIDs map[uuid.UUID]struct{}) {
	if len(userIDs) == 0 {
		return
	}

	s.Lock()
	defer s.Unlock()

	sessionFollows, ok := s.bySession[sessionID]
	if !ok {
		sessionFollows = make(map[uuid.UUID]struct{})
		s.bySession[sessionID] = sessionFollows
	}
	for userID := range userIDs {
		if _, alreadyFollowing := sessionFollows[userID]; alreadyFollowing {
			continue
		}
		sessionFollows[userID] = struct{}{}

		userFollowers, ok := s.byUser[userID]
		if !ok {
			userFollowers = make(map[uuid.UUID]struct{})
			s.byUser[userID] = userFollowers
		}

		if _, alreadyFollowing := userFollowers[sessionID]; alreadyFollowing {
			continue
		}
		userFollowers[sessionID] = struct{}{}
	}
}

// Unfollow removes follow relationships for the given session and user IDs.
func (s *LocalStatusRegistry) Unfollow(sessionID uuid.UUID, userIDs []uuid.UUID) {
	if len(userIDs) == 0 {
		return
	}

	s.Lock()
	defer s.Unlock()

	sessionFollows, ok := s.bySession[sessionID]
	if !ok {
		return
	}
	for _, userID := range userIDs {
		if _, wasFollowed := sessionFollows[userID]; !wasFollowed {
			continue
		}

		if userFollowers := s.byUser[userID]; len(userFollowers) == 1 {
			delete(s.byUser, userID)
		} else {
			delete(userFollowers, sessionID)
		}

		if len(sessionFollows) == 1 {
			delete(s.bySession, sessionID)
			break
		} else {
			delete(sessionFollows, userID)
		}
	}
}

// UnfollowAll removes all follow relationships for the given session.
func (s *LocalStatusRegistry) UnfollowAll(sessionID uuid.UUID) {
	s.Lock()
	defer s.Unlock()

	sessionFollows, ok := s.bySession[sessionID]
	if !ok {
		return
	}
	for userID := range sessionFollows {
		if userFollowers := s.byUser[userID]; len(userFollowers) == 1 {
			delete(s.byUser, userID)
		} else {
			delete(userFollowers, sessionID)
		}
	}
	delete(s.bySession, sessionID)
}

// IsOnline returns true if the user has at least one active status session.
func (s *LocalStatusRegistry) IsOnline(userID uuid.UUID) bool {
	return s.onlineCache.IsOnline(userID)
}

// FillOnlineUsers sets the Online field on each user based on the online cache.
func (s *LocalStatusRegistry) FillOnlineUsers(users []*api.User) {
	s.onlineCache.FillOnlineUsers(users)
}

// FillOnlineAccounts sets the Online field on each account based on the online cache.
func (s *LocalStatusRegistry) FillOnlineAccounts(accounts []*api.Account) {
	s.onlineCache.FillOnlineAccounts(accounts)
}

// FillOnlineFriends sets the Online field on each friend based on the online cache.
func (s *LocalStatusRegistry) FillOnlineFriends(friends []*api.Friend) {
	s.onlineCache.FillOnlineFriends(friends)
}

// FillOnlineGroupUsers sets the Online field on each group user based on the online cache.
func (s *LocalStatusRegistry) FillOnlineGroupUsers(groupUsers []*api.GroupUserList_GroupUser) {
	s.onlineCache.FillOnlineGroupUsers(groupUsers)
}

// OnPresenceEvent is called by the tracker when status stream presences change.
// It updates the online cache and delivers StatusPresenceEvent envelopes to all
// sessions that follow the affected user.
//
// This method is called synchronously from the tracker's event processing goroutine,
// so it must not block for extended periods.
func (s *LocalStatusRegistry) OnPresenceEvent(userID uuid.UUID, joins, leaves []*rtapi.UserPresence) {
	// Update the online cache first.
	s.onlineCache.Apply(userID, joins, leaves)

	// Check if any sessions follow this user.
	s.RLock()
	followerIDs, hasFollowers := s.byUser[userID]
	if !hasFollowers {
		s.RUnlock()
		return
	}
	sessionIDs := make([]uuid.UUID, 0, len(followerIDs))
	for id := range followerIDs {
		sessionIDs = append(sessionIDs, id)
	}
	s.RUnlock()

	// Build the envelope and deliver to followers.
	envelope := &rtapi.Envelope{Message: &rtapi.Envelope_StatusPresenceEvent{StatusPresenceEvent: &rtapi.StatusPresenceEvent{
		Joins:  joins,
		Leaves: leaves,
	}}}

	broadcastToSessions(s.logger, s.sessionRegistry, sessionIDs, envelope, s.protojsonMarshaler)
}

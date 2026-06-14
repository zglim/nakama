// Copyright 2024 The Nakama Authors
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
)

// OnlineCache tracks which users are currently online by maintaining a mapping
// from user IDs to their active status stream session IDs.
//
// A user is considered online when they have at least one session with an active
// status stream presence. The cache is updated by the tracker's event processing
// loop via the Apply method.
//
// This is a pure in-memory data structure with no external dependencies, making
// it easy to test and reason about independently from the status registry.
type OnlineCache struct {
	mu    sync.RWMutex
	// userID -> set of session IDs that have a status presence.
	cache map[uuid.UUID]map[string]struct{}
}

// NewOnlineCache creates a new empty online cache.
func NewOnlineCache() *OnlineCache {
	return &OnlineCache{
		cache: make(map[uuid.UUID]map[string]struct{}),
	}
}

// Apply updates the cache based on a status stream presence event.
// Joins add session IDs to the user's set, leaves remove them.
// When a user's set becomes empty, the user is removed from the cache (offline).
func (c *OnlineCache) Apply(userID uuid.UUID, joins, leaves []*rtapi.UserPresence) {
	c.mu.Lock()
	defer c.mu.Unlock()

	existing, found := c.cache[userID]

	for _, leave := range leaves {
		if !found {
			continue
		}
		delete(existing, leave.SessionId)
	}
	for _, join := range joins {
		if !found {
			existing = make(map[string]struct{}, 1)
			c.cache[userID] = existing
			found = true
		}
		existing[join.SessionId] = struct{}{}
	}
	if found && len(existing) == 0 {
		delete(c.cache, userID)
	}
}

// IsOnline returns true if the user has at least one active status session.
func (c *OnlineCache) IsOnline(userID uuid.UUID) bool {
	c.mu.RLock()
	_, found := c.cache[userID]
	c.mu.RUnlock()
	return found
}

// FillOnlineUsers sets the Online field on each user based on the cache.
func (c *OnlineCache) FillOnlineUsers(users []*api.User) {
	if len(users) == 0 {
		return
	}
	c.mu.RLock()
	for _, user := range users {
		_, found := c.cache[uuid.FromStringOrNil(user.Id)]
		user.Online = found
	}
	c.mu.RUnlock()
}

// FillOnlineAccounts sets the Online field on each account's user based on the cache.
func (c *OnlineCache) FillOnlineAccounts(accounts []*api.Account) {
	if len(accounts) == 0 {
		return
	}
	c.mu.RLock()
	for _, account := range accounts {
		_, found := c.cache[uuid.FromStringOrNil(account.User.Id)]
		account.User.Online = found
	}
	c.mu.RUnlock()
}

// FillOnlineFriends sets the Online field on each friend's user based on the cache.
func (c *OnlineCache) FillOnlineFriends(friends []*api.Friend) {
	if len(friends) == 0 {
		return
	}
	c.mu.RLock()
	for _, friend := range friends {
		_, found := c.cache[uuid.FromStringOrNil(friend.User.Id)]
		friend.User.Online = found
	}
	c.mu.RUnlock()
}

// FillOnlineGroupUsers sets the Online field on each group user based on the cache.
func (c *OnlineCache) FillOnlineGroupUsers(groupUsers []*api.GroupUserList_GroupUser) {
	if len(groupUsers) == 0 {
		return
	}
	c.mu.RLock()
	for _, groupUser := range groupUsers {
		_, found := c.cache[uuid.FromStringOrNil(groupUser.User.Id)]
		groupUser.User.Online = found
	}
	c.mu.RUnlock()
}

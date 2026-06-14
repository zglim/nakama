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
	"testing"

	"github.com/gofrs/uuid/v5"
	"github.com/heroiclabs/nakama-common/api"
	"github.com/heroiclabs/nakama-common/rtapi"
	"github.com/stretchr/testify/assert"
)

func TestOnlineCache_Apply_JoinMakesUserOnline(t *testing.T) {
	cache := NewOnlineCache()
	userID := uuid.Must(uuid.NewV4())

	joins := []*rtapi.UserPresence{{SessionId: "session1", UserId: userID.String()}}
	cache.Apply(userID, joins, nil)

	assert.True(t, cache.IsOnline(userID), "user should be online after join")
}

func TestOnlineCache_Apply_LeaveMakesUserOffline(t *testing.T) {
	cache := NewOnlineCache()
	userID := uuid.Must(uuid.NewV4())

	// First join.
	joins := []*rtapi.UserPresence{{SessionId: "session1", UserId: userID.String()}}
	cache.Apply(userID, joins, nil)
	assert.True(t, cache.IsOnline(userID))

	// Then leave.
	leaves := []*rtapi.UserPresence{{SessionId: "session1", UserId: userID.String()}}
	cache.Apply(userID, nil, leaves)

	assert.False(t, cache.IsOnline(userID), "user should be offline after last session leaves")
}

func TestOnlineCache_Apply_MultipleSessions(t *testing.T) {
	cache := NewOnlineCache()
	userID := uuid.Must(uuid.NewV4())

	// Join with two sessions.
	joins := []*rtapi.UserPresence{
		{SessionId: "session1", UserId: userID.String()},
		{SessionId: "session2", UserId: userID.String()},
	}
	cache.Apply(userID, joins, nil)
	assert.True(t, cache.IsOnline(userID))

	// Leave one session - user should still be online.
	leaves := []*rtapi.UserPresence{{SessionId: "session1", UserId: userID.String()}}
	cache.Apply(userID, nil, leaves)
	assert.True(t, cache.IsOnline(userID), "user should still be online with one session remaining")

	// Leave the last session - user should be offline.
	leaves = []*rtapi.UserPresence{{SessionId: "session2", UserId: userID.String()}}
	cache.Apply(userID, nil, leaves)
	assert.False(t, cache.IsOnline(userID), "user should be offline after all sessions leave")
}

func TestOnlineCache_Apply_JoinAndLeaveInSameEvent(t *testing.T) {
	cache := NewOnlineCache()
	userID := uuid.Must(uuid.NewV4())

	// First join with session1.
	cache.Apply(userID, []*rtapi.UserPresence{{SessionId: "session1"}}, nil)

	// Session switch: leave session1, join session2 in same event.
	joins := []*rtapi.UserPresence{{SessionId: "session2"}}
	leaves := []*rtapi.UserPresence{{SessionId: "session1"}}
	cache.Apply(userID, joins, leaves)

	assert.True(t, cache.IsOnline(userID), "user should be online after session switch")
}

func TestOnlineCache_IsOnline_UnknownUser(t *testing.T) {
	cache := NewOnlineCache()
	assert.False(t, cache.IsOnline(uuid.Must(uuid.NewV4())), "unknown user should not be online")
}

func TestOnlineCache_FillOnlineUsers(t *testing.T) {
	cache := NewOnlineCache()
	onlineUserID := uuid.Must(uuid.NewV4())
	offlineUserID := uuid.Must(uuid.NewV4())

	cache.Apply(onlineUserID, []*rtapi.UserPresence{{SessionId: "session1"}}, nil)

	users := []*api.User{
		{Id: onlineUserID.String(), Online: false},
		{Id: offlineUserID.String(), Online: false},
	}
	cache.FillOnlineUsers(users)

	assert.True(t, users[0].Online, "online user should have Online=true")
	assert.False(t, users[1].Online, "offline user should have Online=false")
}

func TestOnlineCache_FillOnlineUsers_Empty(t *testing.T) {
	cache := NewOnlineCache()
	// Should not panic on empty input.
	cache.FillOnlineUsers(nil)
	cache.FillOnlineUsers([]*api.User{})
}

func TestOnlineCache_FillOnlineAccounts(t *testing.T) {
	cache := NewOnlineCache()
	onlineUserID := uuid.Must(uuid.NewV4())

	cache.Apply(onlineUserID, []*rtapi.UserPresence{{SessionId: "session1"}}, nil)

	accounts := []*api.Account{
		{User: &api.User{Id: onlineUserID.String(), Online: false}},
	}
	cache.FillOnlineAccounts(accounts)

	assert.True(t, accounts[0].User.Online)
}

func TestOnlineCache_FillOnlineFriends(t *testing.T) {
	cache := NewOnlineCache()
	onlineUserID := uuid.Must(uuid.NewV4())

	cache.Apply(onlineUserID, []*rtapi.UserPresence{{SessionId: "session1"}}, nil)

	friends := []*api.Friend{
		{User: &api.User{Id: onlineUserID.String(), Online: false}},
	}
	cache.FillOnlineFriends(friends)

	assert.True(t, friends[0].User.Online)
}

func TestOnlineCache_FillOnlineGroupUsers(t *testing.T) {
	cache := NewOnlineCache()
	onlineUserID := uuid.Must(uuid.NewV4())

	cache.Apply(onlineUserID, []*rtapi.UserPresence{{SessionId: "session1"}}, nil)

	groupUsers := []*api.GroupUserList_GroupUser{
		{User: &api.User{Id: onlineUserID.String(), Online: false}},
	}
	cache.FillOnlineGroupUsers(groupUsers)

	assert.True(t, groupUsers[0].User.Online)
}

func TestOnlineCache_Apply_LeaveForUnknownUserIsNoop(t *testing.T) {
	cache := NewOnlineCache()
	userID := uuid.Must(uuid.NewV4())

	// Leave for a user that was never online should not panic or cause issues.
	leaves := []*rtapi.UserPresence{{SessionId: "session1"}}
	cache.Apply(userID, nil, leaves)

	assert.False(t, cache.IsOnline(userID))
}

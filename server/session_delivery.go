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
	"github.com/gofrs/uuid/v5"
	"github.com/heroiclabs/nakama-common/rtapi"
	"github.com/heroiclabs/nakama-common/runtime"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// deliverEnvelopeToSessions marshals and sends an envelope to the given sessions.
// Payload marshaling is lazy: protobuf and JSON payloads are only produced when
// a session that needs that format is first encountered.
func deliverEnvelopeToSessions(
	logger *zap.Logger,
	sessionRegistry SessionRegistry,
	protojsonMarshaler *protojson.MarshalOptions,
	envelope *rtapi.Envelope,
	sessionIDs []uuid.UUID,
) {
	var payloadProtobuf []byte
	var payloadJSON []byte

	for _, sessionID := range sessionIDs {
		session := sessionRegistry.Get(sessionID)
		if session == nil {
			logger.Debug("Could not deliver event, no session", zap.String("sid", sessionID.String()))
			continue
		}

		var err error
		switch session.Format() {
		case SessionFormatProtobuf:
			if payloadProtobuf == nil {
				payloadProtobuf, err = proto.Marshal(envelope)
				if err != nil {
					logger.Error("Could not marshal event", zap.Error(err))
					return
				}
			}
			err = session.SendBytes(payloadProtobuf, true)
		case SessionFormatJson:
			fallthrough
		default:
			if payloadJSON == nil {
				if buf, err := protojsonMarshaler.Marshal(envelope); err == nil {
					payloadJSON = buf
				} else {
					logger.Error("Could not marshal event", zap.Error(err))
					return
				}
			}
			err = session.SendBytes(payloadJSON, true)
		}
		if err != nil {
			logger.Error("Failed to deliver event", zap.String("sid", sessionID.String()), zap.Error(err))
		}
	}
}

// cleanupSessionResources performs the ordered cleanup of all external resources
// associated with a disconnecting session. This is the canonical cleanup sequence:
//  1. Matchmaker — stop matching this session immediately.
//  2. Tracker — emit leave events for all tracked presences.
//  3. StatusRegistry — remove all status follow subscriptions.
//  4. SessionRegistry — remove the session record.
//
// Every session implementation (WebSocket, etc.) should call this on disconnect
// to ensure consistent cleanup ordering.
func cleanupSessionResources(
	logger *zap.Logger,
	sessionID uuid.UUID,
	matchmaker Matchmaker,
	tracker Tracker,
	statusRegistry StatusRegistry,
	sessionRegistry SessionRegistry,
	reason runtime.PresenceReason,
) {
	if err := matchmaker.RemoveSessionAll(sessionID.String()); err != nil {
		logger.Warn("Failed to remove all matchmaking tickets", zap.Error(err))
	}
	if logger.Core().Enabled(zap.DebugLevel) {
		logger.Info("Cleaned up closed connection matchmaker")
	}

	tracker.UntrackAll(sessionID, reason)
	if logger.Core().Enabled(zap.DebugLevel) {
		logger.Info("Cleaned up closed connection tracker")
	}

	statusRegistry.UnfollowAll(sessionID)
	if logger.Core().Enabled(zap.DebugLevel) {
		logger.Info("Cleaned up closed connection status registry")
	}

	sessionRegistry.Remove(sessionID)
	if logger.Core().Enabled(zap.DebugLevel) {
		logger.Info("Cleaned up closed connection session registry")
	}
}

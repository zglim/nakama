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
	"github.com/gofrs/uuid/v5"
	"github.com/heroiclabs/nakama-common/rtapi"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// broadcastToSessions delivers an envelope to a list of sessions, lazily
// marshaling the payload in each required format (Protobuf/JSON) to avoid
// unnecessary work when no sessions use a particular format.
//
// This is a shared helper used by both the tracker (for stream presence events)
// and the status registry (for status follow notifications), eliminating
// duplicated serialization and delivery logic.
func broadcastToSessions(
	logger *zap.Logger,
	sessionRegistry SessionRegistry,
	sessionIDs []uuid.UUID,
	envelope *rtapi.Envelope,
	protojsonMarshaler *protojson.MarshalOptions,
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
					logger.Error("Could not marshal event for broadcast", zap.Error(err))
					return
				}
			}
			err = session.SendBytes(payloadProtobuf, true)
		case SessionFormatJson:
			fallthrough
		default:
			if payloadJSON == nil {
				if buf, marshalErr := protojsonMarshaler.Marshal(envelope); marshalErr == nil {
					payloadJSON = buf
				} else {
					logger.Error("Could not marshal event for broadcast", zap.Error(marshalErr))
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

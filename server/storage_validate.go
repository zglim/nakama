// Copyright 2023 The Nakama Authors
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
	"bytes"
	"encoding/json"
	"errors"

	"github.com/gofrs/uuid/v5"
	"github.com/heroiclabs/nakama-common/api"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// ---------------------------------------------------------------------------
// Storage API parameter validation.
//
// Each function returns a plain error (not a gRPC status) so that the same
// validators can be reused from non-gRPC callers (console, runtime, etc.).
// The API layer is responsible for wrapping these errors into the appropriate
// gRPC status code.
// ---------------------------------------------------------------------------

// validateListStorageLimit validates and returns the effective page limit for
// a ListStorageObjects request. When the request carries no explicit limit the
// default (1) is returned.
func validateListStorageLimit(limit *wrapperspb.Int32Value, defaultLimit int) (int, error) {
	if limit == nil {
		return defaultLimit, nil
	}
	if limit.Value < 1 || limit.Value > 100 {
		return 0, errors.New("Invalid limit - limit must be between 1 and 100.")
	}
	return int(limit.Value), nil
}

// validateOptionalUserID parses an optional user ID string. An empty string is
// accepted (returns uuid.Nil, false). A non-empty string must be a valid UUID.
func validateOptionalUserID(userID string) (uuid.UUID, bool, error) {
	if userID == "" {
		return uuid.Nil, false, nil
	}
	uid, err := uuid.FromString(userID)
	if err != nil {
		return uuid.Nil, false, errors.New("Invalid user ID - make sure user ID is a valid UUID.")
	}
	return uid, true, nil
}

// validateReadStorageObjectIDs validates a batch of read-storage object IDs.
// Each entry must have a non-empty collection and key, and an optional user ID
// that is either empty or a valid non-nil UUID.
func validateReadStorageObjectIDs(objectIDs []*api.ReadStorageObjectId) error {
	if len(objectIDs) == 0 {
		return nil
	}
	for _, object := range objectIDs {
		if object.GetCollection() == "" || object.GetKey() == "" {
			return errors.New("Invalid collection or key value supplied. They must be set.")
		}
		if object.GetUserId() != "" {
			uid, err := uuid.FromString(object.GetUserId())
			if err != nil || uid == uuid.Nil {
				return errors.New("Invalid user ID - make sure user ID is a valid UUID.")
			}
		}
	}
	return nil
}

// validateWriteStorageObjects validates a batch of write-storage objects.
// Each entry must have non-empty collection, key, and value. Permission values
// are range-checked and value must be a valid JSON object.
func validateWriteStorageObjects(objects []*api.WriteStorageObject) error {
	if len(objects) == 0 {
		return nil
	}
	for _, object := range objects {
		if err := validateWriteStorageObject(object); err != nil {
			return err
		}
	}
	return nil
}

func validateWriteStorageObject(object *api.WriteStorageObject) error {
	if object.GetCollection() == "" || object.GetKey() == "" || object.GetValue() == "" {
		return errors.New("Invalid collection or key value supplied. They must be set.")
	}

	if object.GetPermissionRead() != nil {
		permissionRead := object.GetPermissionRead().GetValue()
		if permissionRead < 0 || permissionRead > 2 {
			return errors.New("Invalid Read permission supplied. It must be either 0, 1 or 2.")
		}
	}

	if object.GetPermissionWrite() != nil {
		permissionWrite := object.GetPermissionWrite().GetValue()
		if permissionWrite < 0 || permissionWrite > 1 {
			return errors.New("Invalid Write permission supplied. It must be either 0 or 1.")
		}
	}

	if maybeJSON := []byte(object.GetValue()); !json.Valid(maybeJSON) || bytes.TrimSpace(maybeJSON)[0] != byteBracket {
		return errors.New("Value must be a JSON object.")
	}

	return nil
}

// validateDeleteStorageObjectIDs validates a batch of delete-storage object IDs.
// Each entry must have a non-empty collection and key.
func validateDeleteStorageObjectIDs(objectIDs []*api.DeleteStorageObjectId) error {
	if len(objectIDs) == 0 {
		return nil
	}
	for _, objectID := range objectIDs {
		if objectID.GetCollection() == "" || objectID.GetKey() == "" {
			return errors.New("Invalid collection or key value supplied. They must be set.")
		}
	}
	return nil
}

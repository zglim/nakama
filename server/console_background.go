// Copyright 2018 The Nakama Authors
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
	"context"
	"sort"
	"time"

	"go.uber.org/zap"
)

// startStorageCollectionsRefresher launches a background goroutine that
// periodically queries distinct storage collection names and updates the
// in-memory cache used by the Console UI's collection picker.
//
// The refresh interval adapts to query latency: it runs at 20× the last query
// duration, with a minimum of one minute.
func startStorageCollectionsRefresher(ctx context.Context, s *ConsoleServer) {
	refreshFn := func() *time.Timer {
		startAt := time.Now()

		collections := make([]string, 0, 10)

		query := `
WITH RECURSIVE t AS (
   (SELECT collection FROM storage ORDER BY collection LIMIT 1)  -- Parentheses required, do not remove.
   UNION ALL
   SELECT (SELECT collection FROM storage WHERE collection > t.collection ORDER BY collection LIMIT 1)
   FROM t
   WHERE t.collection IS NOT NULL
   )
SELECT collection FROM t WHERE collection IS NOT NULL`
		rows, err := s.db.QueryContext(ctx, query)
		if err != nil {
			s.logger.Error("Error querying storage collections.", zap.Error(err))
			return time.NewTimer(time.Minute)
		}
		for rows.Next() {
			var dbCollection string
			if err := rows.Scan(&dbCollection); err != nil {
				_ = rows.Close()
				s.logger.Error("Error scanning storage collections.", zap.Error(err))
				return time.NewTimer(time.Minute)
			}
			collections = append(collections, dbCollection)
		}
		_ = rows.Close()

		sort.Strings(collections)
		collectionSetCache.Store(collections)

		elapsed := time.Since(startAt)
		elapsed *= 20
		if elapsed < time.Minute {
			elapsed = time.Minute
		}
		return time.NewTimer(elapsed)
	}

	go func() {
		timer := refreshFn()
		for {
			select {
			case <-ctx.Done():
				if timer != nil {
					timer.Stop()
				}
				return
			case <-timer.C:
				timer = refreshFn()
			}
		}
	}()
}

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
	"fmt"
	"io"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"

	"github.com/gorilla/mux"
	"github.com/heroiclabs/nakama/v3/console"
	"go.uber.org/zap"
)

// registerNotificationRoutes registers Apple and Google subscription/purchase notification callback endpoints.
func (s *ConsoleServer) registerNotificationRoutes(router *mux.Router) {
	if s.config.GetIAP().Apple.NotificationsEndpointId != "" {
		handler := appleNotificationHandler(s.logger, s.db, s.runtime.PurchaseNotificationApple(), s.runtime.SubscriptionNotificationApple())
		endpoint := fmt.Sprintf("/v2/console/apple/subscriptions/%s", s.config.GetIAP().Apple.NotificationsEndpointId) // For backwards compatibility.
		router.HandleFunc(endpoint, handler)
		s.logger.Info("Registered endpoint for Apple subscription notifications callback", zap.String("endpoint", endpoint))
		endpoint = fmt.Sprintf("/v2/console/apple/notifications/%s", s.config.GetIAP().Apple.NotificationsEndpointId)
		router.HandleFunc(endpoint, handler)
		s.logger.Info("Registered endpoint for Apple subscription notifications callback", zap.String("endpoint", endpoint))
	}

	if s.config.GetIAP().Google.NotificationsEndpointId != "" {
		handler := googleNotificationHandler(s.logger, s.db, s.config.GetIAP().Google, s.runtime.PurchaseNotificationGoogle(), s.runtime.SubscriptionNotificationGoogle())
		endpoint := fmt.Sprintf("/v2/console/google/subscriptions/%s", s.config.GetIAP().Google.NotificationsEndpointId) // For backwards compatibility.
		router.HandleFunc(endpoint, handler)
		s.logger.Info("Registered endpoint for Google subscription notifications callback", zap.String("endpoint", endpoint))
		endpoint = fmt.Sprintf("/v2/console/google/notifications/%s", s.config.GetIAP().Google.NotificationsEndpointId)
		router.HandleFunc(endpoint, handler)
		s.logger.Info("Registered endpoint for Google subscription notifications callback", zap.String("endpoint", endpoint))
	}
}

// registerPprofRoutes registers pprof debug endpoints behind admin basic auth.
func (s *ConsoleServer) registerPprofRoutes(router *mux.Router) {
	authMiddleware := adminBasicAuth(s.config.GetConsole())
	router.Handle("/debug/pprof/", authMiddleware(http.HandlerFunc(pprof.Index)))
	router.Handle("/debug/pprof/cmdline", authMiddleware(http.HandlerFunc(pprof.Cmdline)))
	router.Handle("/debug/pprof/profile", authMiddleware(http.HandlerFunc(pprof.Profile)))
	router.Handle("/debug/pprof/profile_js", authMiddleware(http.HandlerFunc(ProfileGoja)))
	router.Handle("/debug/pprof/symbol", authMiddleware(http.HandlerFunc(pprof.Symbol)))
	router.Handle("/debug/pprof/trace", authMiddleware(http.HandlerFunc(pprof.Trace)))
	router.Handle("/debug/pprof/{profile}", authMiddleware(http.HandlerFunc(pprof.Index)))
}

// registerCustomHTTPRoutes registers runtime-defined custom console HTTP handlers.
func (s *ConsoleServer) registerCustomHTTPRoutes(router *mux.Router) {
	for _, handler := range s.runtime.consoleHttpHandlers {
		if handler == nil {
			continue
		}
		if !strings.HasPrefix(handler.PathPattern, "/") {
			s.logger.Fatal("Failed to register custom console HTTP handler, path pattern must start with '/'", zap.String("path_pattern", handler.PathPattern))
		}
		handlerFunc := handler.Handler
		if strings.HasPrefix(handler.PathPattern, "/v2/console/hiro/") {
			// Handlers in reverse order of priority.
			handlerFunc = customHTTPMuxParamsHandler(handlerFunc)
			handlerFunc = s.customHTTPAuditLogHandler(handler.PathPattern, handler.Methods, handlerFunc)
			handlerFunc = s.customHTTPAuthHandler(handler.PathPattern, handler.Methods, handlerFunc)
		}
		route := router.HandleFunc(handler.PathPattern, handlerFunc)
		if len(handler.Methods) > 0 {
			route.Methods(handler.Methods...)
		}
		s.logger.Info("Registered custom console HTTP handler", zap.String("path_pattern", handler.PathPattern))
	}
}

// registerDashboardHandlers registers the console UI dashboard routes.
func registerDashboardHandlers(logger *zap.Logger, router *mux.Router) error {
	indexFile, err := console.UIFS.Open("index.html")
	if err != nil {
		logger.Error("Failed to open index file.", zap.Error(err))
		return err
	}
	// inject variables into the index.html file
	indexBytes, err := io.ReadAll(indexFile)
	if err != nil {
		logger.Error("Failed to read index file.", zap.Error(err))
		return err
	}
	_ = indexFile.Close()
	indexHTMLStr := string(indexBytes)
	indexHTMLStr = strings.ReplaceAll(indexHTMLStr, "{{nt}}", strconv.FormatBool(console.UIFS.Nt))
	indexBytes = []byte(indexHTMLStr)

	indexFn := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Cache-Control", "no-cache")
		w.Header().Set("X-Frame-Options", "deny")
		_, _ = w.Write(indexBytes)
	}

	router.Path("/").HandlerFunc(indexFn)
	router.PathPrefix("/").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// get the absolute path to prevent directory traversal
		path := r.URL.Path
		isAsset := false

		if strings.HasPrefix(path, "/static/") {
			isAsset = true

			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")

			if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
				if strings.HasSuffix(path, ".css") || strings.HasSuffix(path, ".js") {
					w.Header().Set("Content-Encoding", "gzip")

					if strings.HasSuffix(path, ".css") {
						w.Header().Set("Content-Type", "text/css")
					} else {
						w.Header().Set("Content-Type", "application/javascript")
					}

					path = path + ".gz"
				}
			}
		}

		// check whether a file exists at the given path
		if _, err := console.UIFS.Open(path); err == nil {
			// otherwise, use http.FileServer to serve the static dir
			r.URL.Path = path // override the path with the prefixed path
			console.UI.ServeHTTP(w, r)

			return
		} else {
			if isAsset {
				w.WriteHeader(http.StatusNotFound)
				return
			}

			indexFn(w, r)
		}
	})

	return nil
}

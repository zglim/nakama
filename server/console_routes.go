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
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"

	"github.com/gofrs/uuid/v5"
	"github.com/gorilla/handlers"
	"github.com/gorilla/mux"
	"github.com/heroiclabs/nakama/v3/console"
	"go.uber.org/zap"
)

// ---------------------------------------------------------------------------
// Console HTTP route registration
// ---------------------------------------------------------------------------

// registerConsoleRoutes attaches the built-in Console HTTP endpoints to the
// gateway router: storage import, IAP subscription callbacks, and pprof.
func registerConsoleRoutes(router *mux.Router, logger *zap.Logger, db *sql.DB, config Config, importStorageHandler http.HandlerFunc, runtime *Runtime) {
	// Storage import.
	router.HandleFunc("/v2/console/storage/import", importStorageHandler)

	// Apple subscription notification callbacks.
	if config.GetIAP().Apple.NotificationsEndpointId != "" {
		handler := appleNotificationHandler(logger, db, runtime.PurchaseNotificationApple(), runtime.SubscriptionNotificationApple())
		endpoint := fmt.Sprintf("/v2/console/apple/subscriptions/%s", config.GetIAP().Apple.NotificationsEndpointId)
		router.HandleFunc(endpoint, handler)
		logger.Info("Registered endpoint for Apple subscription notifications callback", zap.String("endpoint", endpoint))
		endpoint = fmt.Sprintf("/v2/console/apple/notifications/%s", config.GetIAP().Apple.NotificationsEndpointId)
		router.HandleFunc(endpoint, handler)
		logger.Info("Registered endpoint for Apple subscription notifications callback", zap.String("endpoint", endpoint))
	}

	// Google subscription notification callbacks.
	if config.GetIAP().Google.NotificationsEndpointId != "" {
		handler := googleNotificationHandler(logger, db, config.GetIAP().Google, runtime.PurchaseNotificationGoogle(), runtime.SubscriptionNotificationGoogle())
		endpoint := fmt.Sprintf("/v2/console/google/subscriptions/%s", config.GetIAP().Google.NotificationsEndpointId)
		router.HandleFunc(endpoint, handler)
		logger.Info("Registered endpoint for Google subscription notifications callback", zap.String("endpoint", endpoint))
		endpoint = fmt.Sprintf("/v2/console/google/notifications/%s", config.GetIAP().Google.NotificationsEndpointId)
		router.HandleFunc(endpoint, handler)
		logger.Info("Registered endpoint for Google subscription notifications callback", zap.String("endpoint", endpoint))
	}

	// pprof debug routes (protected by admin Basic auth).
	router.Handle("/debug/pprof/", adminBasicAuth(config.GetConsole())(http.HandlerFunc(pprof.Index)))
	router.Handle("/debug/pprof/cmdline", adminBasicAuth(config.GetConsole())(http.HandlerFunc(pprof.Cmdline)))
	router.Handle("/debug/pprof/profile", adminBasicAuth(config.GetConsole())(http.HandlerFunc(pprof.Profile)))
	router.Handle("/debug/pprof/profile_js", adminBasicAuth(config.GetConsole())(http.HandlerFunc(ProfileGoja)))
	router.Handle("/debug/pprof/symbol", adminBasicAuth(config.GetConsole())(http.HandlerFunc(pprof.Symbol)))
	router.Handle("/debug/pprof/trace", adminBasicAuth(config.GetConsole())(http.HandlerFunc(pprof.Trace)))
	router.Handle("/debug/pprof/{profile}", adminBasicAuth(config.GetConsole())(http.HandlerFunc(pprof.Index)))
}

// ---------------------------------------------------------------------------
// Custom (runtime-registered) Console HTTP handlers
// ---------------------------------------------------------------------------

// registerCustomConsoleHandlers registers the HTTP handlers declared by the
// server runtime (e.g. Hiro endpoints). Hiro handlers receive the full
// middleware chain: auth → audit → mux-param bridging.
func registerCustomConsoleHandlers(router *mux.Router, logger *zap.Logger, config Config, sessionCache SessionCache, loginAttemptCache LoginAttemptCache, db *sql.DB, runtime *Runtime) {
	for _, handler := range runtime.consoleHttpHandlers {
		if handler == nil {
			continue
		}
		if !strings.HasPrefix(handler.PathPattern, "/") {
			logger.Fatal("Failed to register custom console HTTP handler, path pattern must start with '/'", zap.String("path_pattern", handler.PathPattern))
		}

		handlerFunc := handler.Handler
		if strings.HasPrefix(handler.PathPattern, "/v2/console/hiro/") {
			// Handlers in reverse order of priority.
			handlerFunc = consoleHttpMuxParamsFunc(handlerFunc)
			handlerFunc = consoleHttpAuditLogFunc(logger, db, handler.PathPattern, handler.Methods, handlerFunc)
			handlerFunc = consoleHttpAuthFunc(logger, config, sessionCache, loginAttemptCache, handler.PathPattern, handler.Methods, handlerFunc)
		}

		route := router.HandleFunc(handler.PathPattern, handlerFunc)
		if len(handler.Methods) > 0 {
			route.Methods(handler.Methods...)
		}
		logger.Info("Registered custom console HTTP handler", zap.String("path_pattern", handler.PathPattern))
	}
}

// ---------------------------------------------------------------------------
// gRPC-Gateway mount point
// ---------------------------------------------------------------------------

// mountConsoleGateway wires the gRPC-Gateway handler into the HTTP router
// behind a max-body-size check, response compression, and trace-id injection.
// All requests matching the /v2 prefix are forwarded to the gateway.
func mountConsoleGateway(router *mux.Router, gateway http.Handler, config Config, gatewayTimeoutStr string) {
	handlerWithCompress := handlers.CompressHandler(gateway)
	maxMessageSizeBytes := config.GetConsole().MaxMessageSizeBytes

	handlerWithMaxBody := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxMessageSizeBytes)
		handlerWithCompress.ServeHTTP(w, r)
	})

	router.NewRoute().PathPrefix("/v2").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Grpc-Timeout", gatewayTimeoutStr)
		handlerWithMaxBody.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxTraceId{}, uuid.Must(uuid.NewV4()).String())))
	})
}

// ---------------------------------------------------------------------------
// Console dashboard (static UI)
// ---------------------------------------------------------------------------

// registerDashboardHandlers serves the Console single-page application. The
// index.html template is rendered once at startup; static assets are served
// with long-lived cache headers and optional gzip encoding.
func registerDashboardHandlers(logger *zap.Logger, router *mux.Router) error {
	indexFile, err := console.UIFS.Open("index.html")
	if err != nil {
		logger.Error("Failed to open index file.", zap.Error(err))
		return err
	}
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

		if _, err := console.UIFS.Open(path); err == nil {
			r.URL.Path = path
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

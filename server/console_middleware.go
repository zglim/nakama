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
	"bytes"
	"context"
	"crypto"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/mux"
	"github.com/heroiclabs/nakama/v3/console/acl"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ---------------------------------------------------------------------------
// gRPC interceptors
// ---------------------------------------------------------------------------

// consoleAuthInterceptor returns a gRPC unary interceptor that enforces Console
// authentication. The Authenticate, AuthenticateMFASetup, AuthenticateLogout,
// and AuthenticatePasswordChange methods are exempt.
func consoleAuthInterceptor(logger *zap.Logger, config Config, sessionCache SessionCache, loginAttemptCache LoginAttemptCache) func(context.Context, interface{}, *grpc.UnaryServerInfo, grpc.UnaryHandler) (interface{}, error) {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		switch info.FullMethod {
		case "/nakama.console.Console/Authenticate",
			"/nakama.console.Console/AuthenticateMFASetup",
			"/nakama.console.Console/AuthenticateLogout",
			"/nakama.console.Console/AuthenticatePasswordChange":
			return handler(ctx, req)
		}

		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			logger.Error("Cannot extract metadata from incoming context")
			return nil, status.Error(codes.FailedPrecondition, "Cannot extract metadata from incoming context")
		}
		auth, ok := md["authorization"]
		if !ok {
			auth, ok = md["grpcgateway-authorization"]
		}
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "Console authentication required.")
		}
		if len(auth) != 1 {
			return nil, status.Error(codes.Unauthenticated, "Console authentication required.")
		}

		ctx, err := checkAuth(ctx, logger, config, auth[0], info.FullMethod, sessionCache, loginAttemptCache)
		if err != nil {
			return nil, err
		}

		return handler(ctx, req)
	}
}

// ---------------------------------------------------------------------------
// gRPC auth helper
// ---------------------------------------------------------------------------

// checkAuth validates the Authorization header for gRPC requests. It supports
// Basic (admin account) and Bearer (JWT) authentication and populates the
// returned context with the authenticated user's identity.
func checkAuth(ctx context.Context, logger *zap.Logger, config Config, auth, path string, sessionCache SessionCache, loginAttemptCache LoginAttemptCache) (context.Context, error) {
	const basicPrefix = "Basic "
	const bearerPrefix = "Bearer "

	if strings.HasPrefix(auth, basicPrefix) {
		// Basic authentication.
		username, password, ok := parseBasicAuth(auth)
		if !ok {
			return ctx, status.Error(codes.Unauthenticated, "Console authentication invalid.")
		}
		ip, _ := extractClientAddressFromContext(logger, config, ctx)
		if !loginAttemptCache.Allow(username, ip) {
			return ctx, status.Error(codes.Unauthenticated, "Console authentication invalid.")
		}
		if username == config.GetConsole().Username {
			if password != config.GetConsole().Password {
				lockout, until := loginAttemptCache.Add(config.GetConsole().Username, ip)
				switch lockout {
				case LockoutTypeAccount:
					logger.Info(fmt.Sprintf("Console admin account locked until %v.", until))
				case LockoutTypeIp:
					logger.Info(fmt.Sprintf("Console admin IP locked until %v.", until))
				case LockoutTypeNone:
					fallthrough
				default:
					// No lockout.
				}
				return ctx, status.Error(codes.Unauthenticated, "Console authentication invalid.")
			}
		} else {
			return ctx, status.Error(codes.Unauthenticated, "Console authentication invalid.")
		}

		ctx = context.WithValue(ctx, ctxConsoleUserAclKey{}, acl.Admin())
		ctx = context.WithValue(ctx, ctxConsoleUsernameKey{}, username)
		ctx = context.WithValue(ctx, ctxConsoleEmailKey{}, "")
		return ctx, nil
	} else if strings.HasPrefix(auth, bearerPrefix) {
		// Bearer token authentication.
		tokenStr := auth[len(bearerPrefix):]
		token, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
			if s, ok := token.Method.(*jwt.SigningMethodHMAC); !ok || s.Hash != crypto.SHA256 {
				return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
			}
			return []byte(config.GetConsole().SigningKey), nil
		})
		if err != nil {
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		id, uname, email, userAcl, exp, ok, err := parseConsoleToken([]byte(config.GetConsole().SigningKey), tokenStr)
		if err != nil {
			logger.Error("Failed to parse token console jwt token.", zap.Error(err))
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		if !ok || !token.Valid {
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		if exp <= time.Now().UTC().Unix() {
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		userId, err := uuid.FromString(id)
		if err != nil {
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		if !sessionCache.IsValidSession(userId, exp, tokenStr) {
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}

		ctx = context.WithValue(ctx, ctxConsoleUserIdKey{}, userId)
		ctx = context.WithValue(ctx, ctxConsoleUsernameKey{}, uname)
		ctx = context.WithValue(ctx, ctxConsoleEmailKey{}, email)
		ctx = context.WithValue(ctx, ctxConsoleUserAclKey{}, userAcl)

		if !(acl.CheckACL(path, userAcl)) {
			return ctx, status.Error(codes.PermissionDenied, "Unauthorized: you do not have permissions to access this resource.")
		}

		return ctx, nil
	}

	return ctx, status.Error(codes.Unauthenticated, "Console authentication required.")
}

// ---------------------------------------------------------------------------
// HTTP auth helpers (used by custom Console HTTP handlers registered at
// runtime, e.g. Hiro endpoints).
// ---------------------------------------------------------------------------

// checkAuthCustom validates the Authorization header for custom HTTP handlers.
// It mirrors checkAuth but returns HTTP-friendly error codes and messages.
func checkAuthCustom(r *http.Request, logger *zap.Logger, config Config, auth, method, path string, sessionCache SessionCache, loginAttemptCache LoginAttemptCache) (*http.Request, bool, int, string) {
	const basicPrefix = "Basic "
	const bearerPrefix = "Bearer "

	if strings.HasPrefix(auth, basicPrefix) {
		username, password, ok := parseBasicAuth(auth)
		if !ok {
			return r, false, http.StatusUnauthorized, `{"error":"Console authentication invalid.","message":"Console authentication invalid.","code":16}`
		}
		ip, _ := extractClientAddressFromRequest(logger, config, r)
		if !loginAttemptCache.Allow(username, ip) {
			return r, false, http.StatusUnauthorized, `{"error":"Console authentication invalid.","message":"Console authentication invalid.","code":16}`
		}
		if username == config.GetConsole().Username {
			if password != config.GetConsole().Password {
				lockout, until := loginAttemptCache.Add(config.GetConsole().Username, ip)
				switch lockout {
				case LockoutTypeAccount:
					logger.Info(fmt.Sprintf("Console admin account locked until %v.", until))
				case LockoutTypeIp:
					logger.Info(fmt.Sprintf("Console admin IP locked until %v.", until))
				case LockoutTypeNone:
					fallthrough
				default:
					// No lockout.
				}
				return r, false, http.StatusUnauthorized, `{"error":"Console authentication invalid.","message":"Console authentication invalid.","code":16}`
			}
		} else {
			return r, false, http.StatusUnauthorized, `{"error":"Console authentication invalid.","message":"Console authentication invalid.","code":16}`
		}

		ctx := context.WithValue(r.Context(), ctxConsoleUserAclKey{}, acl.Admin())
		ctx = context.WithValue(ctx, ctxConsoleUsernameKey{}, username)
		ctx = context.WithValue(ctx, ctxConsoleEmailKey{}, "")
		return r.WithContext(ctx), true, 0, ""
	} else if strings.HasPrefix(auth, bearerPrefix) {
		tokenStr := auth[len(bearerPrefix):]
		token, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
			if s, ok := token.Method.(*jwt.SigningMethodHMAC); !ok || s.Hash != crypto.SHA256 {
				return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
			}
			return []byte(config.GetConsole().SigningKey), nil
		})
		if err != nil {
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		id, uname, email, userAcl, exp, ok, err := parseConsoleToken([]byte(config.GetConsole().SigningKey), tokenStr)
		if err != nil {
			logger.Error("Failed to parse token console jwt token.", zap.Error(err))
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		if !ok || !token.Valid {
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		if exp <= time.Now().UTC().Unix() {
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		userId, err := uuid.FromString(id)
		if err != nil {
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		if !sessionCache.IsValidSession(userId, exp, tokenStr) {
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}

		ctx := context.WithValue(r.Context(), ctxConsoleUserIdKey{}, userId)
		ctx = context.WithValue(ctx, ctxConsoleUsernameKey{}, uname)
		ctx = context.WithValue(ctx, ctxConsoleEmailKey{}, email)
		ctx = context.WithValue(ctx, ctxConsoleUserAclKey{}, userAcl)

		if !(acl.CheckACLHttp(method, path, userAcl)) {
			return r, false, http.StatusForbidden, `{"error":"Unauthorized: you do not have permissions to access this resource.","message":"Unauthorized: you do not have permissions to access this resource.","code":7}`
		}

		return r.WithContext(ctx), true, 0, ""
	}

	return r, false, http.StatusUnauthorized, `{"error":"Console authentication required.","message":"Console authentication required.","code":16}`
}

// adminBasicAuth returns HTTP middleware that protects pprof and debug
// endpoints with admin Basic authentication.
func adminBasicAuth(config *ConsoleConfig) func(h http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth := r.Header.Get("authorization")
			if auth == "" {
				w.WriteHeader(401)
				return
			}

			username, password, ok := parseBasicAuth(auth)
			if !ok {
				w.WriteHeader(401)
				return
			}

			if username != config.Username || password != config.Password {
				w.WriteHeader(403)
				return
			}

			h.ServeHTTP(w, r)
		})
	}
}

// ---------------------------------------------------------------------------
// HTTP middleware wrappers for custom Console handlers (Hiro, etc.)
// ---------------------------------------------------------------------------

// consoleHttpAuthFunc wraps an HTTP handler with Console authentication.
func consoleHttpAuthFunc(logger *zap.Logger, config Config, sessionCache SessionCache, loginAttemptCache LoginAttemptCache, path string, methods []string, handler http.HandlerFunc) http.HandlerFunc {
	var method string
	if len(methods) == 1 {
		method = methods[0]
	}
	return func(w http.ResponseWriter, r *http.Request) {
		r, success, code, message := checkAuthCustom(r, logger, config, r.Header.Get("Authorization"), method, path, sessionCache, loginAttemptCache)
		if !success {
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(code)
			_, err := w.Write([]byte(message))
			if err != nil {
				logger.Debug("Error writing response to client", zap.Error(err))
			}
			return
		}
		handler(w, r)
	}
}

// consoleHttpAuditLogFunc wraps an HTTP handler with Console audit logging.
// It buffers the request body and only records the operation when the handler
// responds with a 2xx status code.
func consoleHttpAuditLogFunc(logger *zap.Logger, db *sql.DB, path string, methods []string, handler http.HandlerFunc) http.HandlerFunc {
	var method string
	if len(methods) == 1 {
		method = methods[0]
	}
	return func(w http.ResponseWriter, r *http.Request) {
		originalBody, err := io.ReadAll(r.Body)
		if err != nil {
			logger.Error("Error reading request body", zap.Error(err))
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			if _, err = w.Write(internalServerErrorBytes); err != nil {
				logger.Debug("Error writing response to client", zap.Error(err))
			}
			return
		}
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(originalBody))

		sw := &statusCheckResponseWriter{w: w}
		handler(sw, r)

		if sw.statusCode >= 200 && sw.statusCode < 300 {
			consoleHttpAuditLogInterceptor(r.Context(), logger, db, method, path, originalBody)
		}
	}
}

// consoleHttpMuxParamsFunc copies gorilla/mux path variables into the Go 1.22+
// request path-value map so that handlers can use r.PathValue().
func consoleHttpMuxParamsFunc(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for k, v := range mux.Vars(r) {
			r.SetPathValue(k, v)
		}
		handler(w, r)
	}
}

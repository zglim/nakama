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
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/heroiclabs/nakama/v3/console/acl"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var _ http.ResponseWriter = (*statusCheckResponseWriter)(nil)

type statusCheckResponseWriter struct {
	w          http.ResponseWriter
	statusCode int
}

func (s *statusCheckResponseWriter) Header() http.Header {
	return s.w.Header()
}

func (s *statusCheckResponseWriter) Write(bytes []byte) (int, error) {
	return s.w.Write(bytes)
}

func (s *statusCheckResponseWriter) WriteHeader(statusCode int) {
	s.statusCode = statusCode
	s.w.WriteHeader(statusCode)
}

func consoleAuthInterceptor(logger *zap.Logger, config Config, sessionCache SessionCache, loginAttmeptCache LoginAttemptCache) func(context.Context, interface{}, *grpc.UnaryServerInfo, grpc.UnaryHandler) (interface{}, error) {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if info.FullMethod == "/nakama.console.Console/Authenticate" {
			// Skip authentication check for Login endpoint.
			return handler(ctx, req)
		}
		if info.FullMethod == "/nakama.console.Console/AuthenticateMFASetup" {
			return handler(ctx, req)
		}
		if info.FullMethod == "/nakama.console.Console/AuthenticateLogout" {
			return handler(ctx, req)
		}
		if info.FullMethod == "/nakama.console.Console/AuthenticatePasswordChange" {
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

		ctx, err := checkAuth(ctx, logger, config, auth[0], info.FullMethod, sessionCache, loginAttmeptCache)
		if err != nil {
			return nil, err
		}

		return handler(ctx, req)
	}
}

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
				// Admin password does not match.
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
		// Basic authentication successful.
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
			// Token verification failed.
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		id, uname, email, userAcl, exp, ok, err := parseConsoleToken([]byte(config.GetConsole().SigningKey), tokenStr)
		if err != nil {
			logger.Error("Failed to parse token console jwt token.", zap.Error(err))
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		if !ok || !token.Valid {
			// The token or its claims are invalid.
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		if exp <= time.Now().UTC().Unix() {
			// Token expired.
			return ctx, status.Error(codes.Unauthenticated, "Token invalid.")
		}
		userId, err := uuid.FromString(id)
		if err != nil {
			// Malformed id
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

func checkAuthCustom(r *http.Request, logger *zap.Logger, config Config, auth, method, path string, sessionCache SessionCache, loginAttemptCache LoginAttemptCache) (*http.Request, bool, int, string) {
	const basicPrefix = "Basic "
	const bearerPrefix = "Bearer "

	if strings.HasPrefix(auth, basicPrefix) {
		// Basic authentication.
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
				// Admin password does not match.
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
		// Basic authentication successful.
		return r.WithContext(ctx), true, 0, ""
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
			// Token verification failed.
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		id, uname, email, userAcl, exp, ok, err := parseConsoleToken([]byte(config.GetConsole().SigningKey), tokenStr)
		if err != nil {
			logger.Error("Failed to parse token console jwt token.", zap.Error(err))
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		if !ok || !token.Valid {
			// The token or its claims are invalid.
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		if exp <= time.Now().UTC().Unix() {
			// Token expired.
			return r, false, http.StatusUnauthorized, `{"error":"Token invalid.","message":"Token invalid.","code":16}`
		}
		userId, err := uuid.FromString(id)
		if err != nil {
			// Malformed id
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

// customHTTPAuthHandler wraps an HTTP handler with console auth checks for custom routes.
func (s *ConsoleServer) customHTTPAuthHandler(path string, methods []string, handler func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request) {
	var method string
	if len(methods) == 1 {
		method = methods[0]
	}
	return func(w http.ResponseWriter, r *http.Request) {
		r, success, code, message := checkAuthCustom(r, s.logger, s.config, r.Header.Get("Authorization"), method, path, s.sessionCache, s.loginAttemptCache)
		if !success {
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(code)
			_, err := w.Write([]byte(message))
			if err != nil {
				s.logger.Debug("Error writing response to client", zap.Error(err))
			}
			return
		}

		handler(w, r)
	}
}

// customHTTPAuditLogHandler wraps an HTTP handler to record successful operations in the audit log.
func (s *ConsoleServer) customHTTPAuditLogHandler(path string, methods []string, handler func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request) {
	var method string
	if len(methods) == 1 {
		method = methods[0]
	}
	return func(w http.ResponseWriter, r *http.Request) {
		// Read the body so we can later write it to the audit log.
		originalBody, err := io.ReadAll(r.Body)
		if err != nil {
			s.logger.Error("Error reading request body", zap.Error(err))

			w.Header().Set("content-type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			if _, err = w.Write(internalServerErrorBytes); err != nil {
				s.logger.Debug("Error writing response to client", zap.Error(err))
			}
			return
		}
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(originalBody))

		sw := &statusCheckResponseWriter{w: w}

		handler(sw, r)

		// If operation was successful, note it in the audit log.
		if sw.statusCode >= 200 && sw.statusCode < 300 {
			consoleHttpAuditLogInterceptor(r.Context(), s.logger, s.db, method, path, originalBody)
		}
	}
}

// customHTTPMuxParamsHandler copies gorilla/mux path variables into the request's native path values.
func customHTTPMuxParamsHandler(handler func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		for k, v := range mux.Vars(r) {
			r.SetPathValue(k, v)
		}
		handler(w, r)
	}
}

package middleware

import (
	"context"
	"net/http"
	"strings"

	"github.com/golang-jwt/jwt/v5"

	"gateway/config"
)

type contextKey string

const (
	ClaimsContextKey contextKey = "jwt_claims"
)

type JWTAuth struct {
	secretKey []byte
	issuer    string
	skipPaths map[string]bool
}

func NewJWTAuth(cfg config.JWTConfig) *JWTAuth {
	skip := map[string]bool{
		"/healthz":  true,
		"/login":    true,
		"/register": true,
	}
	return &JWTAuth{
		secretKey: []byte(cfg.SecretKey),
		issuer:    cfg.Issuer,
		skipPaths: skip,
	}
}

func (a *JWTAuth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.skipPaths[r.URL.Path] {
			next.ServeHTTP(w, r)
			return
		}

		tokenStr := a.extractToken(r)
		if tokenStr == "" {
			http.Error(w, `{"error":"missing authorization token"}`, http.StatusUnauthorized)
			return
		}

		claims, err := a.parseToken(tokenStr)
		if err != nil {
			http.Error(w, `{"error":"invalid token: `+err.Error()+`"}`, http.StatusUnauthorized)
			return
		}

		ctx := context.WithValue(r.Context(), ClaimsContextKey, claims)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (a *JWTAuth) extractToken(r *http.Request) string {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return ""
	}

	parts := strings.SplitN(authHeader, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func (a *JWTAuth) parseToken(tokenStr string) (jwt.MapClaims, error) {
	token, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, jwt.ErrSignatureInvalid
		}
		return a.secretKey, nil
	})
	if err != nil {
		return nil, err
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok || !token.Valid {
		return nil, jwt.ErrTokenInvalidClaims
	}

	if a.issuer != "" {
		if iss, ok := claims["iss"].(string); !ok || iss != a.issuer {
			return nil, jwt.ErrTokenInvalidIssuer
		}
	}

	return claims, nil
}

func GetClaimsFromContext(ctx context.Context) jwt.MapClaims {
	if claims, ok := ctx.Value(ClaimsContextKey).(jwt.MapClaims); ok {
		return claims
	}
	return nil
}

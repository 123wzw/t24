package middleware

import (
	"context"
	"strings"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type GRPCJWTAuth struct {
	secretKey []byte
	issuer    string
	skipMethods map[string]bool
}

func NewGRPCJWTAuth(secretKey, issuer string) *GRPCJWTAuth {
	return &GRPCJWTAuth{
		secretKey: []byte(secretKey),
		issuer:    issuer,
		skipMethods: map[string]bool{
			"/grpc.health.v1.Health/Check":  true,
			"/grpc.health.v1.Health/Watch":  true,
		},
	}
}

func (a *GRPCJWTAuth) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if a.skipMethods[info.FullMethod] {
			return handler(srv, ss)
		}

		claims, err := a.authenticate(ss.Context())
		if err != nil {
			return err
		}

		ctx := context.WithValue(ss.Context(), ClaimsContextKey, claims)

		wrapped := &wrappedServerStream{
			ServerStream: ss,
			ctx:          ctx,
		}

		return handler(srv, wrapped)
	}
}

func (a *GRPCJWTAuth) authenticate(ctx context.Context) (jwt.MapClaims, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.Unauthenticated, "missing metadata")
	}

	values := md.Get("authorization")
	if len(values) == 0 {
		return nil, status.Errorf(codes.Unauthenticated, "missing authorization token")
	}

	tokenStr := strings.TrimSpace(values[0])
	if strings.HasPrefix(strings.ToLower(tokenStr), "bearer ") {
		tokenStr = strings.TrimSpace(tokenStr[7:])
	}

	token, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, jwt.ErrSignatureInvalid
		}
		return a.secretKey, nil
	})
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "invalid token: %v", err)
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok || !token.Valid {
		return nil, status.Errorf(codes.Unauthenticated, "invalid token claims")
	}

	if a.issuer != "" {
		if iss, ok := claims["iss"].(string); !ok || iss != a.issuer {
			return nil, status.Errorf(codes.Unauthenticated, "invalid token issuer")
		}
	}

	return claims, nil
}

type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}

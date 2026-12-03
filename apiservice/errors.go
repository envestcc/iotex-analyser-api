package apiservice

import (
	"context"
	"errors"
	"log"
	"net/http"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// internalErrorMessage is what callers see in place of any internal failure.
const internalErrorMessage = "internal error"

// sanitizeError decides what a caller may learn about a failed call.
//
// Errors a handler built deliberately for the caller -- a gRPC status with a
// code such as InvalidArgument or NotFound -- pass through unchanged. Anything
// else (database driver errors, wrapped internals, SQL text) is replaced with
// codes.Internal and a generic message, and the original error is logged with
// the method name for operators. Statuses that themselves say Internal,
// Unknown or DataLoss are treated the same way, because their text is as
// likely to be a formatted internal error as an intentional message;
// Unavailable keeps its code but loses its text, since it usually carries an
// upstream address.
func sanitizeError(method string, err error) error {
	if err == nil {
		return nil
	}
	// Type-assert rather than errors.As: a status buried inside another error
	// would otherwise surface together with the wrapper's text.
	if se, ok := err.(interface{ GRPCStatus() *status.Status }); ok {
		st := se.GRPCStatus()
		switch st.Code() {
		case codes.Internal, codes.Unknown, codes.DataLoss:
			// fall through to the generic reply below
		case codes.Unavailable:
			log.Printf("grpc %q: %v", method, err)
			return status.Error(codes.Unavailable, "service unavailable")
		default:
			return err
		}
	} else if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "request canceled")
	} else if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "request timed out")
	}
	log.Printf("grpc %q: %v", method, err)
	return status.Error(codes.Internal, internalErrorMessage)
}

// errorSanitizingUnaryInterceptor applies sanitizeError to every unary call.
func errorSanitizingUnaryInterceptor(
	ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
) (interface{}, error) {
	resp, err := handler(ctx, req)
	if err != nil {
		return nil, sanitizeError(info.FullMethod, err)
	}
	return resp, nil
}

// errorSanitizingStreamInterceptor applies sanitizeError to every streaming
// call. It must sit outside the stream recovery interceptor so a recovered
// panic is sanitized like any other error.
func errorSanitizingStreamInterceptor(
	srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler,
) error {
	return sanitizeError(info.FullMethod, handler(srv, ss))
}

// gatewayErrorHandler is the REST counterpart. The grpc-gateway handlers are
// registered against the service implementations directly, so REST calls do
// not pass through the gRPC server's interceptors and need the same treatment
// here before the error is rendered.
func gatewayErrorHandler(
	ctx context.Context, mux *runtime.ServeMux, m runtime.Marshaler, w http.ResponseWriter, r *http.Request, err error,
) {
	method := r.Method + " " + r.URL.Path
	runtime.DefaultHTTPErrorHandler(ctx, mux, m, w, r, sanitizeError(method, err))
}

// recoverHTTP turns a panic in an HTTP handler into a generic 500 and logs it.
func recoverHTTP(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if p := recover(); p != nil && p != http.ErrAbortHandler {
				log.Printf("http %q: panic: %v", r.Method+" "+r.URL.Path, p)
				http.Error(w, internalErrorMessage, http.StatusInternalServerError)
			}
		}()
		h.ServeHTTP(w, r)
	})
}

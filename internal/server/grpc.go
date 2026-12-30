package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/controlpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/longrunningpb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/storagepb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// The gRPC API is a translation layer: a request becomes a call of the JSON API
// method with the same purpose, so both validate and behave alike.

type grpcStorage struct {
	storagepb.UnimplementedStorageServer
	*Server
}

type grpcControl struct {
	controlpb.UnimplementedStorageControlServer
	*Server
}

func (s *Server) newGRPC() *grpc.Server {
	g := grpc.NewServer(
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			res, err := h(ctx, req)
			if err == nil {
				err = headerMask(ctx, res)
			}
			return res, rpcError(err)
		}),
		grpc.StreamInterceptor(func(srv any, st grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return rpcError(h(srv, st))
		}))
	storagepb.RegisterStorageServer(g, grpcStorage{Server: s})
	controlpb.RegisterStorageControlServer(g, grpcControl{Server: s})
	longrunningpb.RegisterOperationsServer(g, grpcOperations{Server: s})
	return g
}

// headerMask applies the field mask that Google APIs take for any response.
func headerMask(ctx context.Context, res any) error {
	md, _ := metadata.FromIncomingContext(ctx)
	v := strings.Join(md["x-goog-fieldmask"], ",")
	if v == "" {
		return nil
	}
	return readMask(res.(proto.Message), &fieldmaskpb.FieldMask{Paths: strings.Split(v, ",")})
}

func isGRPC(r *http.Request) bool {
	return r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc")
}

// rpcCode maps the status of the JSON API. Failed *NotMatch conditions are ABORTED.
func rpcCode(httpStatus int) codes.Code {
	switch httpStatus {
	case 304, 409:
		return codes.Aborted
	case 400:
		return codes.InvalidArgument
	case 401:
		return codes.Unauthenticated
	case 403:
		return codes.PermissionDenied
	case 404, 410:
		return codes.NotFound
	case 408, 504:
		return codes.DeadlineExceeded
	case 412:
		return codes.FailedPrecondition
	case 416:
		return codes.OutOfRange
	case 429:
		return codes.ResourceExhausted
	case 499:
		return codes.Canceled
	case 501:
		return codes.Unimplemented
	case 502, 503:
		return codes.Unavailable
	}
	return codes.Internal
}

func rpcError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	e := asError(err)
	code := rpcCode(e.Code)
	switch e.XMLCode {
	case "BucketAlreadyExists", "BucketAlreadyOwnedByYou", "FolderAlreadyExists":
		code = codes.AlreadyExists
	case "BucketNotEmpty", "FolderNotEmpty", "Conflict":
		code = codes.FailedPrecondition
	}
	return status.Error(code, e.Message)
}

// serveGRPC handles calls. Faults match on the method and the routing header all
// clients send: /google.storage.v2.Storage/GetObject?bucket=projects/_/buckets/b
func (s *Server) serveGRPC(w http.ResponseWriter, r *http.Request) {
	target := r.URL.Path
	if p, err := url.QueryUnescape(r.Header.Get("X-Goog-Request-Params")); err == nil {
		target += "?" + p
	}
	if f := s.takeFault(r.Method, target); f != nil {
		if f.Status != 0 {
			h := w.Header()
			h.Set("Content-Type", "application/grpc")
			h.Set("Grpc-Status", fmt.Sprint(int(rpcCode(f.Status))))
			h.Set("Grpc-Message", "Fault injected by a test.")
			w.WriteHeader(http.StatusOK)
			return
		}
		w = &truncatedWriter{w, f.Truncate}
	}
	s.grpc.ServeHTTP(w, r)
}

// rpc describes the JSON API call for a gRPC request.
type rpc struct {
	s         *Server
	ctx       context.Context
	vars      map[string]string
	query     url.Values
	header    http.Header
	put       bool       // full update instead of a patch
	clear     [][]string // fields replaced as a whole by a patch
	etag      string     // required for an update
	overwrite bool       // see call
	err       error      // first problem of the request
}

func (s *Server) rpc(ctx context.Context) *rpc {
	return &rpc{s: s, ctx: ctx, vars: map[string]string{}, query: url.Values{}, header: http.Header{}}
}

func (r *rpc) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

// bucket sets a path parameter from "projects/_/buckets/{bucket}".
func (r *rpc) bucket(param, resource string) *rpc {
	name, rest := splitResource(resource)
	if name == "" || rest != "" {
		r.fail(store.Invalid("Invalid bucket resource name %q, expected projects/_/buckets/{bucket}.", resource))
	}
	r.vars[param] = name
	return r
}

// splitResource cuts "projects/_/buckets/{bucket}[/{rest}]".
func splitResource(resource string) (bucket, rest string) {
	p := strings.SplitN(resource, "/", 5)
	if len(p) < 4 || p[0] != "projects" || p[2] != "buckets" {
		return "", ""
	}
	if len(p) == 5 {
		rest = p[4]
	}
	return p[3], rest
}

// child sets the parameters from "projects/_/buckets/{bucket}/{collection}/{name}".
func (r *rpc) child(param, collection, resource string) *rpc {
	bucket, rest := splitResource(resource)
	name, ok := strings.CutPrefix(rest, collection+"/")
	if !ok || bucket == "" || name == "" {
		r.fail(store.Invalid("Invalid resource name %q, expected projects/_/buckets/{bucket}/%s/{name}.", resource, collection))
	}
	r.vars["bucket"], r.vars[param] = bucket, name
	return r
}

func (r *rpc) name(param, name string) *rpc {
	if name == "" {
		r.fail(store.Required("Required"))
	}
	r.vars[param] = name
	return r
}

// set adds a query parameter unless it has the zero value.
func (r *rpc) set(param string, v any) *rpc {
	switch v {
	case "", int32(0), int64(0), false:
	default:
		r.query.Set(param, fmt.Sprint(v))
	}
	return r
}

// conds copies the if_* preconditions; the JSON API has the same names.
func (r *rpc) conds(req proto.Message) *rpc {
	req.ProtoReflect().Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if strings.HasPrefix(string(f.Name()), "if_") {
			r.query.Set(f.JSONName(), v.String())
		}
		return true
	})
	return r
}

func (r *rpc) key(prefix, algorithm string, key, sha []byte) *rpc {
	if algorithm != "" || len(key) > 0 || len(sha) > 0 {
		r.header.Set(prefix+"Encryption-Algorithm", algorithm)
		r.header.Set(prefix+"Encryption-Key", base64.StdEncoding.EncodeToString(key))
		r.header.Set(prefix+"Encryption-Key-Sha256", base64.StdEncoding.EncodeToString(sha))
	}
	return r
}

func (r *rpc) common(p *storagepb.CommonObjectRequestParams) *rpc {
	return r.key("X-Goog-", p.GetEncryptionAlgorithm(), p.GetEncryptionKeyBytes(), p.GetEncryptionKeySha256Bytes())
}

// call prepares the JSON API call without running it.
func (r *rpc) call(method string, body map[string]any) (*call, error) {
	if r.err != nil {
		return nil, r.err
	}
	m := r.s.doc.Method(method)
	if err := m.CheckQuery(r.query); err != nil {
		return nil, err
	}
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req := &http.Request{Method: m.HTTPMethod, URL: &url.URL{}, Header: r.header, Host: "localhost", Body: io.NopCloser(bytes.NewReader(data))}
	if md, _ := metadata.FromIncomingContext(r.ctx); len(md[":authority"]) > 0 {
		req.Host = md[":authority"][0]
	}
	if r.put {
		req.Method = http.MethodPut
	}
	return &call{Server: r.s, w: &recorder{h: http.Header{}}, r: req.WithContext(r.ctx), m: m, v: r.vars, q: r.query, clear: r.clear, etag: r.etag, overwrite: r.overwrite}, nil
}

// do runs the call and returns the JSON resource.
func (r *rpc) do(method string, body map[string]any) (map[string]any, error) {
	c, err := r.call(method, body)
	if err != nil {
		return nil, err
	}
	res, err := handlers[method](c)
	if err != nil {
		return nil, err
	}
	m, _ := res.(map[string]any)
	return m, nil
}

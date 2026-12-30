package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Clients whose traffic is watched or changed on its way.

type transport func(*http.Request) (*http.Response, error)

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) { return t(r) }

func overHTTPTransport(ctx context.Context, t transport, opts ...option.ClientOption) *storage.Client {
	return must(connect(ctx, append(opts, option.WithHTTPClient(&http.Client{Transport: t}))...))
}

func dial(ctx context.Context, o grpc.DialOption, opts ...option.ClientOption) *storage.Client {
	return must(connect(ctx, append(opts, option.WithGRPCDialOption(o))...))
}

// counted returns a client that counts its requests.
func counted(ctx context.Context, n *atomic.Int64) *storage.Client {
	if overGRPC {
		return dial(ctx, grpc.WithChainStreamInterceptor(func(ctx context.Context, d *grpc.StreamDesc, cc *grpc.ClientConn, method string, open grpc.Streamer, o ...grpc.CallOption) (grpc.ClientStream, error) {
			n.Add(1)
			return open(ctx, d, cc, method, o...)
		}))
	}
	return overHTTPTransport(ctx, func(r *http.Request) (*http.Response, error) {
		n.Add(1)
		return http.DefaultTransport.RoundTrip(r)
	})
}

// smallRewrites returns a client that limits every rewrite call to 1 MiB.
func smallRewrites(ctx context.Context) *storage.Client {
	if overGRPC {
		return dial(ctx, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, res any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, o ...grpc.CallOption) error {
			if m := req.(proto.Message).ProtoReflect(); strings.HasSuffix(method, "/RewriteObject") {
				m.Set(m.Descriptor().Fields().ByName("max_bytes_rewritten_per_call"), protoreflect.ValueOfInt64(mb))
			}
			return invoke(ctx, method, req, res, cc, o...)
		}))
	}
	return overHTTPTransport(ctx, func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, "/rewriteTo/") {
			r = r.Clone(r.Context())
			r.URL.RawQuery += "&maxBytesRewrittenPerCall=1048576"
		}
		return http.DefaultTransport.RoundTrip(r)
	})
}

// damaged returns a client that receives "Jello" when the content is "hello".
func damaged(ctx context.Context, opts ...option.ClientOption) *storage.Client {
	if overGRPC {
		return dial(ctx, grpc.WithChainStreamInterceptor(func(ctx context.Context, d *grpc.StreamDesc, cc *grpc.ClientConn, method string, open grpc.Streamer, o ...grpc.CallOption) (grpc.ClientStream, error) {
			s, err := open(ctx, d, cc, method, o...)
			return damagedStream{s}, err
		}), opts...)
	}
	return overHTTPTransport(ctx, func(r *http.Request) (*http.Response, error) {
		res, err := http.DefaultTransport.RoundTrip(r)
		if err == nil {
			res.Body = struct {
				io.Reader
				io.Closer
			}{io.MultiReader(strings.NewReader("J"), io.NewSectionReader(strings.NewReader("hello"), 1, 4)), res.Body}
		}
		return res, err
	}, opts...)
}

type damagedStream struct{ grpc.ClientStream }

// RecvMsg gets undecoded messages, the SDK reads them with a codec of its own.
func (s damagedStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if b, ok := m.(*mem.BufferSlice); ok && err == nil {
		*b = mem.BufferSlice{mem.SliceBuffer(bytes.ReplaceAll(b.Materialize(), []byte("hello"), []byte("Jello")))}
	}
	return err
}

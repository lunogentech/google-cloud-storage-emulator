// Command suite runs cloud.google.com/go/storage against the emulator.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"strings"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const (
	project = "go-project"
	saFile  = "/fixtures/service-account.json"
	kmsKey  = "projects/p/locations/us/keyRings/r/cryptoKeys/k"
	mb      = 1 << 20
)

var (
	overGRPC = os.Getenv("MATRIX_TRANSPORT") == "grpc"
	prefix   = "go-" // of bucket names

	host = os.Getenv("STORAGE_EMULATOR_HOST")
	data = string(bytes.Repeat([]byte("0123456789abcdef"), 3*mb/16)) + "tail"

	client     *storage.Client // default configuration: finds the emulator by the variable, reads over the XML API
	jsonClient *storage.Client // reads over the JSON API
	bareClient *storage.Client // the variable has no scheme
	saClient   *storage.Client // without the variable: explicit endpoint and service account, always HTTP

	endpointClient *storage.Client // saClient, or its gRPC counterpart without credentials (they need TLS)

	sa struct {
		Email string `json:"client_email"`
		Key   string `json:"private_key"`
	}
)

func main() {
	ctx := context.Background()
	check(json.Unmarshal(must(os.ReadFile(saFile)), &sa))
	client = must(storage.NewClient(ctx))
	jsonClient = must(storage.NewClient(ctx, storage.WithJSONReads()))
	// NewClient reads the variable, so it can only be changed before the tests start.
	check(os.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(host, "http://")))
	bareClient = must(storage.NewClient(ctx))
	check(os.Unsetenv("STORAGE_EMULATOR_HOST"))
	measured = measuredClients(ctx) // the gRPC variable switches metrics off
	if overGRPC {                   // the same variables for the other transport, the tests need the last one
		prefix = "go-grpc-"
		endpointClient = must(connect(ctx, append(plaintext(), storage.WithDisabledClientMetrics())...))
		check(os.Setenv("STORAGE_EMULATOR_HOST_GRPC", strings.TrimPrefix(host, "http://")))
		bareClient = must(connect(ctx))
		check(os.Setenv("STORAGE_EMULATOR_HOST_GRPC", host))
		client = must(connect(ctx))
		jsonClient = client
	}
	saClient = must(storage.NewClient(ctx, option.WithEndpoint(host+"/storage/v1/"), option.WithAuthCredentialsFile(option.ServiceAccount, saFile)))
	check(os.Setenv("STORAGE_EMULATOR_HOST", host))
	if !overGRPC {
		endpointClient = saClient
	}

	info, _ := debug.ReadBuildInfo()
	for _, d := range info.Deps {
		if d.Path == "cloud.google.com/go/storage" {
			emit("sdk", map[string]string{"name": d.Path, "version": strings.TrimPrefix(d.Version, "v")})
		}
	}
	for m := range strings.Lines(string(must(os.ReadFile("/surface.txt")))) {
		emit("surface", strings.TrimSpace(m))
	}
	runAll()
}

// connect returns a client for the transport under test.
func connect(ctx context.Context, opts ...option.ClientOption) (*storage.Client, error) {
	if overGRPC {
		return storage.NewGRPCClient(ctx, opts...)
	}
	return storage.NewClient(ctx, opts...)
}

func bucket(ctx context.Context, name string, attrs *storage.BucketAttrs) *storage.BucketHandle {
	b := client.Bucket(prefix + name)
	check(b.Create(ctx, project, attrs))
	return b
}

func write(ctx context.Context, o *storage.ObjectHandle, content string, edit ...func(*storage.Writer)) (*storage.ObjectAttrs, error) {
	w := o.NewWriter(ctx)
	for _, e := range edit {
		e(w)
	}
	_, werr := io.WriteString(w, content)
	if err := w.Close(); err != nil {
		return nil, err
	}
	return w.Attrs(), werr
}

func put(ctx context.Context, o *storage.ObjectHandle, content string, edit ...func(*storage.Writer)) *storage.ObjectAttrs {
	return must(write(ctx, o, content, edit...))
}

func putAll(ctx context.Context, b *storage.BucketHandle, names ...string) {
	for _, n := range names {
		put(ctx, b.Object(n), "data")
	}
}

func slurp(r *storage.Reader, err error) (string, error) {
	if err != nil {
		return "", err
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	return string(b), err
}

func read(ctx context.Context, o *storage.ObjectHandle) (string, error) {
	return slurp(o.NewReader(ctx))
}

func get(ctx context.Context, o *storage.ObjectHandle) string { return must(read(ctx, o)) }

// via returns the object as seen by another client.
func via(c *storage.Client, o *storage.ObjectHandle) *storage.ObjectHandle {
	return c.Bucket(o.BucketName()).Object(o.ObjectName())
}

func exists(ctx context.Context, o *storage.ObjectHandle) bool {
	_, err := o.Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return false
	}
	check(err)
	return true
}

func collect[T any](next func() (T, error)) (all []T) {
	for {
		v, err := next()
		if err == iterator.Done {
			return all
		}
		all = append(all, must(v, err))
	}
}

// list returns the listed objects, and the common prefixes with a "prefix:" marker.
func list(ctx context.Context, b *storage.BucketHandle, q *storage.Query) []string {
	return names(collect(b.Objects(ctx, q).Next))
}

func names(objects []*storage.ObjectAttrs) (all []string) {
	for _, o := range objects {
		if o.Prefix != "" {
			all = append(all, "prefix:"+o.Prefix)
		} else {
			all = append(all, o.Name)
		}
	}
	return all
}

// do sends a plain HTTP request; headers are "Name: value".
func do(method, url, body string, headers ...string) (int, http.Header, string) {
	req := must(http.NewRequest(method, url, strings.NewReader(body)))
	for _, h := range headers {
		k, v, _ := strings.Cut(h, ":")
		if v = strings.TrimSpace(v); k == "Host" {
			req.Host = v
		}
		req.Header.Set(k, v)
	}
	res := must(http.DefaultClient.Do(req))
	defer res.Body.Close()
	return res.StatusCode, res.Header, string(must(io.ReadAll(res.Body)))
}

func fault(format string, args ...any) {
	code, _, body := do("POST", host+"/_emulator/faults", fmt.Sprintf(format, args...))
	assert(code == 204, "fault: HTTP %d %s", code, body)
}

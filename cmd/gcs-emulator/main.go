// Command gcs-emulator serves a local emulation of Google Cloud Storage.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/server"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func healthcheck() int {
	_, port, _ := net.SplitHostPort(env("GCS_EMULATOR_LISTEN", ":4443"))
	c := http.Client{Timeout: 3 * time.Second}
	res, err := c.Get("http://127.0.0.1:" + port + "/_emulator/health")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func run() error {
	softDelete, err := time.ParseDuration(env("GCS_EMULATOR_SOFT_DELETE", "168h"))
	if err != nil {
		return fmt.Errorf("GCS_EMULATOR_SOFT_DELETE: %w", err)
	}
	listen := flag.String("listen", env("GCS_EMULATOR_LISTEN", ":4443"), "listen address (GCS_EMULATOR_LISTEN)")
	data := flag.String("data", env("GCS_EMULATOR_DATA", ""), "directory for persistent data; empty keeps everything in memory (GCS_EMULATOR_DATA)")
	external := flag.String("external-url", env("GCS_EMULATOR_EXTERNAL_URL", ""), "base URL used in returned links; defaults to the request host (GCS_EMULATOR_EXTERNAL_URL)")
	domain := flag.String("domain", env("GCS_EMULATOR_DOMAIN", "localhost"), "enable <bucket>.<domain> virtual hosting (GCS_EMULATOR_DOMAIN)")
	buckets := flag.String("buckets", env("GCS_EMULATOR_BUCKETS", ""), "comma-separated buckets to create at startup (GCS_EMULATOR_BUCKETS)")
	seed := flag.String("seed", env("GCS_EMULATOR_SEED", ""), "directory whose <bucket>/<object> files are loaded at startup (GCS_EMULATOR_SEED)")
	flag.DurationVar(&softDelete, "soft-delete", softDelete, "default soft delete retention of new buckets, 0 disables (GCS_EMULATOR_SOFT_DELETE)")
	verbose := flag.Bool("verbose", env("GCS_EMULATOR_VERBOSE", "") == "true", "log every request (GCS_EMULATOR_VERBOSE)")
	flag.Parse()

	st, err := store.Open(store.Options{Dir: *data})
	if err != nil {
		return err
	}
	srv, err := server.New(st, server.Options{ExternalURL: *external, Domain: *domain, DefaultSoftDelete: softDelete})
	if err != nil {
		return err
	}
	for _, b := range strings.Split(*buckets, ",") {
		if b = strings.TrimSpace(b); b != "" {
			if err := srv.EnsureBucket(b); err != nil {
				return fmt.Errorf("create bucket %s: %w", b, err)
			}
		}
	}
	if *seed != "" {
		if err := loadSeed(srv, *seed); err != nil {
			return fmt.Errorf("seed: %w", err)
		}
	}

	var h http.Handler = srv
	if *verbose {
		h = logRequests(srv)
	}
	// gRPC needs HTTP/2, without TLS clients start with it right away.
	var proto http.Protocols
	proto.SetHTTP1(true)
	proto.SetUnencryptedHTTP2(true)
	hs := &http.Server{Addr: *listen, Handler: h, ReadHeaderTimeout: 30 * time.Second, Protocols: &proto}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				sc, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = hs.Shutdown(sc)
				return
			case <-t.C:
				srv.Maintain()
			}
		}
	}()
	slog.Info("gcs-emulator listening", "addr", *listen, "data", *data)
	if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func loadSeed(srv *server.Server, dir string) error {
	// The runtime image has no mime.types file.
	for ext, t := range map[string]string{".txt": "text/plain; charset=utf-8", ".csv": "text/csv; charset=utf-8", ".md": "text/markdown; charset=utf-8", ".gz": "application/gzip", ".zip": "application/zip"} {
		_ = mime.AddExtensionType(ext, t)
	}
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		bucket, object, nested := strings.Cut(filepath.ToSlash(rel), "/")
		if d.IsDir() {
			if !nested {
				return srv.EnsureBucket(bucket)
			}
			return nil
		}
		if !nested {
			return nil // stray file next to the bucket directories
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		return srv.SeedObject(bucket, object, mime.TypeByExtension(filepath.Ext(path)), f)
	})
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush is needed for gRPC streams.
func (w *statusWriter) Flush() { _ = http.NewResponseController(w.ResponseWriter).Flush() }

func (w *statusWriter) WriteHeader(c int) { w.code = c; w.ResponseWriter.WriteHeader(c) }

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{w, 200}
		next.ServeHTTP(sw, r)
		slog.Info("request", "method", r.Method, "uri", r.URL.RequestURI(), "status", sw.code, "duration", time.Since(start).Round(time.Microsecond))
	})
}

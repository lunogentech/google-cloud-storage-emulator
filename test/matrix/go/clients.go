package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/storage"
	"cloud.google.com/go/storage/experimental"
	"cloud.google.com/go/storage/transfermanager"
	"github.com/googleapis/gax-go/v2"
	"github.com/googleapis/gax-go/v2/apierror"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
)

// exporter counts the metrics it gets.
type exporter struct{ n atomic.Int64 }

func (*exporter) Temporality(metric.InstrumentKind) metricdata.Temporality {
	return metricdata.CumulativeTemporality
}
func (*exporter) Aggregation(k metric.InstrumentKind) metric.Aggregation {
	return metric.DefaultAggregationSelector(k)
}
func (e *exporter) Export(_ context.Context, m *metricdata.ResourceMetrics) error {
	for _, s := range m.ScopeMetrics {
		e.n.Add(int64(len(s.Metrics)))
	}
	return nil
}
func (*exporter) ForceFlush(context.Context) error { return nil }
func (*exporter) Shutdown(context.Context) error   { return nil }

var (
	metrics  = metric.NewManualReader()
	exported exporter
	measured []*storage.Client // write their metrics to metrics and exported
)

func measuredClients(ctx context.Context) (all []*storage.Client) {
	var asExporter metric.Exporter = &exported
	for _, opts := range [][]option.ClientOption{
		{experimental.WithMeterProvider(metric.NewMeterProvider(metric.WithReader(metrics)))},
		{experimental.WithMetricExporter(&asExporter), experimental.WithMetricInterval(time.Minute), experimental.WithOtelDebugMetrics()},
	} {
		if overGRPC {
			opts = append(opts, plaintext()...)
		} else {
			opts = append(opts, option.WithEndpoint(host+"/storage/v1/"), option.WithoutAuthentication())
		}
		all = append(all, must(connect(ctx, append(opts, option.WithUserAgent("matrix"), experimental.WithOtelMetrics(),
			experimental.WithReadStallTimeout(&experimental.ReadStallTimeoutConfig{Min: 5 * time.Second, TargetPercentile: 0.9}))...)))
	}
	return all
}

func init() {
	fast := storage.WithBackoff(gax.Backoff{Initial: 10 * time.Millisecond, Max: 50 * time.Millisecond, Multiplier: 2})

	overHTTP("not in the gRPC client (\"method is not currently supported\")", "notification.crud", func(ctx context.Context) {
		b := bucket(ctx, "notif", nil)
		want := storage.Notification{TopicProjectID: project, TopicID: "topic", ObjectNamePrefix: "p/", CustomAttributes: meta{"a": "b"},
			EventTypes: []string{storage.ObjectFinalizeEvent, storage.ObjectDeleteEvent}, PayloadFormat: storage.JSONPayload}
		n := must(b.AddNotification(ctx, &want))
		assert(n.ID != "", "no ID")
		want.ID = n.ID
		eq(*n, want)
		eq(must(b.Notifications(ctx)), map[string]*storage.Notification{n.ID: &want})
		check(b.DeleteNotification(ctx, n.ID))
		eq(len(must(b.Notifications(ctx))), 0)
		fails(b.DeleteNotification(ctx, n.ID), 404)
	}, "no method gets a single configuration, it is taken from the list")

	overHTTP("not in the gRPC client (\"method is not currently supported\")", "hmac.crud", func(ctx context.Context) {
		const mail = "go@x.iam.gserviceaccount.com"
		payer := storage.UserProjectForHMACKeys("payer-project")
		k := must(client.CreateHMACKey(ctx, project, mail, payer))
		eq([]any{len(k.Secret), k.State, k.ServiceAccountEmail, k.ProjectID}, []any{40, storage.Active, mail, project})
		assert(k.ID != "" && k.Etag != "" && !k.CreatedTime.IsZero() && !k.UpdatedTime.IsZero(), "%+v", k)
		h := client.HMACKeyHandle(project, k.AccessID)
		got := must(h.Get(ctx, payer))
		eq([]any{got.AccessID, got.Secret, got.State}, []any{k.AccessID, "", storage.Active})
		other := must(client.CreateHMACKey(ctx, project, mail))
		it := client.ListHMACKeys(ctx, project, storage.ForHMACKeyServiceAccountEmail(mail))
		it.PageInfo().MaxSize = 1
		eq(len(collect(it.Next)), 2)
		fails(h.Delete(ctx), 400)
		_, err := h.Update(ctx, storage.HMACKeyAttrsToUpdate{State: storage.Inactive, Etag: "stale"})
		fails(err, 412)
		eq(must(h.Update(ctx, storage.HMACKeyAttrsToUpdate{State: storage.Inactive, Etag: got.Etag})).State, storage.Inactive)
		check(h.Delete(ctx))
		left := collect(client.ListHMACKeys(ctx, project, storage.ForHMACKeyServiceAccountEmail(mail)).Next)
		assert(len(left) == 1 && left[0].AccessID == other.AccessID, "%+v", left)
		eq(len(collect(client.ListHMACKeys(ctx, project, storage.ForHMACKeyServiceAccountEmail(mail), storage.ShowDeletedHMACKeys()).Next)), 2)
	})

	overHTTP("not in the gRPC client (\"method is not currently supported\")", "project.service_account", func(ctx context.Context) {
		mail := must(client.ServiceAccount(ctx, project))
		assert(strings.Contains(mail, "@"), "%q", mail)
	})

	na("batch.requests", "no batch API in the storage package")

	// ---- transfer helpers ----

	na("transfer.upload_many", "transfermanager has only a Downloader")

	feature("transfer.download_many", func(ctx context.Context) {
		b := bucket(ctx, "tm-down", nil)
		for _, n := range []string{"dir/a", "dir/sub/b", "dir/skip.jpg", "other"} {
			put(ctx, b.Object(n), n)
		}
		dir := must(os.MkdirTemp("", ""))
		check(os.WriteFile(filepath.Join(dir, "a"), []byte("already here"), 0o600))
		var each atomic.Int64
		var all []transfermanager.DownloadOutput
		d := must(transfermanager.NewDownloader(client, transfermanager.WithCallbacks(), transfermanager.SkipIfExists(), transfermanager.WithWorkers(4)))
		check(d.DownloadDirectory(ctx, &transfermanager.DownloadDirectoryInput{
			Bucket: b.BucketName(), LocalDirectory: dir, Prefix: "dir/", StripPrefix: "dir/", MatchGlob: "dir/**[ab]",
			OnObjectDownload: func(*transfermanager.DownloadOutput) { each.Add(1) },
			Callback:         func(o []transfermanager.DownloadOutput) { all = o }}))
		must(d.WaitAndClose())
		assert(len(all) == 1 && all[0].Object == "dir/sub/b" && all[0].Err == nil && each.Load() == 1, "outputs %+v", all)
		eq(string(must(os.ReadFile(filepath.Join(dir, "sub/b")))), "dir/sub/b")
		eq(string(must(os.ReadFile(filepath.Join(dir, "a")))), "already here")
	})

	overGRPCOnly("transfer.chunked_upload", func(ctx context.Context) {
		b := bucket(ctx, "tm-parts", nil)
		content := strings.Repeat(data, 6) // more than two parts of the smallest size
		a := put(ctx, b.Object("o"), content, typed, func(w *storage.Writer) {
			w.EnableParallelUpload, w.ParallelUploadConfig = true, storage.ParallelUploadConfig{PartSize: 8 * mb, MaxConcurrency: 3}
		})
		eq([]any{a.Size, a.CRC32C, a.ComponentCount, a.ContentType}, []any{int64(len(content)), crc(content), int64(3), "a/b"})
		eq(get(ctx, b.Object("o")), content)
		eq(list(ctx, b, nil), []string{"o"}) // the parts are gone
	})

	feature("transfer.chunked_download", func(ctx context.Context) {
		b := bucket(ctx, "tm-ranges", &storage.BucketAttrs{VersioningEnabled: true})
		key := []byte(strings.Repeat("k", 32))
		o := b.Object("o").Key(key)
		gen := put(ctx, o, data).Generation
		put(ctx, o, "new")
		f := must(os.CreateTemp("", ""))
		d := must(transfermanager.NewDownloader(jsonClient, transfermanager.WithPartSize(mb), transfermanager.WithWorkers(4)))
		check(d.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
			Bucket: b.BucketName(), Object: "o", Destination: f, Generation: &gen, EncryptionKey: key, Conditions: &conditions{GenerationMatch: gen}}))
		check(d.DownloadObject(ctx, &transfermanager.DownloadObjectInput{Bucket: b.BucketName(), Object: "missing", Destination: transfermanager.NewDownloadBuffer(nil)}))
		res, err := d.WaitAndClose()
		is(err, storage.ErrObjectNotExist)
		eq(len(res), 2)
		check(f.Close())
		eq(string(must(os.ReadFile(f.Name()))), data)
	})

	// ---- client behaviour ----

	feature("client.emulator_env", func(ctx context.Context) {
		c := must(connect(ctx))
		b := c.Bucket(prefix + "env")
		check(b.Create(ctx, project, nil))
		put(ctx, b.Object("o"), "data")
		eq(get(ctx, b.Object("o")), "data")
		eq(get(ctx, via(bareClient, b.Object("o"))), "data") // STORAGE_EMULATOR_HOST=gcs:4443
		check(c.Close())
	})

	feature("client.endpoint_option", func(ctx context.Context) {
		b := endpointClient.Bucket(prefix + "endpoint")
		check(b.Create(ctx, project, nil))
		put(ctx, b.Object("o"), data, chunked)
		eq(get(ctx, b.Object("o")), data)

		for _, c := range measured {
			eq(get(ctx, via(c, b.Object("o"))), data)
			check(c.Close())
		}
		var m metricdata.ResourceMetrics
		check(metrics.Collect(ctx, &m))
		assert(len(m.ScopeMetrics) > 0 && exported.n.Load() > 0, "no client metrics: %d, %d", len(m.ScopeMetrics), exported.n.Load())
	})

	feature("client.error_details", func(ctx context.Context) {
		_, err := client.Bucket(prefix + "nope").Attrs(ctx)
		e := fails(err, 404)
		if overGRPC {
			var a *apierror.APIError
			assert(errors.As(err, &a) && a.GRPCStatus().Code() == codes.NotFound && strings.Contains(a.GRPCStatus().Message(), "does not exist"), "%#v", err)
			is(err, storage.ErrBucketNotExist)
			return
		}
		assert(len(e.Errors) == 1 && e.Errors[0].Reason == "notFound" && strings.Contains(e.Message, "does not exist"), "%+v", e)
		var a *apierror.APIError
		assert(errors.As(err, &a) && a.HTTPCode() == 404, "no apierror.APIError in %v", err)
		// Errors of the XML API carry the document.
		o := bucket(ctx, "xml-error", nil).Object("o")
		put(ctx, o, "x")
		_, err = read(ctx, o.If(conditions{GenerationMatch: 1}))
		assert(strings.Contains(fails(err, 412).Body, "<Code>PreconditionFailed</Code>"), "%v", err)
	})

	feature("client.retry", func(ctx context.Context) {
		b := bucket(ctx, "retry", nil).Retryer(fast)
		o := b.Object("retry-me")
		put(ctx, o, "data")
		down := func(method, path, rpc string) {
			if overGRPC {
				method, path = "POST", "Storage/"+rpc+"?bucket=projects/_/buckets/"+b.BucketName()
			}
			fault(`{"method":%q,"path":%q,"status":503,"times":2}`, method, path)
		}

		down("GET", "go-retry/o/retry-me", "GetObject")
		eq(must(o.Attrs(ctx)).Size, 4)
		down("GET", "/go-retry/retry-me", "ReadObject")
		eq(get(ctx, o), "data")
		down("POST", "go-retry/o?", "BidiWriteObject")
		put(ctx, b.Object("new").If(conditions{DoesNotExist: true}), "x")
		down("PUT", "go-retry/o?", "BidiWriteObject")
		put(ctx, b.Object("chunks"), data, chunked)
		eq(get(ctx, b.Object("chunks")), data)

		// Not idempotent without a precondition: repeated only on request.
		change := attrsUpdate{ContentType: "x/y"}
		down("PATCH", "go-retry/o/retry-me", "UpdateObject")
		_, err := o.Update(ctx, change)
		fails(err, 503)
		_, err = o.Retryer(storage.WithPolicy(storage.RetryNever)).Update(ctx, change)
		fails(err, 503)
		down("PATCH", "go-retry/o/retry-me", "UpdateObject")
		must(o.Retryer(storage.WithPolicy(storage.RetryAlways), storage.WithMaxRetryDuration(5*time.Second)).Update(ctx, change))

		down("GET", "go-retry/o/retry-me", "GetObject")
		_, err = b.Object("retry-me").Retryer(storage.WithMaxAttempts(2)).Attrs(ctx)
		fails(err, 503)
		assert(strings.Contains(err.Error(), "failed after 2 attempts"), "%v", err)

		c := must(connect(ctx))
		var seen []string
		c.SetRetry(fast, storage.WithErrorFuncWithContext(func(err error, r *storage.RetryContext) bool {
			seen = append(seen, fmt.Sprint(r.Operation, " ", r.Bucket, " ", r.Object, " ", r.Attempt))
			return storage.ShouldRetry(err)
		}))
		down("DELETE", "go-retry/o/retry-me", "DeleteObject")
		check(via(c, o).If(conditions{GenerationMatch: must(o.Attrs(ctx)).Generation}).Delete(ctx))
		eq(seen, []string{"DeleteObject " + b.BucketName() + " retry-me 1", "DeleteObject " + b.BucketName() + " retry-me 2"})
		// A custom function may retry other errors, here a 404.
		tries := 0
		_, err = b.Object("missing").Retryer(storage.WithErrorFunc(func(error) bool { tries++; return tries < 3 })).Attrs(ctx)
		is(err, storage.ErrObjectNotExist)
		eq(tries, 3)
	})

	feature("client.retry_download", func(ctx context.Context) {
		o := bucket(ctx, "retry-down", nil).Object("broken")
		put(ctx, o, data)
		paths := map[*storage.Client]string{client: "/go-retry-down/broken", jsonClient: "/go-retry-down/o/broken"}
		method := "GET"
		if overGRPC {
			method, paths = "POST", map[*storage.Client]string{client: "Storage/ReadObject?bucket=projects/_/buckets/" + o.BucketName()}
		}
		for c, path := range paths {
			fault(`{"method":%q,"path":%q,"truncate":%d}`, method, path, mb)
			eq(get(ctx, via(c, o)), data)
			fault(`{"method":%q,"path":%q,"truncate":%d}`, method, path, mb)
			eq(must(slurp(via(c, o).NewRangeReader(ctx, mb, 2*mb))), data[mb:3*mb])
		}
	})

	feature("client.concurrency", func(ctx context.Context) {
		var requests atomic.Int64
		c := counted(ctx, &requests)
		b := bucket(ctx, "parallel", nil)
		errs := make([]error, 20)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() {
				errs[i] = try(func() {
					o := via(c, b.Object(strconv.Itoa(i)))
					put(ctx, o, strconv.Itoa(i), chunked)
					eq(get(ctx, o), strconv.Itoa(i))
				})
			})
		}
		wg.Wait()
		check(errors.Join(errs...))
		eq(requests.Load(), 40)
	})
}

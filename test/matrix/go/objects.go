package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	control "cloud.google.com/go/storage/control/apiv2"
	"cloud.google.com/go/storage/control/apiv2/controlpb"
	"cloud.google.com/go/storage/dataflux"
	"cloud.google.com/go/storage/transfermanager"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

type (
	attrsUpdate = storage.ObjectAttrsToUpdate
	conditions  = storage.Conditions
	meta        = map[string]string
)

func crc(s string) uint32 { return crc32.Checksum([]byte(s), crc32.MakeTable(crc32.Castagnoli)) }

func md5sum(s string) []byte { sum := md5.Sum([]byte(s)); return sum[:] }

func gzipped(s string) string {
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	must(io.WriteString(w, s))
	check(w.Close())
	return b.String()
}

// chunked makes a resumable upload with the smallest chunks.
func chunked(w *storage.Writer) { w.ChunkSize = 256 << 10 }

// withContexts sets object contexts, given as keys and values.
func withContexts(kv ...string) *storage.ObjectContexts {
	c := &storage.ObjectContexts{Custom: map[string]storage.ObjectCustomContextPayload{}}
	for i := 0; i < len(kv); i += 2 {
		c.Custom[kv[i]] = storage.ObjectCustomContextPayload{Value: kv[i+1]}
	}
	return c
}

func init() {
	// ---- uploads ----

	feature("upload.bytes", func(ctx context.Context) {
		b := bucket(ctx, "up", nil)
		for _, chunkSize := range []int{16 * mb, 0} {
			o := b.Object("o")
			a := put(ctx, o, "hello", func(w *storage.Writer) { w.ChunkSize = chunkSize })
			eq([]any{a.Size, a.MD5, a.CRC32C, get(ctx, o)}, []any{int64(5), md5sum("hello"), crc("hello"), "hello"})
		}
	})

	feature("upload.empty", func(ctx context.Context) {
		o := bucket(ctx, "up-empty", nil).Object("o")
		eq(put(ctx, o, "").Size, 0)
		eq(get(ctx, o), "")
	})

	feature("upload.text_unicode", func(ctx context.Context) {
		b := bucket(ctx, "up-unicode", nil)
		name := "dir/ű név+100%?#&=日本.txt"
		o := b.Object(name)
		put(ctx, o, "szöveg")
		eq(list(ctx, b, nil), []string{name})
		eq(must(o.Attrs(ctx)).Name, name)
		eq(get(ctx, o), "szöveg")
		eq(get(ctx, via(jsonClient, o)), "szöveg")
		eq(must(b.Object("copy of "+name).CopierFrom(o).Run(ctx)).Size, 7)
	})

	na("upload.file", "no file upload helper, files are copied into a Writer with io.Copy (covered by upload.stream)")

	feature("upload.stream", func(ctx context.Context) {
		b := bucket(ctx, "up-stream", nil)
		path := filepath.Join(must(os.MkdirTemp("", "")), "f.txt")
		check(os.WriteFile(path, []byte(data), 0o600))
		for _, chunkSize := range []int{mb, 0} {
			o := b.Object("o")
			w := o.NewWriter(ctx)
			w.ChunkSize = chunkSize
			f := must(os.Open(path))
			eq(must(io.Copy(w, io.MultiReader(f, strings.NewReader("+more")))), int64(len(data)+5)) // the reader hides size and Seek
			check(errors.Join(f.Close(), w.Close()))
			eq(get(ctx, o), data+"+more")
			assert(strings.HasPrefix(w.Attrs().ContentType, "text/plain"), "sniffed content type %q", w.Attrs().ContentType)
		}
		w := b.Object("aborted").NewWriter(ctx)
		must(io.WriteString(w, data))
		boom := errors.New("boom")
		check(w.CloseWithError(boom))
		is(w.Close(), boom)
		eq(exists(ctx, b.Object("aborted")), false)
	})

	feature("upload.resumable_chunked", func(ctx context.Context) {
		b := bucket(ctx, "up-chunked", nil)
		for _, content := range []string{data, data[:2*mb]} {
			var progress []int64
			o := b.Object("o")
			a := put(ctx, o, content, func(w *storage.Writer) {
				w.ChunkSize = 1 // rounded up to 256 KiB
				w.ChunkRetryDeadline, w.ChunkTransferTimeout = 10*time.Second, 5*time.Second
				w.ContentType, w.Metadata = "a/b", meta{"k": "v"}
				w.ProgressFunc = func(n int64) { progress = append(progress, n) }
			})
			eq([]any{a.Size, a.ContentType, a.Metadata, a.CRC32C}, []any{int64(len(content)), "a/b", meta{"k": "v"}, crc(content)})
			assert(len(progress) >= len(content)/(256<<10)-1 && progress[0] == 256<<10 && slices.IsSorted(progress), "progress %v", progress)
			eq(get(ctx, o), content)
		}
	})

	na("upload.resume", "Writer has no session URI and cannot continue a session; NewWriterFromAppendableObject is for appendable gRPC objects, not for resumable uploads")
	na("upload.session_uri", "no method returns the session URI; only a signed POST URL with x-goog-resumable:start can be made, see signed.v4_resumable")

	feature("upload.metadata", func(ctx context.Context) {
		b := bucket(ctx, "up-meta", nil)
		when := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
		for _, chunkSize := range []int{16 * mb, 256 << 10} {
			o := b.Object("o")
			put(ctx, o, data[:mb], func(w *storage.Writer) {
				w.ChunkSize = chunkSize
				w.ContentType, w.CacheControl, w.ContentDisposition = "a/b", "no-cache", "inline"
				w.ContentEncoding, w.ContentLanguage, w.CustomTime, w.Metadata = "identity", "hu", when, meta{"k": "v", "ékezet": "ű"}
			})
			a := must(o.Attrs(ctx))
			eq([]any{a.ContentType, a.CacheControl, a.ContentDisposition, a.ContentEncoding, a.ContentLanguage, a.CustomTime.UTC(), a.Metadata},
				[]any{"a/b", "no-cache", "inline", "identity", "hu", when, meta{"k": "v", "ékezet": "ű"}})
		}
	})

	feature("upload.storage_class", func(ctx context.Context) {
		o := bucket(ctx, "up-class", nil).Object("o")
		put(ctx, o, "x", func(w *storage.Writer) { w.StorageClass = "COLDLINE" })
		eq(must(o.Attrs(ctx)).StorageClass, "COLDLINE")
	})

	feature("upload.predefined_acl", func(ctx context.Context) {
		b := bucket(ctx, "up-acl", nil)
		a := put(ctx, b.Object("o"), "x", func(w *storage.Writer) { w.PredefinedACL = "publicRead" })
		assert(slices.ContainsFunc(a.ACL, func(r storage.ACLRule) bool { return r.Entity == storage.AllUsers && r.Role == storage.RoleReader }), "%+v", a.ACL)
		a = put(ctx, b.Object("p"), "x", func(w *storage.Writer) {
			w.ACL = []storage.ACLRule{{Entity: "user-a@b.c", Role: storage.RoleReader}}
		})
		assert(hasEntity(a.ACL, "user-a@b.c"), "explicit ACL: %+v", a.ACL)
	})

	feature("upload.kms", func(ctx context.Context) {
		o := bucket(ctx, "up-kms", nil).Object("o")
		put(ctx, o, "x", func(w *storage.Writer) { w.KMSKeyName = kmsKey })
		key := must(o.Attrs(ctx)).KMSKeyName
		assert(strings.HasPrefix(key, kmsKey), "kmsKeyName %q", key)
	})

	feature("upload.checksum_ok", func(ctx context.Context) {
		b := bucket(ctx, "up-sum", nil)
		for _, chunkSize := range []int{16 * mb, mb, 0} {
			for i, set := range []func(*storage.Writer){
				func(w *storage.Writer) {}, // automatic CRC32C
				func(w *storage.Writer) { w.DisableAutoChecksum = true },
				func(w *storage.Writer) { w.MD5 = md5sum(data) },
				func(w *storage.Writer) { w.SendCRC32C, w.CRC32C = true, crc(data) },
			} {
				a := put(ctx, b.Object("o"), data, set, func(w *storage.Writer) { w.ChunkSize = chunkSize })
				assert(a.CRC32C == crc(data) && bytes.Equal(a.MD5, md5sum(data)), "chunk size %d, variant %d: %+v", chunkSize, i, a)
			}
		}
	})

	feature("upload.checksum_mismatch", func(ctx context.Context) {
		o := bucket(ctx, "up-badsum", nil).Object("o")
		for _, chunkSize := range []int{16 * mb, mb, 0} {
			for _, wrong := range []func(*storage.Writer){
				func(w *storage.Writer) { w.MD5 = md5sum("other") },
				func(w *storage.Writer) { w.SendCRC32C, w.CRC32C = true, crc("other") },
			} {
				_, err := write(ctx, o, data, wrong, func(w *storage.Writer) { w.ChunkSize = chunkSize })
				fails(err, 400)
				eq(exists(ctx, o), false)
			}
		}
	})

	feature("upload.precondition_create", func(ctx context.Context) {
		o := bucket(ctx, "up-create", nil).Object("o").If(conditions{DoesNotExist: true})
		put(ctx, o, "x")
		_, err := write(ctx, o, "y")
		fails(err, 412)
		_, err = write(ctx, o, data, chunked)
		fails(err, 412)
	})

	feature("upload.precondition_overwrite", func(ctx context.Context) {
		o := bucket(ctx, "up-cas", nil).Object("o")
		first := put(ctx, o, "1").Generation
		put(ctx, o.If(conditions{GenerationMatch: first}), "2")
		for _, c := range []conditions{{GenerationMatch: first}, {MetagenerationMatch: 9}} {
			_, err := write(ctx, o.If(c), "3")
			fails(err, 412)
		}
		eq(get(ctx, o), "2")
	})

	feature("upload.gzip", func(ctx context.Context) {
		o := bucket(ctx, "up-gzip", nil).Object("o")
		put(ctx, o, gzipped(data), func(w *storage.Writer) { w.ContentType, w.ContentEncoding = "text/plain", "gzip" })
		a := must(o.Attrs(ctx))
		eq(a.ContentEncoding, "gzip")
		assert(a.Size < int64(len(data)), "size %d", a.Size)
	}, "no compression option, compressed by the test")

	feature("upload.overwrite", func(ctx context.Context) {
		o := bucket(ctx, "up-over", nil).Object("o")
		first, second := put(ctx, o, "1").Generation, put(ctx, o, "2").Generation
		assert(second > first, "generations %d, %d", first, second)
		eq(get(ctx, o), "2")
	})

	// ---- downloads ----

	feature("download.bytes", func(ctx context.Context) {
		o := bucket(ctx, "down", nil).Object("o")
		a := put(ctx, o, data, func(w *storage.Writer) {
			w.ContentType, w.CacheControl, w.Metadata = "a/b", "no-store", meta{"key": "v"}
		})
		for _, c := range []*storage.Client{client, jsonClient} {
			r := must(via(c, o).NewReader(ctx))
			eq(r.Remain(), int64(len(data)))
			eq([]any{r.Attrs.Size, r.Attrs.ContentType, r.Attrs.Generation, r.Attrs.Metageneration, r.Attrs.CRC32C},
				[]any{a.Size, "a/b", a.Generation, int64(1), crc(data)})
			eq([]any{r.Size(), r.ContentType(), r.CacheControl(), r.ContentEncoding()}, []any{a.Size, "a/b", "no-store", ""})
			if overGRPC {
				eq(r.Metadata(), meta{"key": "v"})
			} else if c == client { // the JSON API does not send these
				assert(must(r.LastModified()).Sub(a.Updated).Abs() < 2*time.Second, "Last-Modified %v", r.Attrs.LastModified)
				eq(r.Metadata(), meta{"Key": "v"}) // the SDK returns canonical header names
			}
			eq(must(slurp(r, nil)), data)
			eq(r.Remain(), 0)
		}
	})

	feature("download.file", func(ctx context.Context) {
		b := bucket(ctx, "down-file", nil)
		put(ctx, b.Object("o"), data)
		f := must(os.CreateTemp("", ""))
		d := must(transfermanager.NewDownloader(client))
		check(d.DownloadObject(ctx, &transfermanager.DownloadObjectInput{Bucket: b.BucketName(), Object: "o", Destination: f}))
		res := must(d.WaitAndClose())
		eq([]any{len(res), res[0].Attrs.Size}, []any{1, int64(len(data))})
		check(f.Close())
		eq(string(must(os.ReadFile(f.Name()))), data)
	}, "through the transfermanager package")

	feature("download.stream", func(ctx context.Context) {
		o := bucket(ctx, "down-stream", nil).Object("o")
		put(ctx, o, data)
		r := must(o.NewReader(ctx))
		var got strings.Builder
		for buf := make([]byte, 100_000); ; {
			n, err := r.Read(buf)
			got.Write(buf[:n])
			if err == io.EOF {
				break
			}
			check(err)
		}
		check(r.Close())
		eq(got.String(), data)
		got.Reset()
		r = must(o.NewReader(ctx))
		eq(must(r.WriteTo(&got)), int64(len(data)))
		check(r.Close())
		eq(got.String(), data)
	})

	feature("download.range", func(ctx context.Context) {
		o := bucket(ctx, "down-range", nil).Object("o")
		put(ctx, o, "0123456789")
		for _, c := range []*storage.Client{client, jsonClient} {
			o := via(c, o)
			eq(must(slurp(o.NewRangeReader(ctx, 7, -1))), "789")
			eq(must(slurp(o.NewRangeReader(ctx, 0, 2))), "01")
			eq(must(slurp(o.NewRangeReader(ctx, 8, 100))), "89")
			r := must(o.NewRangeReader(ctx, 2, 3))
			eq([]int64{r.Attrs.StartOffset, r.Attrs.Size, r.Remain()}, []int64{2, 10, 3})
			eq(must(slurp(r, nil)), "234")
			r = must(o.NewRangeReader(ctx, 0, 0)) // a HEAD request over the XML API
			eq(must(slurp(r, nil)), "")
			eq(r.Attrs.Size, 10)
			_, err := o.NewRangeReader(ctx, 11, -1) // over gRPC, a read from the very end is empty
			fails(err, 416)
		}
	})

	feature("download.suffix", func(ctx context.Context) {
		o := bucket(ctx, "down-suffix", nil).Object("o")
		put(ctx, o, "0123456789")
		for _, c := range []*storage.Client{client, jsonClient} {
			r := must(via(c, o).NewRangeReader(ctx, -3, -1))
			eq(r.Attrs.StartOffset, 7)
			eq(must(slurp(r, nil)), "789")
			eq(must(slurp(via(c, o).NewRangeReader(ctx, -100, -1))), "0123456789")
		}
	})

	feature("download.chunked", func(ctx context.Context) {
		b := bucket(ctx, "down-chunked", nil)
		put(ctx, b.Object("o"), data)
		buf := transfermanager.NewDownloadBuffer(nil)
		d := must(transfermanager.NewDownloader(client, transfermanager.WithWorkers(1), transfermanager.WithPartSize(256<<10)))
		check(d.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
			Bucket: b.BucketName(), Object: "o", Destination: buf, Range: &transfermanager.DownloadRange{Offset: 5, Length: 2 * mb}}))
		must(d.WaitAndClose())
		eq(string(buf.Bytes()), data[5:5+2*mb])
		must(buf.WriteAt([]byte("end"), 2*mb))
		eq(string(buf.Bytes()[2*mb-1:]), data[2*mb+4:2*mb+5]+"end")
	}, "Reader cannot seek, the parts come from the transfermanager package")

	feature("download.generation", func(ctx context.Context) {
		o := bucket(ctx, "down-gen", &storage.BucketAttrs{VersioningEnabled: true}).Object("o")
		first := put(ctx, o, "old").Generation
		put(ctx, o, "new")
		eq(get(ctx, o.Generation(first)), "old")
		eq(get(ctx, via(jsonClient, o).Generation(first)), "old")
	})

	gz := func(w *storage.Writer) { w.ContentType, w.ContentEncoding = "text/plain", "gzip" }
	overHTTP("gRPC has no transcoding, the stored bytes are returned", "download.gzip_transcoded", func(ctx context.Context) {
		o := bucket(ctx, "down-gz", nil).Object("o")
		put(ctx, o, gzipped(data), gz)
		for _, c := range []*storage.Client{client, jsonClient} {
			r := must(via(c, o).NewReader(ctx))
			eq([]any{r.Attrs.Decompressed, r.Remain()}, []any{true, int64(-1)})
			eq(must(slurp(r, nil)), data)
		}
	})

	feature("download.gzip_raw", func(ctx context.Context) {
		o := bucket(ctx, "down-gzraw", nil).Object("o")
		put(ctx, o, gzipped(data), gz)
		r := must(o.ReadCompressed(true).NewReader(ctx))
		eq([]any{r.Attrs.Decompressed, r.Attrs.ContentEncoding, r.Attrs.Size}, []any{false, "gzip", int64(len(gzipped(data)))})
		eq(must(slurp(r, nil)), gzipped(data))
	}, "over the XML API; with WithJSONReads the SDK refuses its own Accept-Encoding header")

	feature("download.checksum", func(ctx context.Context) {
		o := bucket(ctx, "down-sum", nil).Object("o")
		put(ctx, o, "hello")
		clients := map[*storage.Client][]option.ClientOption{client: {storage.WithXMLReads()}, jsonClient: {storage.WithJSONReads()}}
		if overGRPC {
			clients = map[*storage.Client][]option.ClientOption{client: nil, bareClient: {storage.WithGRPCBidiReads()}}
		}
		for good, opt := range clients {
			bad := damaged(ctx, opt...)
			eq(get(ctx, via(good, o)), "hello")
			_, err := read(ctx, via(bad, o))
			assert(err != nil && strings.Contains(err.Error(), "bad CRC on"), "damaged download: %v", err)
			eq(must(slurp(via(bad, o).NewReader(ctx, storage.WithDisableReaderChecksum()))), "Jello")
		}
	})

	feature("download.precondition", func(ctx context.Context) {
		o := bucket(ctx, "down-cond", nil).Object("o")
		gen := put(ctx, o, "data").Generation
		for _, c := range []*storage.Client{client, jsonClient} {
			o := via(c, o)
			eq(get(ctx, o.If(conditions{GenerationMatch: gen, MetagenerationMatch: 1})), "data")
			for _, stale := range []conditions{{GenerationMatch: 1}, {MetagenerationMatch: 9}, {DoesNotExist: true}} {
				_, err := read(ctx, o.If(stale))
				fails(err, 412)
			}
		}
		// Ignored by the SDK for reads over the XML API.
		for _, c := range []conditions{{GenerationNotMatch: gen}, {MetagenerationNotMatch: 1}} {
			_, err := read(ctx, via(jsonClient, o).If(c))
			fails(err, 304)
		}
	})

	feature("download.missing", func(ctx context.Context) {
		o := bucket(ctx, "down-missing", nil).Object("o")
		for _, c := range []*storage.Client{client, jsonClient} {
			_, err := via(c, o).NewReader(ctx)
			is(err, storage.ErrObjectNotExist)
		}
	})

	// ---- metadata ----

	feature("object.get", func(ctx context.Context) {
		o := bucket(ctx, "obj-get", nil).Object("o")
		gen := put(ctx, o, "data").Generation
		a := must(o.Attrs(ctx))
		eq([]any{a.Bucket, a.Name, a.Generation, a.Metageneration, a.Size, a.StorageClass}, []any{prefix + "obj-get", "o", gen, int64(1), int64(4), "STANDARD"})
		assert((a.Etag != "" || overGRPC) && !a.Updated.IsZero() && time.Since(a.Created).Abs() < time.Minute, "%+v", a)
		assert(overGRPC || strings.Contains(a.MediaLink, prefix+"obj-get/o/o?generation="), "mediaLink %q", a.MediaLink)
		assert(a.Owner != "" && len(a.ACL) > 0, "projection full: owner %q, ACL %+v", a.Owner, a.ACL)
	}, "ObjectAttrs has no ID, bucket, name and generation are asserted instead; no etag and mediaLink over gRPC")

	feature("object.exists", func(ctx context.Context) {
		b := bucket(ctx, "obj-exists", nil)
		putAll(ctx, b, "o")
		eq([]bool{exists(ctx, b.Object("o")), exists(ctx, b.Object("p"))}, []bool{true, false})
	}, "no exists method, Attrs returns ErrObjectNotExist")

	feature("object.update", func(ctx context.Context) {
		o := bucket(ctx, "obj-update", nil).Object("o")
		put(ctx, o, "data")
		must(o.Update(ctx, attrsUpdate{ContentType: "x/y", CacheControl: "no-store", ContentLanguage: "hu", ContentEncoding: "identity",
			ContentDisposition: "inline", Metadata: meta{"k": "v"}, PredefinedACL: "publicRead"}))
		a := must(o.Attrs(ctx))
		eq([]any{a.ContentType, a.CacheControl, a.ContentLanguage, a.ContentEncoding, a.ContentDisposition, a.Metadata, a.Metageneration},
			[]any{"x/y", "no-store", "hu", "identity", "inline", meta{"k": "v"}, int64(2)})
		assert(hasEntity(a.ACL, storage.AllUsers), "ACL %+v", a.ACL)
		a = must(o.Update(ctx, attrsUpdate{ContentType: "", CacheControl: "", ContentLanguage: "", ContentEncoding: "", ContentDisposition: "",
			ACL: []storage.ACLRule{{Entity: "user-a@b.c", Role: storage.RoleOwner}}}))
		eq([]any{a.CacheControl, a.ContentLanguage, a.ContentEncoding, a.ContentDisposition, a.Metadata, a.Metageneration}, []any{"", "", "", "", meta{"k": "v"}, int64(3)})
		assert(hasEntity(a.ACL, "user-a@b.c") && !hasEntity(a.ACL, storage.AllUsers), "ACL %+v", a.ACL)
	})

	feature("object.metadata_remove", func(ctx context.Context) {
		o := bucket(ctx, "obj-unset", nil).Object("o")
		put(ctx, o, "data", func(w *storage.Writer) { w.Metadata = meta{"a": "1", "b": "2"} })
		eq(must(o.Update(ctx, attrsUpdate{Metadata: meta{"b": "3"}})).Metadata, meta{"a": "1", "b": "3"})
		eq(must(o.Update(ctx, attrsUpdate{Metadata: meta{}})).Metadata, nil)
		eq(must(o.Update(ctx, attrsUpdate{Metadata: meta{"b": "3"}})).Metadata, meta{"b": "3"})
	}, "single keys cannot be removed: a metadata update merges, so everything is cleared and the rest set again")

	feature("object.precondition", func(ctx context.Context) {
		o := bucket(ctx, "obj-cond", nil).Object("o")
		gen := put(ctx, o, "data").Generation
		_, err := o.If(conditions{MetagenerationMatch: 9}).Update(ctx, attrsUpdate{ContentType: "x/y"})
		fails(err, 412)
		eq(must(o.Generation(gen).If(conditions{MetagenerationMatch: 1, GenerationMatch: gen}).Update(ctx, attrsUpdate{ContentType: "x/y"})).Metageneration, 2)
		_, err = o.If(conditions{MetagenerationNotMatch: 2}).Attrs(ctx)
		fails(err, 304)
		_, err = o.If(conditions{GenerationNotMatch: gen}).Attrs(ctx)
		fails(err, 304)
	})

	feature("object.storage_class", func(ctx context.Context) {
		o := bucket(ctx, "obj-class", nil).Object("o")
		put(ctx, o, "data", func(w *storage.Writer) { w.ContentType = "a/b" })
		c := o.CopierFrom(o)
		c.StorageClass, c.ContentType = "NEARLINE", "a/b"
		must(c.Run(ctx))
		eq(must(o.Attrs(ctx)).StorageClass, "NEARLINE")
		eq(get(ctx, o), "data")
	})

	feature("object.custom_time", func(ctx context.Context) {
		o := bucket(ctx, "obj-time", nil).Object("o")
		put(ctx, o, "data")
		when := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
		must(o.Update(ctx, attrsUpdate{CustomTime: when}))
		eq(must(o.Attrs(ctx)).CustomTime.UTC(), when)
		_, err := o.Update(ctx, attrsUpdate{CustomTime: when.Add(-day)})
		fails(err, 400)
	})

	feature("object.contexts", func(ctx context.Context) {
		o := bucket(ctx, "obj-ctx", nil).Object("o")
		put(ctx, o, "data", func(w *storage.Writer) { w.Contexts = withContexts("dept", "hr", "tier", "1") })
		values := func() meta {
			got := meta{}
			if c := must(o.Attrs(ctx)).Contexts; c != nil {
				for k, v := range c.Custom {
					assert(!v.CreateTime.IsZero() && !v.UpdateTime.IsZero(), "no times: %+v", v)
					got[k] = v.Value
				}
			}
			return got
		}
		eq(values(), meta{"dept": "hr", "tier": "1"})
		must(o.Update(ctx, attrsUpdate{Contexts: withContexts("dept", "it", "new", "2")}))
		eq(values(), meta{"dept": "it", "tier": "1", "new": "2"})
		if overGRPC {
			c := must(control.NewStorageControlClient(ctx, plaintext()...))
			full := must(c.ViewObjectFullContext(ctx, &controlpb.ViewObjectFullContextRequest{Name: "projects/_/buckets/" + o.BucketName() + "/objects/o", ContextKey: "dept"}))
			eq([]any{full.Type, full.Key, full.Value, full.CreateTime != nil}, []any{controlpb.ObjectFullContext_CUSTOM, "dept", "it", true})
			check(c.Close())
		}
		remove := &storage.ObjectContexts{Custom: map[string]storage.ObjectCustomContextPayload{"tier": {Delete: true}}}
		must(o.Update(ctx, attrsUpdate{Contexts: remove}))
		eq(values(), meta{"dept": "it", "new": "2"})
		must(o.Update(ctx, attrsUpdate{Contexts: withContexts()}))
		eq(values(), meta{})
	})

	feature("object.delete", func(ctx context.Context) {
		o := bucket(ctx, "obj-del", nil).Object("o")
		put(ctx, o, "data")
		check(o.Delete(ctx))
		eq(exists(ctx, o), false)
		is(o.Delete(ctx), storage.ErrObjectNotExist)
	})

	feature("object.delete_precondition", func(ctx context.Context) {
		o := bucket(ctx, "obj-delcond", nil).Object("o")
		gen := put(ctx, o, "data").Generation
		fails(o.If(conditions{GenerationMatch: 1}).Delete(ctx), 412)
		check(o.If(conditions{GenerationMatch: gen, MetagenerationMatch: 1}).Delete(ctx))
	})

	// ---- listing ----

	filled := func(ctx context.Context, name string, objects ...string) *storage.BucketHandle {
		b := bucket(ctx, name, nil)
		putAll(ctx, b, objects...)
		return b
	}

	var notes []string
	if overGRPC {
		notes = []string{"without the dataflux package: it cancels the slower of two listings, but does not recognise the gRPC code CANCELED and fails at random"}
	}
	feature("list.all", func(ctx context.Context) {
		b := filled(ctx, "ls", "b", "a/2", "a/1", "A", "dir/")
		eq(list(ctx, b, nil), []string{"A", "a/1", "a/2", "b", "dir/"})
		if overGRPC {
			return
		}
		lister := dataflux.NewLister(client, &dataflux.ListerInput{BucketName: b.BucketName(), Parallelism: 2, BatchSize: 2, SkipDirectoryObjects: true})
		defer lister.Close()
		var got []string
		for {
			batch, err := lister.NextBatch(ctx)
			got = append(got, names(batch)...)
			if err == iterator.Done {
				break
			}
			check(err)
		}
		slices.Sort(got) // the parallel listing has no order
		eq(got, []string{"A", "a/1", "a/2", "b"})
	}, notes...)

	feature("list.prefix", func(ctx context.Context) {
		eq(list(ctx, filled(ctx, "ls-prefix", "a/1", "a/2", "b"), &storage.Query{Prefix: "a/"}), []string{"a/1", "a/2"})
	})

	feature("list.delimiter", func(ctx context.Context) {
		eq(list(ctx, filled(ctx, "ls-delim", "a/1", "a/2", "b", "c/d/e"), &storage.Query{Delimiter: "/"}), []string{"b", "prefix:a/", "prefix:c/"})
	})

	feature("list.trailing_delimiter", func(ctx context.Context) {
		b := filled(ctx, "ls-trail", "dir/", "dir/x", "z")
		eq(list(ctx, b, &storage.Query{Delimiter: "/", IncludeTrailingDelimiter: true}), []string{"dir/", "z", "prefix:dir/"})
	})

	feature("list.paged", func(ctx context.Context) {
		b := filled(ctx, "ls-page", "a", "b", "c", "d", "e")
		it := b.Objects(ctx, nil)
		it.PageInfo().MaxSize = 2
		var got []string
		for range 2 {
			got = append(got, must(it.Next()).Name)
		}
		eq([]any{got, it.PageInfo().Remaining()}, []any{[]string{"a", "b"}, 0})
		rest := b.Objects(ctx, nil)
		rest.PageInfo().Token = it.PageInfo().Token
		eq(names(collect(rest.Next)), []string{"c", "d", "e"})
		var sizes []int
		for pager := iterator.NewPager(b.Objects(ctx, nil), 2, ""); ; {
			var page []*storage.ObjectAttrs
			token := must(pager.NextPage(&page))
			if sizes = append(sizes, len(page)); token == "" {
				break
			}
		}
		eq(sizes, []int{2, 2, 1})
	})

	feature("list.offsets", func(ctx context.Context) {
		eq(list(ctx, filled(ctx, "ls-off", "a", "b", "c", "d", "e"), &storage.Query{StartOffset: "b", EndOffset: "d"}), []string{"b", "c"})
	})

	feature("list.glob", func(ctx context.Context) {
		eq(list(ctx, filled(ctx, "ls-glob", "a.txt", "d/b.txt", "d/c.jpg"), &storage.Query{MatchGlob: "**/*.txt"}), []string{"a.txt", "d/b.txt"})
	})

	feature("list.versions", func(ctx context.Context) {
		b := bucket(ctx, "ls-ver", &storage.BucketAttrs{VersioningEnabled: true})
		putAll(ctx, b, "o", "o")
		got := collect(b.Objects(ctx, &storage.Query{Versions: true}).Next)
		eq(names(got), []string{"o", "o"})
		assert(!got[0].Deleted.IsZero() && got[1].Deleted.IsZero() && got[0].Generation < got[1].Generation, "%+v", got)
	})

	feature("list.soft_deleted", func(ctx context.Context) {
		b := filled(ctx, "ls-soft", "o", "live")
		check(b.Object("o").Delete(ctx))
		got := collect(b.Objects(ctx, &storage.Query{SoftDeleted: true}).Next)
		eq(names(got), []string{"o"})
		assert(!got[0].SoftDeleteTime.IsZero() && got[0].HardDeleteTime.After(got[0].SoftDeleteTime), "%+v", got[0])
	})

	feature("list.fields", func(ctx context.Context) {
		b := filled(ctx, "ls-fields", "o")
		q := &storage.Query{}
		check(q.SetAttrSelection([]string{"Name", "Size"}))
		only := *must(b.Objects(ctx, q).Next())
		eq(len(only.MD5), 0)
		only.MD5 = nil
		eq(only, storage.ObjectAttrs{Name: "o", Size: 4})
		q = &storage.Query{Projection: storage.ProjectionNoACL}
		eq(q.Projection.String(), "noAcl")
		a := must(b.Objects(ctx, q).Next())
		assert(a.ACL == nil && a.Owner == "" && a.StorageClass != "", "projection noAcl: %+v", a)
		assert(len(must(b.Objects(ctx, nil).Next()).ACL) > 0, "projection full: no ACL")
	})

	feature("list.folders_as_prefixes", func(ctx context.Context) {
		b := hnsBucket(ctx, "ls-folders")
		code, _, body := do("POST", host+"/storage/v1/b/"+b.BucketName()+"/folders", `{"name":"empty/"}`, "Content-Type: application/json")
		assert(code == 200, "HTTP %d %s", code, body)
		eq(list(ctx, b, &storage.Query{Delimiter: "/", IncludeFoldersAsPrefixes: true}), []string{"prefix:empty/"})
	}, "the folder is created with a plain HTTP call, folders need the gRPC control client")

	feature("list.context_filter", func(ctx context.Context) {
		b := filled(ctx, "ls-ctx", "b")
		put(ctx, b.Object("a"), "x", func(w *storage.Writer) { w.Contexts = withContexts("k", "v") })
		eq(list(ctx, b, &storage.Query{Filter: `contexts."k"="v"`}), []string{"a"})
	})
}

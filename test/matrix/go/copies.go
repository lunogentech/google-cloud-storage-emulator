package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/storage"
)

func typed(w *storage.Writer) { w.ContentType, w.Metadata = "a/b", meta{"k": "v"} }

func init() {
	feature("copy.same_bucket", func(ctx context.Context) {
		b := bucket(ctx, "cp", nil)
		put(ctx, b.Object("o"), "x", typed)
		must(b.Object("c").CopierFrom(b.Object("o")).Run(ctx))
		a := must(b.Object("c").Attrs(ctx))
		eq([]any{get(ctx, b.Object("c")), a.Metadata, a.ContentType}, []any{"x", meta{"k": "v"}, "a/b"})
	})

	feature("copy.cross_bucket", func(ctx context.Context) {
		from, to := bucket(ctx, "cp-from", nil), bucket(ctx, "cp-to", &storage.BucketAttrs{Location: "EU"})
		put(ctx, from.Object("o"), "data")
		must(to.Object("o").CopierFrom(from.Object("o")).Run(ctx))
		eq(get(ctx, to.Object("o")), "data")
	})

	feature("copy.override_metadata", func(ctx context.Context) {
		b := bucket(ctx, "cp-meta", nil)
		put(ctx, b.Object("o"), "x", typed)
		c := b.Object("c").CopierFrom(b.Object("o"))
		c.ContentType, c.Metadata, c.CacheControl, c.PredefinedACL = "c/d", meta{"new": "2"}, "no-store", "publicRead"
		c.DestinationKMSKeyName = kmsKey
		must(c.Run(ctx))
		a := must(b.Object("c").Attrs(ctx))
		eq([]any{a.ContentType, a.Metadata, a.CacheControl}, []any{"c/d", meta{"new": "2"}, "no-store"})
		assert(hasEntity(a.ACL, storage.AllUsers) && strings.HasPrefix(a.KMSKeyName, kmsKey), "%+v", a)
	})

	feature("copy.precondition", func(ctx context.Context) {
		b := bucket(ctx, "cp-cond", nil)
		putAll(ctx, b, "o", "c")
		_, err := b.Object("c").If(conditions{DoesNotExist: true}).CopierFrom(b.Object("o")).Run(ctx)
		fails(err, 412)
		_, err = b.Object("d").CopierFrom(b.Object("o").If(conditions{GenerationMatch: 1})).Run(ctx)
		fails(err, 412)
		_, err = b.Object("d").CopierFrom(b.Object("o").If(conditions{MetagenerationMatch: 9})).Run(ctx)
		fails(err, 412)
		must(b.Object("d").If(conditions{DoesNotExist: true}).CopierFrom(b.Object("o").If(conditions{MetagenerationMatch: 1})).Run(ctx))
	})

	feature("copy.generation", func(ctx context.Context) {
		o := bucket(ctx, "cp-gen", &storage.BucketAttrs{VersioningEnabled: true}).Object("o")
		old := put(ctx, o, "old").Generation
		put(ctx, o, "new")
		must(o.CopierFrom(o.Generation(old)).Run(ctx))
		eq(get(ctx, o), "old")
	})

	feature("rewrite.multi_call", func(ctx context.Context) {
		c := intercepted(ctx, func(r *http.Request) (*http.Response, error) {
			if strings.Contains(r.URL.Path, "/rewriteTo/") {
				r = r.Clone(r.Context())
				r.URL.RawQuery += "&maxBytesRewrittenPerCall=1048576"
			}
			return http.DefaultTransport.RoundTrip(r)
		})
		b := bucket(ctx, "rewrite", nil)
		put(ctx, b.Object("o"), data, typed)
		dst := via(c, b.Object("c"))
		copier := func(token string, progress func(done, total uint64)) *storage.Copier {
			r := dst.CopierFrom(b.Object("o"))
			r.StorageClass, r.ContentType, r.RewriteToken, r.ProgressFunc = "NEARLINE", "a/b", token, progress
			return r
		}
		// The first copier is stopped after its first call, a second one continues with the token.
		first, cancel := context.WithCancel(ctx)
		defer cancel()
		interrupted := copier("", func(uint64, uint64) { cancel() })
		_, err := interrupted.Run(first)
		is(err, context.Canceled)
		assert(interrupted.RewriteToken != "", "no rewrite token")
		var steps []uint64
		a := must(copier(interrupted.RewriteToken, func(done, total uint64) {
			eq(total, uint64(len(data)))
			steps = append(steps, done)
		}).Run(ctx))
		eq(steps, []uint64{2 * mb, 3 * mb, uint64(len(data))})
		eq([]any{a.StorageClass, get(ctx, b.Object("c"))}, []any{"NEARLINE", data})
	}, "Copier.maxBytesRewrittenPerCall is not exported, a custom http.RoundTripper adds the parameter")

	feature("compose.basic", func(ctx context.Context) {
		b := bucket(ctx, "compose", nil)
		put(ctx, b.Object("1"), "a")
		put(ctx, b.Object("2"), "b")
		c := b.Object("c").ComposerFrom(b.Object("1"), b.Object("2"))
		c.ContentType, c.Metadata, c.StorageClass, c.PredefinedACL = "a/b", meta{"k": "v"}, "NEARLINE", "publicRead"
		c.SendCRC32C, c.CRC32C = true, crc("ab")
		must(c.Run(ctx))
		a := must(b.Object("c").Attrs(ctx))
		eq([]any{get(ctx, b.Object("c")), a.ComponentCount, a.MD5, a.CRC32C, a.ContentType, a.Metadata, a.StorageClass},
			[]any{"ab", int64(2), []byte{}, crc("ab"), "a/b", meta{"k": "v"}, "NEARLINE"})
		assert(hasEntity(a.ACL, storage.AllUsers), "ACL %+v", a.ACL)
		c = b.Object("wrong").ComposerFrom(b.Object("1"), b.Object("2"))
		c.SendCRC32C, c.CRC32C = true, crc("other")
		_, err := c.Run(ctx)
		fails(err, 400)
	})

	feature("compose.precondition", func(ctx context.Context) {
		b := bucket(ctx, "compose-cond", nil)
		o, c := b.Object("o"), b.Object("c")
		gen := put(ctx, o, "data").Generation
		must(c.If(conditions{DoesNotExist: true}).ComposerFrom(o.If(conditions{GenerationMatch: gen}), o.Generation(gen)).Run(ctx))
		_, err := c.ComposerFrom(o.If(conditions{GenerationMatch: 1})).Run(ctx)
		fails(err, 412)
		_, err = c.If(conditions{DoesNotExist: true}).ComposerFrom(o).Run(ctx)
		fails(err, 412)
		eq(get(ctx, c), "datadata")
	})

	feature("compose.delete_sources", func(ctx context.Context) {
		b := bucket(ctx, "compose-del", nil)
		putAll(ctx, b, "1", "2")
		c := b.Object("c").ComposerFrom(b.Object("1"), b.Object("2"))
		c.DeleteSourceObjects = true
		must(c.Run(ctx))
		eq(list(ctx, b, nil), []string{"c"})
	})

	feature("move.object", func(ctx context.Context) {
		b := bucket(ctx, "move", nil)
		o := b.Object("o")
		gen := put(ctx, o, "data", typed).Generation
		to := storage.MoveObjectDestination{Object: "m", Conditions: &conditions{DoesNotExist: true}}
		_, err := o.If(conditions{GenerationMatch: 1}).Move(ctx, to)
		fails(err, 412)
		eq(must(o.If(conditions{GenerationMatch: gen}).Move(ctx, to)).Metadata, meta{"k": "v"})
		eq(list(ctx, b, nil), []string{"m"})
		eq(get(ctx, b.Object("m")), "data")
		_, err = o.Move(ctx, storage.MoveObjectDestination{Object: "n"})
		is(err, storage.ErrObjectNotExist)
	})

	// ---- versions, soft delete, holds ----

	feature("version.lifecycle", func(ctx context.Context) {
		b := bucket(ctx, "ver", &storage.BucketAttrs{VersioningEnabled: true})
		o := b.Object("o")
		old := o.Generation(put(ctx, o, "data").Generation)
		check(o.Delete(ctx))
		eq(exists(ctx, o), false)
		assert(!must(old.Attrs(ctx)).Deleted.IsZero(), "timeDeleted is not set")
		eq(get(ctx, old), "data")
		check(old.Delete(ctx))
		eq(list(ctx, b, &storage.Query{Versions: true}), nil)
	})

	feature("soft.restore", func(ctx context.Context) {
		o := bucket(ctx, "soft", nil).Object("o")
		gen := put(ctx, o, "data", func(w *storage.Writer) { w.PredefinedACL = "publicRead" }).Generation
		check(o.Delete(ctx))
		assert(!must(o.Generation(gen).SoftDeleted().Attrs(ctx)).SoftDeleteTime.IsZero(), "softDeleteTime is not set")
		a := must(o.Generation(gen).If(conditions{DoesNotExist: true}).Restore(ctx, &storage.RestoreOptions{CopySourceACL: true}))
		assert(a.Generation != gen, "same generation")
		eq(get(ctx, o), "data")
		assert(hasEntity(must(o.Attrs(ctx)).ACL, storage.AllUsers), "copySourceAcl: the ACL was not restored")
	})

	hold := func(ctx context.Context, name string, on, off attrsUpdate) {
		o := bucket(ctx, name, nil).Object("o")
		put(ctx, o, "data")
		must(o.Update(ctx, on))
		fails(o.Delete(ctx), 403)
		must(o.Update(ctx, off))
		check(o.Delete(ctx))
	}
	feature("hold.temporary", func(ctx context.Context) {
		hold(ctx, "hold-t", attrsUpdate{TemporaryHold: true}, attrsUpdate{TemporaryHold: false})
		eq(put(ctx, client.Bucket("go-hold-t").Object("p"), "x", func(w *storage.Writer) { w.TemporaryHold = true }).TemporaryHold, true)
	})
	feature("hold.event_based", func(ctx context.Context) {
		hold(ctx, "hold-e", attrsUpdate{EventBasedHold: true}, attrsUpdate{EventBasedHold: false})
		eq(put(ctx, client.Bucket("go-hold-e").Object("p"), "x", func(w *storage.Writer) { w.EventBasedHold = true }).EventBasedHold, true)
	})

	feature("retention.object", func(ctx context.Context) {
		b := client.Bucket("go-retention").SetObjectRetention(true)
		check(b.Create(ctx, project, nil))
		until := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
		retention := func(mode string, t time.Time) attrsUpdate {
			return attrsUpdate{Retention: &storage.ObjectRetention{Mode: mode, RetainUntil: t}}
		}
		o := b.Object("o")
		put(ctx, o, "data", func(w *storage.Writer) { w.Retention = retention("Unlocked", until).Retention })
		a := must(o.Attrs(ctx))
		eq([]any{a.Retention.Mode, a.Retention.RetainUntil.UTC(), a.RetentionExpirationTime.UTC()}, []any{"Unlocked", until, until})
		fails(o.Delete(ctx), 403)
		_, err := o.Update(ctx, attrsUpdate{Retention: &storage.ObjectRetention{}})
		fails(err, 403)
		eq(must(o.OverrideUnlockedRetention(true).Update(ctx, attrsUpdate{Retention: &storage.ObjectRetention{}})).Retention, nil)
		check(o.Delete(ctx))
		p := b.Object("p")
		put(ctx, p, "data")
		must(p.Update(ctx, retention("Locked", until)))
		_, err = p.OverrideUnlockedRetention(true).Update(ctx, retention("Locked", until.Add(-30*time.Minute)))
		fails(err, 403)
	})

	// ---- customer-supplied keys ----

	key, key2 := []byte(strings.Repeat("k", 32)), []byte(strings.Repeat("K", 32))

	feature("csek.roundtrip", func(ctx context.Context) {
		o := bucket(ctx, "csek", nil).Object("o").Key(key)
		put(ctx, o, "secret")
		eq(get(ctx, o), "secret")
		eq(get(ctx, via(jsonClient, o).Key(key)), "secret")
		sum := sha256.Sum256(key)
		eq(must(o.Attrs(ctx)).CustomerKeySHA256, base64.StdEncoding.EncodeToString(sum[:]))
	})

	feature("csek.wrong_key", func(ctx context.Context) {
		o := bucket(ctx, "csek-wrong", nil).Object("o")
		put(ctx, o.Key(key), "secret")
		for _, o := range []*storage.ObjectHandle{o, o.Key(key2), via(jsonClient, o), via(jsonClient, o).Key(key2)} {
			_, err := read(ctx, o)
			fails(err, 400)
		}
	})

	feature("csek.rotate", func(ctx context.Context) {
		o := bucket(ctx, "csek-rotate", nil).Object("o")
		put(ctx, o.Key(key), "secret")
		must(o.Key(key2).CopierFrom(o.Key(key)).Run(ctx))
		eq(get(ctx, o.Key(key2)), "secret")
		_, err := read(ctx, o.Key(key))
		fails(err, 400)
	})

	feature("csek.resumable", func(ctx context.Context) {
		o := bucket(ctx, "csek-res", nil).Object("o").Key(key)
		put(ctx, o, data, chunked)
		eq(must(slurp(o.NewRangeReader(ctx, 5, 5))), data[5:10])
		eq(must(slurp(via(jsonClient, o).Key(key).NewRangeReader(ctx, mb, -1))), data[mb:])
	})

	feature("csek.compose_copy", func(ctx context.Context) {
		b := bucket(ctx, "csek-compose", nil)
		put(ctx, b.Object("1").Key(key), "a")
		put(ctx, b.Object("2").Key(key), "b")
		must(b.Object("c").Key(key).ComposerFrom(b.Object("1"), b.Object("2")).Run(ctx))
		eq(get(ctx, b.Object("c").Key(key)), "ab")
		must(b.Object("plain").CopierFrom(b.Object("c").Key(key)).Run(ctx))
		eq(get(ctx, b.Object("plain")), "ab")
		moved := must(b.Object("1").Key(key).Move(ctx, storage.MoveObjectDestination{Object: "moved"}))
		eq(slices.Contains(list(ctx, b, nil), "1") || moved.CustomerKeySHA256 == "", false)
	})
}

package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"mime/multipart"
	"net/url"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/iam"
	"cloud.google.com/go/iam/apiv1/iampb"
	"cloud.google.com/go/storage"
	"google.golang.org/genproto/googleapis/type/expr"
)

const viewer iam.RoleName = "roles/storage.objectViewer"

// signed returns options for a V4 URL that works on the emulator, which has no TLS.
func signed(method string) *storage.SignedURLOptions {
	return &storage.SignedURLOptions{GoogleAccessID: sa.Email, PrivateKey: []byte(sa.Key), Method: method,
		Expires: time.Now().Add(5 * time.Minute), Scheme: storage.SigningSchemeV4, Insecure: true}
}

func signBytes(b []byte) ([]byte, error) {
	block, _ := pem.Decode([]byte(sa.Key))
	key := must(x509.ParsePKCS8PrivateKey(block.Bytes)).(*rsa.PrivateKey)
	sum := sha256.Sum256(b)
	return rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
}

func postForm(p *storage.PostPolicyV4, content string) (int, string) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	for k, v := range p.Fields {
		check(w.WriteField(k, v))
	}
	must(must(w.CreateFormFile("file", "f")).Write([]byte(content)))
	check(w.Close())
	code, _, res := do("POST", p.URL, body.String(), "Content-Type: "+w.FormDataContentType())
	return code, res
}

func init() {
	role := func(ctx context.Context, a *storage.ACLHandle, e storage.ACLEntity) storage.ACLRole {
		for _, r := range must(a.List(ctx)) {
			if r.Entity == e {
				return r.Role
			}
		}
		return ""
	}
	exercise := func(ctx context.Context, a *storage.ACLHandle) {
		const user = storage.ACLEntity("user-a@b.c")
		for _, r := range []storage.ACLRole{storage.RoleReader, storage.RoleOwner} {
			check(a.Set(ctx, user, r))
			eq(role(ctx, a, user), r)
		}
		check(a.Delete(ctx, user))
		eq(role(ctx, a, user), "")
		if err := a.Delete(ctx, user); overGRPC { // the client edits the whole list
			assert(err != nil && strings.Contains(err.Error(), "was not found"), "%v", err)
		} else {
			fails(err, 404)
		}
	}

	feature("acl.bucket", func(ctx context.Context) { exercise(ctx, bucket(ctx, "acl", nil).ACL()) })

	feature("acl.default_object", func(ctx context.Context) {
		b := bucket(ctx, "acl-default", nil)
		exercise(ctx, b.DefaultObjectACL())
		check(b.DefaultObjectACL().Set(ctx, storage.AllUsers, storage.RoleReader))
		put(ctx, b.Object("o"), "x")
		eq(role(ctx, b.Object("o").ACL(), storage.AllUsers), storage.RoleReader)
	})

	feature("acl.object", func(ctx context.Context) {
		o := bucket(ctx, "acl-obj", nil).Object("o")
		put(ctx, o, "x")
		exercise(ctx, o.ACL())
		must(o.Update(ctx, attrsUpdate{PredefinedACL: "publicRead"}))
		eq(role(ctx, o.ACL(), storage.AllUsers), storage.RoleReader)
		must(o.Update(ctx, attrsUpdate{PredefinedACL: "private"}))
		eq(role(ctx, o.ACL(), storage.AllUsers), "")
	}, "no make public or private helper, a predefined ACL is set instead")

	feature("acl.entities", func(ctx context.Context) {
		b := bucket(ctx, "acl-kinds", nil)
		var project string
		for _, r := range must(b.ACL().List(ctx)) {
			if r.ProjectTeam != nil && r.ProjectTeam.Team == "owners" {
				project = r.ProjectTeam.ProjectNumber
				eq(r.Entity, storage.ACLEntity("project-owners-"+project))
			}
		}
		assert(project != "", "no project team in the default ACL")
		entities := []storage.ACLEntity{"user-u@b.c", "group-g@b.c", "domain-b.c", storage.ACLEntity("project-viewers-" + project), storage.AllUsers, storage.AllAuthenticatedUsers}
		for _, e := range entities {
			check(b.ACL().Set(ctx, e, storage.RoleReader))
		}
		rules := map[storage.ACLEntity]storage.ACLRule{}
		for _, r := range must(b.ACL().List(ctx)) {
			rules[r.Entity] = r
		}
		for _, e := range entities {
			eq(rules[e].Role, storage.RoleReader)
		}
		eq([]string{rules["user-u@b.c"].Email, rules["group-g@b.c"].Email, rules["domain-b.c"].Domain}, []string{"u@b.c", "g@b.c", "b.c"})
		eq(rules[entities[3]].ProjectTeam, &storage.ProjectTeam{ProjectNumber: project, Team: "viewers"})
	})

	feature("iam.get_set", func(ctx context.Context) {
		h := bucket(ctx, "iam", nil).IAM()
		p := must(h.Policy(ctx))
		before := p.Roles()
		p.Add(iam.AllUsers, viewer)
		p.Add("user:a@b.c", viewer)
		check(h.SetPolicy(ctx, p))
		p = must(h.Policy(ctx))
		eq([]any{p.HasRole(iam.AllUsers, viewer), p.HasRole("user:a@b.c", viewer), len(p.Members(viewer))}, []any{true, true, 2})
		p.Remove(iam.AllUsers, viewer)
		p.Remove("user:a@b.c", viewer)
		check(h.SetPolicy(ctx, p))
		after := must(h.Policy(ctx)).Roles()
		slices.Sort(before)
		slices.Sort(after)
		eq(after, before)
	})

	feature("iam.etag_conflict", func(ctx context.Context) {
		h := bucket(ctx, "iam-etag", nil).IAM()
		stale, p := must(h.Policy(ctx)), must(h.Policy(ctx))
		p.Add(iam.AllUsers, viewer)
		check(h.SetPolicy(ctx, p))
		stale.Add(iam.AllAuthenticatedUsers, viewer)
		fails(h.SetPolicy(ctx, stale), 412)
	})

	feature("iam.conditions", func(ctx context.Context) {
		h := bucket(ctx, "iam-cond", nil).IAM().V3()
		p := must(h.Policy(ctx))
		cond := &expr.Expr{Title: "t", Description: "d", Expression: `resource.name.startsWith("x")`}
		p.Bindings = append(p.Bindings, &iampb.Binding{Role: string(viewer), Members: []string{"user:a@b.c"}, Condition: cond})
		check(h.SetPolicy(ctx, p))
		var got []string
		for _, b := range must(h.Policy(ctx)).Bindings {
			if c := b.Condition; c != nil {
				got = append(got, b.Role, c.Title, c.Description, c.Expression)
			}
		}
		eq(got, []string{string(viewer), cond.Title, cond.Description, cond.Expression})
	}, "a read policy does not expose its version")

	feature("iam.test_permissions", func(ctx context.Context) {
		h := bucket(ctx, "iam-test", nil).IAM()
		want := []string{"storage.objects.get", "storage.objects.list"}
		eq(must(h.TestPermissions(ctx, want)), want)
		eq(must(h.V3().TestPermissions(ctx, want)), want)
	})

	// ---- signed URLs ----

	fetch := func(url string, want string, headers ...string) {
		code, _, body := do("GET", url, "", headers...)
		eq([]any{code, body}, []any{200, want})
	}

	feature("signed.v4_get", func(ctx context.Context) {
		b := bucket(ctx, "sig", nil)
		put(ctx, b.Object("a b+é"), "data")
		fetch(must(b.SignedURL("a b+é", signed("GET"))), "data")
		o := signed("GET")
		o.PrivateKey, o.SignBytes = nil, signBytes
		fetch(must(storage.SignedURL(b.BucketName(), "a b+é", o)), "data")
		// Name and key come from the credentials of the client.
		o = signed("GET")
		o.GoogleAccessID, o.PrivateKey = "", nil
		u := must(saClient.Bucket(b.BucketName()).SignedURL("a b+é", o))
		assert(strings.HasPrefix(u, host) && strings.Contains(u, url.QueryEscape(sa.Email)), "URL %s", u)
		fetch(u, "data")
	}, "SignedURLOptions.Insecure is needed, the default scheme is https")

	feature("signed.v4_put", func(ctx context.Context) {
		b := bucket(ctx, "sig-put", nil)
		o := signed("PUT")
		o.ContentType, o.MD5 = "a/b", base64.StdEncoding.EncodeToString(md5sum("x"))
		u := must(b.SignedURL("o", o))
		code, _, body := do("PUT", u, "x", "Content-Type: a/b", "Content-MD5: "+o.MD5)
		assert(code == 200, "HTTP %d %s", code, body)
		eq([]string{must(b.Object("o").Attrs(ctx)).ContentType, get(ctx, b.Object("o"))}, []string{"a/b", "x"})
	})

	feature("signed.v4_headers_query", func(ctx context.Context) {
		b := bucket(ctx, "sig-hdr", nil)
		o := signed("PUT")
		o.Headers = []string{"x-goog-meta-k: v"}
		code, _, body := do("PUT", must(b.SignedURL("o", o)), "x", o.Headers...)
		assert(code == 200, "HTTP %d %s", code, body)
		eq(must(b.Object("o").Attrs(ctx)).Metadata, meta{"k": "v"})
		o = signed("GET")
		o.QueryParameters = url.Values{"response-content-disposition": {"attachment; filename=f"}, "response-content-type": {"q/r"}}
		code, h, _ := do("GET", must(b.SignedURL("o", o)), "")
		eq([]any{code, h.Get("Content-Disposition"), h.Get("Content-Type")}, []any{200, "attachment; filename=f", "q/r"})
	})

	feature("signed.v4_resumable", func(ctx context.Context) {
		b := bucket(ctx, "sig-res", nil)
		o := signed("POST")
		o.Headers = []string{"x-goog-resumable:start"}
		code, h, _ := do("POST", must(b.SignedURL("o", o)), "", o.Headers...)
		eq(code, 201)
		code, _, _ = do("PUT", h.Get("Location"), "resumed")
		eq(code, 200)
		eq(get(ctx, b.Object("o")), "resumed")
	})

	feature("signed.v4_delete", func(ctx context.Context) {
		b := bucket(ctx, "sig-del", nil)
		put(ctx, b.Object("o"), "x")
		code, _, _ := do("DELETE", must(b.SignedURL("o", signed("DELETE"))), "")
		eq(code, 204)
		eq(exists(ctx, b.Object("o")), false)
	})

	feature("signed.v2_get", func(ctx context.Context) {
		b := bucket(ctx, "sig-v2", nil)
		put(ctx, b.Object("o"), "data")
		o := signed("GET")
		o.Scheme = storage.SigningSchemeV2
		fetch(strings.Replace(must(b.SignedURL("o", o)), "https://", "http://", 1), "data")
	}, "V2 URLs always start with https, the test replaces the scheme")

	feature("signed.expired", func(ctx context.Context) {
		b := bucket(ctx, "sig-exp", nil)
		put(ctx, b.Object("o"), "data")
		o := signed("GET")
		o.Expires = time.Now().Add(3 * time.Second)
		u := must(b.SignedURL("o", o))
		fetch(u, "data")
		time.Sleep(3200 * time.Millisecond)
		code, _, body := do("GET", u, "")
		assert(code == 400 && strings.Contains(body, "ExpiredToken"), "HTTP %d %s", code, body)
	})

	feature("signed.url_styles", func(ctx context.Context) {
		b := bucket(ctx, "sig-style", nil)
		put(ctx, b.Object("o"), "data")
		o := signed("GET")
		o.Style = storage.VirtualHostedStyle()
		u := must(b.SignedURL("o", o))
		rest, ok := strings.CutPrefix(u, "http://"+prefix+"sig-style.gcs:4443")
		assert(ok, "URL %s", u)
		fetch(host+rest, "data", "Host: "+prefix+"sig-style.gcs:4443")
		o = signed("GET")
		o.Style, o.Hostname = storage.VirtualHostedStyle(), "storage.googleapis.com"
		rest = strings.TrimPrefix(must(b.SignedURL("o", o)), "http://"+prefix+"sig-style.storage.googleapis.com")
		fetch(host+rest, "data", "Host: "+prefix+"sig-style.storage.googleapis.com")
		o = signed("GET")
		o.Style = storage.PathStyle()
		fetch(must(b.SignedURL("o", o)), "data")
		o = signed("GET")
		o.Style, o.Insecure = storage.BucketBoundHostname("cdn.test"), false
		assert(strings.HasPrefix(must(b.SignedURL("o", o)), "https://cdn.test/o?"), "bucket-bound URL")
	}, "the bucket-bound host name is only generated; it needs DNS and a load balancer to be served")

	feature("signed.post_policy", func(ctx context.Context) {
		b := bucket(ctx, "sig-post", nil)
		o := &storage.PostPolicyV4Options{GoogleAccessID: sa.Email, PrivateKey: []byte(sa.Key), Expires: time.Now().Add(5 * time.Minute), Insecure: true,
			Fields:     &storage.PolicyV4Fields{ContentType: "a/b", CacheControl: "no-store", StatusCodeOnSuccess: 201, Metadata: meta{"x-goog-meta-k": "v"}},
			Conditions: []storage.PostPolicyV4Condition{storage.ConditionContentLengthRange(0, 4)}}
		p := must(b.GenerateSignedPostPolicyV4("o", o))
		code, body := postForm(p, "too long")
		assert(code == 400 && strings.Contains(body, "EntityTooLarge"), "HTTP %d %s", code, body)
		code, body = postForm(p, "fine")
		assert(code == 201, "HTTP %d %s", code, body)
		a := must(b.Object("o").Attrs(ctx))
		eq([]any{get(ctx, b.Object("o")), a.ContentType, a.CacheControl, a.Metadata}, []any{"fine", "a/b", "no-store", meta{"k": "v"}})

		// The form chooses the name within a prefix; signed by a callback.
		o = &storage.PostPolicyV4Options{GoogleAccessID: sa.Email, SignRawBytes: signBytes, Expires: o.Expires, Insecure: true,
			Conditions: []storage.PostPolicyV4Condition{storage.ConditionStartsWith("$key", "in/")}}
		p = must(storage.GenerateSignedPostPolicyV4(b.BucketName(), "", o))
		p.Fields["key"] = "out/o"
		code, body = postForm(p, "x")
		assert(code/100 == 4, "name outside of the prefix: HTTP %d %s", code, body)
		p.Fields["key"] = "in/o"
		code, body = postForm(p, "x")
		assert(code == 204, "HTTP %d %s", code, body)
		eq(list(ctx, b, nil), []string{"in/o", "o"})
	})
}

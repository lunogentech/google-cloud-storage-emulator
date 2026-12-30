import com.google.api.core.ApiClock;
import com.google.cloud.Binding;
import com.google.cloud.Condition;
import com.google.cloud.Identity;
import com.google.cloud.Policy;
import com.google.cloud.storage.Acl;
import com.google.cloud.storage.Acl.Entity;
import com.google.cloud.storage.Acl.Role;
import com.google.cloud.storage.Acl.User;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.HttpMethod;
import com.google.cloud.storage.PostPolicyV4;
import com.google.cloud.storage.PostPolicyV4.ConditionV4Type;
import com.google.cloud.storage.PostPolicyV4.PostConditionsV4;
import com.google.cloud.storage.PostPolicyV4.PostFieldsV4;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BucketSourceOption;
import com.google.cloud.storage.Storage.BucketTargetOption;
import com.google.cloud.storage.Storage.PostPolicyV4Option;
import com.google.cloud.storage.Storage.SignUrlOption;
import com.google.cloud.storage.Storage.UriScheme;
import com.google.cloud.storage.StorageRoles;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpResponse;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/** ACLs, IAM and signed URLs. */
class Access extends Support {
  /** A client for the real endpoint, only used to generate URLs. */
  static final Storage GOOGLE = options().setHost(null).build().getService();
  static final User JOE = new User("a@b.c"), ANN = new User("ann@b.c");

  /** The four ACL calls of a bucket, its default object ACL or an object. */
  interface Acls {
    Acl get(Entity e);

    Acl create(Acl a);

    Acl update(Acl a);

    boolean delete(Entity e);

    List<Acl> list();
  }

  static void exercise(Acls acls) {
    Acl created = acls.create(Acl.of(JOE, Role.READER));
    eq(tuple(created.getEntity(), created.getRole(), created.getEtag() != null), tuple(JOE, Role.READER, true));
    eq(acls.get(JOE).getRole(), Role.READER);
    acls.update(created.toBuilder().setRole(Role.valueOfStrict("OWNER")).build());
    check(Buckets.grants(acls.list(), JOE, Role.OWNER), "changed");
    acls.create(created.toBuilder().setEntity(ANN).build());
    eq(tuple(acls.get(ANN).getRole(), acls.delete(ANN)), tuple(Role.READER, true));
    eq(tuple(acls.delete(JOE), acls.get(JOE), acls.delete(JOE)), tuple(true, null, false));
  }

  /** Signs for the emulator. Without withHostName the SDK drops the port and signs for storage.googleapis.com. */
  static String sign(BlobInfo o, SignUrlOption... options) {
    var all = Stream.concat(Stream.of(SignUrlOption.signWith(signer), SignUrlOption.withHostName(HOST)), Stream.of(options)).toArray(SignUrlOption[]::new);
    return gcs.signUrl(o, 5, TimeUnit.MINUTES, all).toString();
  }

  static SignUrlOption method(HttpMethod m) {
    return SignUrlOption.httpMethod(m);
  }

  static HttpResponse<byte[]> postForm(Map<String, String> fields, String url, String data) throws Exception {
    var body = new ByteArrayOutputStream();
    for (var f : fields.entrySet()) body.write(bytes("--xyzzy\r\nContent-Disposition: form-data; name=\"" + f.getKey() + "\"\r\n\r\n" + f.getValue() + "\r\n"));
    body.write(bytes("--xyzzy\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n" + data + "\r\n--xyzzy--\r\n"));
    return http("POST", url, body.toByteArray(), Map.of("Content-Type", "multipart/form-data; boundary=xyzzy"));
  }

  static void register() {
    acls();
    iam();
    signedUrls();
  }

  private static void acls() {
    feature("acl.bucket", () -> {
      Bucket b = bucket("acl");
      exercise(new Acls() {
        public Acl get(Entity e) { return b.getAcl(e); }
        public Acl create(Acl a) { return b.createAcl(a); }
        public Acl update(Acl a) { return b.updateAcl(a); }
        public boolean delete(Entity e) { return b.deleteAcl(e); }
        public List<Acl> list() { return b.listAcls(); }
      });
      var payer = BucketSourceOption.userProject("payer-project");
      gcs.createAcl(b.getName(), Acl.of(JOE, Role.WRITER), payer);
      eq(gcs.updateAcl(b.getName(), Acl.of(JOE, Role.READER), payer).getRole(), Role.READER);
      eq(tuple(gcs.getAcl(b.getName(), JOE, payer).getRole(), Buckets.grants(gcs.listAcls(b.getName(), payer), JOE, Role.READER), gcs.deleteAcl(b.getName(), JOE, payer)),
          tuple(Role.READER, true, true));
      fresh(b).toBuilder().setAcl(List.of(Acl.of(User.ofAllUsers(), Role.READER))).build().update();
      check(Buckets.grants(fresh(b).getAcl(), User.ofAllUsers(), Role.READER), "patched");
      if (!GRPC) eq(b.toBuilder().setLabels(Map.of("k", "v")).build().update(BucketTargetOption.projection("noAcl")).getAcl(), null);
    });

    feature("acl.default_object", () -> {
      Bucket b = bucket("acl-default");
      exercise(new Acls() {
        public Acl get(Entity e) { return b.getDefaultAcl(e); }
        public Acl create(Acl a) { return b.createDefaultAcl(a); }
        public Acl update(Acl a) { return b.updateDefaultAcl(a); }
        public boolean delete(Entity e) { return b.deleteDefaultAcl(e); }
        public List<Acl> list() { return b.listDefaultAcls(); }
      });
      gcs.createDefaultAcl(b.getName(), Acl.of(JOE, Role.READER));
      check(Buckets.grants(put(b, "o").listAcls(), JOE, Role.READER), "inherited");
    });

    feature("acl.object", () -> {
      Blob o = put(bucket("acl-obj"), "o");
      exercise(new Acls() {
        public Acl get(Entity e) { return o.getAcl(e); }
        public Acl create(Acl a) { return o.createAcl(a); }
        public Acl update(Acl a) { return o.updateAcl(a); }
        public boolean delete(Entity e) { return o.deleteAcl(e); }
        public List<Acl> list() { return o.listAcls(); }
      });
      o.reload().toBuilder().setAcl(List.of(Acl.of(User.ofAllUsers(), Role.READER), Acl.of(JOE, Role.OWNER))).build().update();
      check(Buckets.grants(o.reload().getAcl(), User.ofAllUsers(), Role.READER), "patched");
    });

    feature("acl.entities", () -> {
      Bucket b = bucket("acl-kinds");
      var project = new Acl.Project(Acl.Project.ProjectRole.VIEWERS, "123");
      var entities = List.of(new User("u@b.c"), new Acl.Group("g@b.c"), new Acl.Domain("b.c"), project, User.ofAllUsers(), User.ofAllAuthenticatedUsers());
      for (Entity e : entities) b.createAcl(Acl.newBuilder(e, Role.READER).build());
      List<Entity> got = b.listAcls().stream().map(Acl::getEntity).toList();
      check(got.containsAll(entities), "got " + got);
      check(b.getAcl(User.ofAllUsers()).getId() != null, "id");
      Entity owners = got.stream().filter(e -> e instanceof Acl.Project p && p.getProjectRole().equals(Acl.Project.ProjectRole.OWNERS)).findAny().orElseThrow();
      eq(tuple(owners.getType(), ((Acl.Project) owners).getProjectId()), tuple(Entity.Type.PROJECT, fresh(b).getProject().toString()));
      eq(Acl.Project.ProjectRole.valueOfStrict("OWNERS"), ((Acl.Project) owners).getProjectRole());
      eq(tuple(((User) got.get(got.indexOf(new User("u@b.c")))).getEmail(), ((Acl.Group) entities.get(1)).getEmail(), ((Acl.Domain) entities.get(2)).getDomain()), tuple("u@b.c", "g@b.c", "b.c"));
    });
  }

  private static void iam() {
    feature("iam.get_set", () -> {
      String b = bucket("iam").getName();
      Policy p = gcs.getIamPolicy(b);
      check(p.getBindings().containsKey(StorageRoles.legacyBucketOwner()), "default bindings " + p);
      var roles = List.of(StorageRoles.objectViewer(), StorageRoles.objectCreator(), StorageRoles.objectAdmin(), StorageRoles.admin(), StorageRoles.legacyBucketReader(),
          StorageRoles.legacyBucketWriter(), StorageRoles.legacyObjectReader(), StorageRoles.legacyObjectOwner());
      var changed = p.toBuilder().addIdentity(roles.get(0), Identity.allUsers());
      for (var r : roles.subList(1, roles.size())) changed.addIdentity(r, Identity.user("a@b.c"));
      gcs.setIamPolicy(b, changed.build());
      Policy got = gcs.getIamPolicy(b);
      eq(got.getBindings().get(roles.get(0)), java.util.Set.of(Identity.allUsers()));
      for (var r : roles.subList(1, roles.size())) check(got.getBindings().get(r).contains(Identity.user("a@b.c")), r.toString());
    });

    feature("iam.etag_conflict", () -> {
      String b = bucket("iam-etag").getName();
      Policy p = gcs.getIamPolicy(b);
      gcs.setIamPolicy(b, p.toBuilder().addIdentity(StorageRoles.objectViewer(), Identity.user("a@b.c")).build());
      raises(412, () -> gcs.setIamPolicy(b, p.toBuilder().addIdentity(StorageRoles.objectViewer(), Identity.allUsers()).build()));
    });

    feature("iam.conditions", () -> {
      String b = bucket("iam-cond").getName();
      var version3 = BucketSourceOption.requestedPolicyVersion(3);
      Policy p = gcs.getIamPolicy(b, version3);
      var cond = Condition.newBuilder().setTitle("t").setDescription("d").setExpression("resource.name.startsWith(\"x\")").build();
      var bindings = new java.util.ArrayList<>(p.getBindingsList());
      bindings.add(Binding.newBuilder().setRole("roles/storage.objectViewer").setMembers(List.of("user:a@b.c")).setCondition(cond).build());
      gcs.setIamPolicy(b, p.toBuilder().setBindings(bindings).setVersion(3).build());
      Policy got = gcs.getIamPolicy(b, version3);
      eq(tuple(got.getVersion(), got.getBindingsList().stream().map(Binding::getCondition).filter(c -> c != null).toList()), tuple(3, List.of(cond)));
    });

    feature("iam.test_permissions", () ->
        eq(gcs.testIamPermissions(bucket("iam-test").getName(), List.of("storage.objects.get", "storage.objects.list")), List.of(true, true)));
  }

  private static void signedUrls() {
    var v4 = SignUrlOption.withV4Signature();

    httpOnly("signed.v4_get", () -> {
      Bucket b = bucket("sig");
      Blob o = put(b, "a b+é");
      eq(http("GET", sign(o, v4, SignUrlOption.withPathStyle())).body(), bytes("data"));
      var own = options().setCredentials(signer).build().getService();
      eq(http("GET", own.get(o.getBlobId()).signUrl(5, TimeUnit.MINUTES, v4, SignUrlOption.withHostName(HOST)).toString()).body(), bytes("data"));
      check(text(http("GET", sign(BlobInfo.newBuilder(b.getName(), "").build(), v4)).body()).contains("<Key>"), "bucket listing");
    });

    httpOnly("signed.v4_put", () -> {
      Bucket b = bucket("sig-put");
      BlobInfo o = blob(b, "o").setContentType("a/b").setMd5(base64(digest("MD5", bytes("x")))).build();
      String url = sign(o, v4, method(HttpMethod.PUT), SignUrlOption.withContentType(), SignUrlOption.withMd5());
      eq(http("PUT", url, bytes("x"), Map.of("Content-Type", "a/b", "Content-MD5", o.getMd5())).statusCode(), 200);
      eq(tuple(b.get("o").getContentType(), text(b.get("o"))), tuple("a/b", "x"));
    });

    httpOnly("signed.v4_headers_query", () -> {
      Bucket b = bucket("sig-hdr");
      BlobInfo o = blob(b, "o").build();
      var h = Map.of("x-goog-meta-k", "v");
      eq(http("PUT", sign(o, v4, method(HttpMethod.PUT), SignUrlOption.withExtHeaders(h)), bytes("x"), h).statusCode(), 200);
      eq(b.get("o").getMetadata(), h.entrySet().stream().collect(java.util.stream.Collectors.toMap(e -> "k", Map.Entry::getValue)));
      var query = Map.of("response-content-disposition", "attachment; filename=f", "response-content-type", "q/r", "extra", "1");
      var got = http("GET", sign(o, v4, SignUrlOption.withQueryParams(query)));
      eq(tuple(got.headers().firstValue("Content-Disposition").orElse(null), got.headers().firstValue("Content-Type").orElse(null)), tuple("attachment; filename=f", "q/r"));
    });

    httpOnly("signed.v4_resumable", () -> {
      Bucket b = bucket("sig-res");
      var start = Map.of("x-goog-resumable", "start");
      String url = sign(blob(b, "o").build(), v4, method(HttpMethod.POST), SignUrlOption.withExtHeaders(start));
      var res = http("POST", url, new byte[0], start);
      eq(res.statusCode(), 201);
      eq(http("PUT", res.headers().firstValue("Location").orElseThrow(), bytes("resumed"), Map.of()).statusCode(), 200);
      eq(text(b.get("o")), "resumed");
      var w = gcs.writer(URI.create(url).toURL());
      w.setChunkSize(256 * KB);
      Uploads.write(w, DATA);
      eq(b.get("o").getContent(), DATA);
    });

    httpOnly("signed.v4_delete", () -> {
      Blob o = put(bucket("sig-del"), "o");
      eq(http("DELETE", sign(o, v4, method(HttpMethod.DELETE))).statusCode(), 204);
      eq(o.exists(), false);
    });

    httpOnly("signed.v2_get", () -> {
      Blob o = put(bucket("sig-v2"), "o");
      eq(http("GET", sign(o, SignUrlOption.withV2Signature())).body(), bytes("data"));
      eq(http("GET", sign(o)).body(), bytes("data"));
    });

    httpOnly("signed.expired", () -> {
      Blob o = put(bucket("sig-exp"), "o");
      String url = gcs.signUrl(o, 1, TimeUnit.SECONDS, v4, SignUrlOption.signWith(signer), SignUrlOption.withHostName(HOST)).toString();
      Thread.sleep(2200);
      var res = http("GET", url);
      eq(tuple(res.statusCode(), text(res.body()).contains("ExpiredToken")), tuple(400, true));
      var yesterday = new ApiClock() {
        public long nanoTime() { return System.nanoTime(); }
        public long millisTime() { return System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1); }
      };
      var late = options().setClock(yesterday).build();
      eq(late.getClock(), yesterday);
      eq(http("GET", late.getService().signUrl(o, 5, TimeUnit.MINUTES, v4, SignUrlOption.signWith(signer), SignUrlOption.withHostName(HOST)).toString()).statusCode(), 400);
    });

    httpOnly("signed.url_styles", "the bucket-bound host name is only generated; it needs DNS and a load balancer to be served", () -> {
      Blob o = put(bucket("sig-style"), "o");
      for (var version : List.of(v4, SignUrlOption.withV2Signature())) {
        URI url = URI.create(sign(o, version, SignUrlOption.withVirtualHostedStyle()));
        eq(url.getAuthority(), "java-sig-style.gcs:4443");
        eq(http("GET", HOST + url.getRawPath() + "?" + url.getRawQuery(), null, Map.of("Host", url.getAuthority())).body(), bytes("data"));
      }
      URI google = GOOGLE.signUrl(o, 5, TimeUnit.MINUTES, v4, SignUrlOption.signWith(signer), SignUrlOption.withVirtualHostedStyle()).toURI();
      eq(google.getAuthority(), "java-sig-style.storage.googleapis.com");
      eq(http("GET", HOST + google.getRawPath() + "?" + google.getRawQuery(), null, Map.of("Host", google.getAuthority())).body(), bytes("data"));
      for (var bound : Map.of("http://cdn.test/o?", SignUrlOption.withBucketBoundHostname("cdn.test"), "https://cdn.test/o?", SignUrlOption.withBucketBoundHostname("cdn.test", UriScheme.HTTPS)).entrySet()) {
        String url = gcs.signUrl(o, 5, TimeUnit.MINUTES, v4, SignUrlOption.signWith(signer), bound.getValue()).toString();
        check(url.startsWith(bound.getKey()), url);
      }
      eq(UriScheme.HTTP.getScheme(), URI.create(HOST).getScheme());
    });

    httpOnly("signed.post_policy", () -> {
      Bucket b = bucket("sig-post");
      var fields = PostFieldsV4.newBuilder().setCustomMetadataField("k", "v").setContentType("a/b").setCacheControl("no-cache").setContentDisposition("inline").setAcl("public-read")
          .setSuccessActionStatus(201).build();
      var conditions = PostConditionsV4.newBuilder().addContentLengthRangeCondition(0, 4).addContentTypeCondition(ConditionV4Type.STARTS_WITH, "a/").build();
      eq(conditions.getConditions().size(), 2);
      PostPolicyV4 p = gcs.generateSignedPostPolicyV4(blob(b, "o").build(), 5, TimeUnit.MINUTES, fields, conditions, PostPolicyV4Option.signWith(signer), PostPolicyV4Option.withPathStyle());
      eq(p.getUrl(), "http://gcs/java-sig-post/"); // the port of the client's host is lost
      String url = HOST + "/java-sig-post/";
      eq(postForm(p.getFields(), url, "too long").statusCode(), 400);
      eq(postForm(p.getFields(), url, "fine").statusCode(), 201);
      Blob got = b.get("o");
      eq(tuple(got.getMetadata(), text(got), got.getContentType(), got.getCacheControl(), got.getContentDisposition()), tuple(Map.of("k", "v"), "fine", "a/b", "no-cache", "inline"));
      check(Buckets.grants(got.getAcl(), User.ofAllUsers(), Role.READER), "acl");
      PostPolicyV4 minimal = gcs.generateSignedPostPolicyV4(blob(b, "min").build(), 5, TimeUnit.MINUTES, PostPolicyV4Option.signWith(signer));
      eq(postForm(minimal.getFields(), url, "x").statusCode(), 204);
      for (var style : Map.of("https://storage.googleapis.com/java-sig-post/", PostPolicyV4Option.withPathStyle(), "https://java-sig-post.storage.googleapis.com/", PostPolicyV4Option.withVirtualHostedStyle(), "http://cdn.test/", PostPolicyV4Option.withBucketBoundHostname("cdn.test"),
          "https://cdn.test/", PostPolicyV4Option.withBucketBoundHostname("cdn.test", UriScheme.HTTPS)).entrySet())
        eq(GOOGLE.generateSignedPostPolicyV4(blob(b, "s").build(), 5, TimeUnit.MINUTES, PostPolicyV4Option.signWith(signer), style.getValue()).getUrl(), style.getKey());
      postConditions(b, url);
    });
  }

  /** Every field and condition of the builders, first met and then violated one at a time. */
  private static void postConditions(Bucket b, String url) throws Exception {
    String redirect = "http://app.test/done", expires = "Thu, 01 Jan 2032 00:00:00 GMT";
    var fields = PostFieldsV4.newBuilder().setAcl("public-read").setCacheControl("no-cache").setContentDisposition("inline").setContentEncoding("identity").setContentType("a/b")
        .setExpires(expires).setSuccessActionRedirect(redirect).setSuccessActionStatus(200).setCustomMetadataField("k", "v").build();
    eq(PostFieldsV4.of(fields.getFieldsMap()).getFieldsMap().get("x-goog-meta-k"), "v");
    eq(PostFieldsV4.newBuilder().Expires(expires).AddCustomMetadataField("k", "v").build().getFieldsMap(), Map.of("expires", expires, "x-goog-meta-k", "v")); // deprecated names
    var starts = ConditionV4Type.STARTS_WITH;
    var conditions = PostConditionsV4.newBuilder().addKeyCondition(starts, "all").addBucketCondition(ConditionV4Type.MATCHES, b.getName()).addAclCondition(starts, "public-")
        .addCacheControlCondition(starts, "no-").addContentDispositionCondition(starts, "in").addContentEncodingCondition(starts, "id").addContentTypeCondition(starts, "a/")
        .addExpiresCondition(expires).addSuccessActionRedirectUrlCondition(starts, "http://app.test/").addSuccessActionStatusCondition(200).build();
    var p = gcs.generateSignedPostPolicyV4(blob(b, "all").build(), 5, TimeUnit.MINUTES, fields, conditions, PostPolicyV4Option.signWith(signer)).getFields();
    var res = postForm(p, url, "x");
    check(res.statusCode() / 100 == 3 && res.headers().firstValue("Location").orElse("").startsWith(redirect), "redirect " + res);
    eq(b.get("all").getContentEncoding(), "identity");
    all(Stream.of("key", "acl", "cache-control", "content-disposition", "content-encoding", "content-type", "expires", "success_action_redirect", "success_action_status", "x-goog-meta-k").map(name -> (Body) () -> {
      var forged = new HashMap<>(p);
      forged.put(name, name.equals("acl") ? "private" : "forged");
      var refused = postForm(forged, url, "x");
      check(refused.statusCode() == 400 && text(refused.body()).contains("InvalidPolicyDocument"), "forged " + name + " accepted with " + refused.statusCode());
    }).toArray(Body[]::new));
  }
}

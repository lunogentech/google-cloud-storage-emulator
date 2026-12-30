# google-cloud-storage and google-cloud-storage-control (Ruby) against the emulator.
require "base64"
require "digest"
require "net/http"
require "openssl"
require "socket"
require "stringio"
require "tmpdir"
require "zlib"
require "google/cloud/storage"
require "google/cloud/storage/control"
require_relative "harness"

Storage = Google::Cloud::Storage
API = Google::Apis::StorageV1
NotFound = Google::Cloud::NotFoundError
Conflict = Google::Cloud::AlreadyExistsError
Precondition = Google::Cloud::FailedPreconditionError
Forbidden = Google::Cloud::PermissionDeniedError
BadRequest = Google::Cloud::InvalidArgumentError

HOST = ENV.fetch "STORAGE_EMULATOR_HOST"
ENDPOINT = "#{HOST}/".freeze # the slash is required, the SDK appends "storage/v1/" to it
PROJECT = "ruby-project"
SA = "/fixtures/service-account.json"
MB = 1 << 20
DATA = "#{(0..255).to_a.pack('C*') * (3 * MB / 256)}tail".b.freeze
# googleauth ignores the token_uri of the file.
CREDENTIALS = Storage::Credentials.new SA, token_credential_uri: "#{HOST}/_emulator/token"
KMS = "projects/p/locations/us/keyRings/r/cryptoKeys/k"

def connect(**options)
  Storage.new project_id: PROJECT, credentials: CREDENTIALS, endpoint: ENDPOINT, base_interval: 0.1, **options
end

GCS = connect
CONTROL = Storage::Control.storage_control do |c|
  c.endpoint = HOST.delete_prefix "http://"
  c.credentials = :this_channel_is_insecure
end

def bucket(name, **options, &) = GCS.create_bucket("ruby-#{name}", **options, &)
def fresh(bucket) = GCS.bucket(bucket.name)
def io(data) = StringIO.new(data)
def put(bucket, name, data = "data", **options) = bucket.create_file(io(data), name, **options)
def read(file, **options) = file.download(**options).tap(&:rewind).read.b
def names(list) = list.map(&:name)
def gzip(data) = Zlib.gzip(data)
def soon(seconds) = Time.at((Time.now + seconds).to_i).to_datetime

def filled(name, *objects, **options)
  bucket(name, **options).tap { |b| objects.each { |o| put b, o } }
end

# Plain HTTP; returns the Net::HTTPResponse.
def http(method, url, body = nil, headers = {})
  uri = URI url
  request = Net::HTTPGenericRequest.new method, !body.nil?, method != "HEAD", uri, { "Accept-Encoding" => "identity", **headers }
  request.content_type ||= "application/octet-stream" if body
  request.body = body
  Net::HTTP.start(uri.host, uri.port) { |h| h.request request }
end

def status(...) = http(...).code.to_i

def fault(**options) = eq(status("POST", "#{HOST}/_emulator/faults", options.to_json), 204)

# ---- buckets ----

feature "bucket.create" do
  b = bucket "create"
  eq [b.name, b.location, b.storage_class, b.metageneration], ["ruby-create", "US", "STANDARD", 1]
end

feature "bucket.create_options" do
  bucket("options", location: "EU", storage_class: :nearline) { |b| b.labels = { "a" => "b" } }
  b = GCS.bucket "ruby-options"
  eq [b.location, b.location_type, b.storage_class, b.labels], ["EU", "multi-region", "NEARLINE", { "a" => "b" }]
end

feature "bucket.create_duplicate" do
  bucket "dup"
  raises(Conflict) { bucket "dup" }
end

feature "bucket.create_predefined_acl" do
  b = bucket "predef", acl: "publicRead", default_acl: :auth_read
  ok b.acl.readers.include?("allUsers")
  ok b.default_acl.readers.include?("allAuthenticatedUsers")
end

feature "bucket.get", note: "projectNumber and etag are not exposed by Bucket" do
  bucket "get"
  b = GCS.find_bucket "ruby-get", projection: "full"
  eq [b.id, b.kind, b.exists?], ["ruby-get", "storage#bucket", true]
  ok b.api_url.end_with?("/b/ruby-get"), "selfLink"
  ok b.generation, "generation"
  ok (Time.now - b.created_at.to_time).abs < 60, "timeCreated"
  eq b.reload!.metageneration, 1
  eq b.refresh!(projection: "noAcl").name, "ruby-get"
end

feature "bucket.missing" do
  eq GCS.bucket("ruby-missing"), nil
  lazy = GCS.bucket "ruby-missing", skip_lookup: true
  eq lazy.exists?, false
  raises(NotFound) { lazy.reload! }
end

feature "bucket.list" do
  %w[a b].each { |n| bucket "list-#{n}" }
  list = GCS.buckets prefix: "ruby-list-", return_partial_success: true, projection: "full"
  eq [names(list), list.unreachable], [%w[ruby-list-a ruby-list-b], []]
  ok names(GCS.find_buckets.all).include?("ruby-list-a")
  eq connect(project_id: "other-project").buckets.to_a, []
end

feature "bucket.list_paged" do
  %w[a b c].each { |n| bucket "page-#{n}" }
  page = GCS.buckets prefix: "ruby-page-", max: 1
  pages = [names(page)]
  pages << names(page = page.next) while page.next?
  eq pages, [%w[ruby-page-a], %w[ruby-page-b], %w[ruby-page-c]]
  first = GCS.buckets prefix: "ruby-page-", max: 1
  eq names(first.all), %w[ruby-page-a ruby-page-b ruby-page-c]
  eq names(first.all(request_limit: 1)), %w[ruby-page-a ruby-page-b]
  eq names(GCS.buckets(prefix: "ruby-page-", token: first.token)), %w[ruby-page-b ruby-page-c]
end

feature "bucket.update_labels" do
  b = bucket("labels") { |u| u.labels = { "keep" => "1", "drop" => "1" } }
  b.update do |u|
    u.labels["new"] = "2"
    u.labels["drop"] = nil
  end
  eq fresh(b).labels, { "keep" => "1", "new" => "2" }
  b.labels = { "keep" => "3" } # a patch, merges
  eq fresh(b).labels, { "keep" => "3", "new" => "2" }
end

feature "bucket.precondition" do
  b = bucket "precond"
  raises(Precondition) { b.update(if_metageneration_match: 99) { |u| u.labels["a"] = "b" } }
  b.reload!.update(if_metageneration_match: 1) { |u| u.labels["a"] = "b" }
  eq [b.metageneration, b.labels], [2, { "a" => "b" }]
  raises(Google::Cloud::Error) { b.update(if_metageneration_not_match: 2) { |u| u.labels["a"] = "c" } }
  raises(Precondition) { GCS.bucket b.name, if_metageneration_match: 1 }
  eq raises(Google::Cloud::Error) { GCS.bucket b.name, if_metageneration_not_match: 2 }.status_code, 304
  raises(Precondition) { b.delete if_metageneration_match: 1 }
  b.delete if_metageneration_match: 2
end

feature "bucket.delete" do
  b = filled "delete", "o"
  raises(Conflict) { b.delete }
  b.files.each(&:delete)
  b.delete
  eq GCS.bucket(b.name), nil
end

feature "bucket.soft_deleted" do
  b = bucket "softdel"
  b.delete
  eq names(GCS.buckets(prefix: b.name, soft_deleted: true)), [b.name]
  got = GCS.bucket b.name, generation: b.generation, soft_deleted: true
  ok got.soft_delete_time && got.hard_delete_time > got.soft_delete_time, "softDeleteTime < hardDeleteTime"
  eq GCS.restore_bucket(b.name, b.generation).name, b.name
  eq fresh(b).generation, b.generation
end

feature "bucket.user_project" do
  b = bucket "userproject", requester_pays: true, user_project: "payer-project"
  eq fresh(b).requester_pays?, true
  paid = GCS.bucket b.name, user_project: "payer-project"
  eq [paid.user_project, put(paid, "o").user_project, paid.file("o").exists?], ["payer-project", "payer-project", true]
  eq names(GCS.bucket(b.name, skip_lookup: true, user_project: true).files), ["o"] # true: the client's own project
  b.requester_pays = false
  eq fresh(b).requester_pays, false
end

# ---- configuration ----

feature "config.versioning" do
  b = bucket "versioning", versioning: true
  eq fresh(b).versioning?, true
  b.versioning = false
  eq fresh(b).versioning?, false
end

feature "config.lifecycle" do
  day = Date.new 2024, 1, 2
  conditions = { age: 3, created_before: day, is_live: false, num_newer_versions: 2, matches_prefix: ["p/"], matches_suffix: [".s"],
                 matches_storage_class: ["NEARLINE"], days_since_custom_time: 4, custom_time_before: day,
                 days_since_noncurrent_time: 5, noncurrent_time_before: day }
  b = bucket("lifecycle") { |u| u.lifecycle.add_delete_rule(**conditions) }
  b.lifecycle do |l|
    l.add_set_storage_class_rule :coldline, age: 1, matches_storage_class: %i[standard dra]
    l.add_abort_incomplete_multipart_upload_rule age: 1, matches_prefix: "tmp/"
  end
  rules = fresh(b).lifecycle
  eq rules.map(&:action), %w[Delete SetStorageClass AbortIncompleteMultipartUpload]
  eq conditions.to_h { |k, _| [k, rules[0].public_send(k)] }, conditions
  eq [rules[1].storage_class, rules[1].matches_storage_class], ["COLDLINE", %w[STANDARD DURABLE_REDUCED_AVAILABILITY]]
  b.update { |u| u.lifecycle { |l| l.delete_if { |r| r.action != "Delete" } } }
  eq fresh(b).lifecycle.map(&:action), ["Delete"]
  b.lifecycle(&:clear)
  eq fresh(b).lifecycle.to_a, []
end

feature "config.cors" do
  b = bucket("cors") { |u| u.cors.add_rule "https://a.test", %w[GET PUT], headers: ["X-A"], max_age: 60 }
  b.cors { |c| c.add_rule ["*"], "*" }
  rules = fresh(b).cors.map { |r| [r.origin, r.methods, r.headers, r.max_age] }
  eq rules, [[["https://a.test"], %w[GET PUT], ["X-A"], 60], [["*"], ["*"], [], 1800]]
  b.update { |u| u.cors(&:pop) }
  eq fresh(b).cors.size, 1
  b.cors(&:clear)
  eq fresh(b).cors.to_a, []
end

feature "config.website" do
  b = bucket "website", website_main: "index.html", website_404: "404.html"
  eq [fresh(b).website_main, fresh(b).website_404], %w[index.html 404.html]
  b.website_main = "home.html"
  b.website_404 = nil
  eq [fresh(b).website_main, fresh(b).website_404], ["home.html", nil]
end

feature "config.logging" do
  b = bucket "logging", logging_bucket: "ruby-logs", logging_prefix: "pre"
  eq [fresh(b).logging_bucket, fresh(b).logging_prefix], %w[ruby-logs pre]
  b.update do |u|
    u.logging_bucket = "ruby-logs2"
    u.logging_prefix = "post"
  end
  eq [fresh(b).logging_bucket, fresh(b).logging_prefix], %w[ruby-logs2 post]
end

feature "config.default_storage_class" do
  b = bucket "defclass"
  b.storage_class = :coldline
  eq [fresh(b).storage_class, put(b, "o").storage_class], %w[COLDLINE COLDLINE]
end

feature "config.default_event_hold" do
  b = bucket("defhold") { |u| u.default_event_based_hold = true }
  eq [fresh(b).default_event_based_hold?, put(b, "o").event_based_hold?], [true, true]
  b.default_event_based_hold = false
  eq [fresh(b).default_event_based_hold?, put(b, "p").event_based_hold?], [false, false]
end

feature "config.default_kms" do
  b = bucket "defkms"
  b.default_kms_key = KMS
  eq fresh(b).default_kms_key, KMS
  ok put(b, "o").kms_key.start_with?(KMS)
  b.default_kms_key = nil
  eq fresh(b).default_kms_key, nil
end

feature "config.encryption_enforcement" do
  b = bucket "enforce"
  b.update do |u|
    u.google_managed_encryption_enforcement_config = { restriction_mode: "NotRestricted" }
    u.customer_managed_encryption_enforcement_config = { restriction_mode: "NotRestricted" }
    u.customer_supplied_encryption_enforcement_config = { restriction_mode: "FullyRestricted" }
  end
  modes = lambda do
    e = fresh b
    [e.google_managed_encryption_enforcement_config, e.customer_managed_encryption_enforcement_config,
     e.customer_supplied_encryption_enforcement_config].map(&:restriction_mode)
  end
  eq modes.call, %w[NotRestricted NotRestricted FullyRestricted]
  ok fresh(b).customer_supplied_encryption_enforcement_config.effective_time, "effectiveTime"
  other = bucket "enforce-setters"
  other.customer_managed_encryption_enforcement_config = { restriction_mode: "FullyRestricted" }
  eq fresh(other).customer_managed_encryption_enforcement_config.restriction_mode, "FullyRestricted"
end

feature "config.retention_policy" do
  b = bucket("retpol") { |u| u.retention_period = 3600 }
  got = fresh b
  eq [got.retention_period, got.retention_policy_locked?], [3600, false]
  ok got.retention_effective_at, "effectiveTime"
  o = put b, "o"
  ok o.reload!.retention_expires_at > DateTime.now, "retentionExpirationTime"
  raises(Forbidden) { o.delete }
  b.retention_period = nil
  eq fresh(b).retention_period, nil
  o.delete
end

feature "config.retention_lock" do
  b = bucket("retlock") { |u| u.retention_period = 10 }
  b.lock_retention_policy!
  eq fresh(b).retention_policy_locked?, true
  raises(Forbidden) { b.retention_period = 5 }
end

feature "config.object_retention" do
  eq fresh(bucket("objret", enable_object_retention: true)).object_retention.mode, "Enabled"
end

feature "config.uniform_access" do
  b = bucket "ubla"
  b.uniform_bucket_level_access = true
  got = fresh b
  eq [got.uniform_bucket_level_access?, got.policy_only?], [true, true]
  ok got.uniform_bucket_level_access_locked_at && got.policy_only_locked_at, "lockedTime"
  raises(BadRequest) { b.acl.reload! }
  b.policy_only = false
  eq fresh(b).uniform_bucket_level_access?, false
end

feature "config.public_access_prevention" do
  b = bucket "pap"
  b.public_access_prevention = :enforced
  eq [fresh(b).public_access_prevention, fresh(b).public_access_prevention_enforced?], ["enforced", true]
  b.public_access_prevention = :inherited
  got = fresh b
  eq [got.public_access_prevention, got.public_access_prevention_inherited?, got.public_access_prevention_unspecified?], ["inherited", true, true]
end

feature "config.autoclass" do
  b = bucket "autoclass", autoclass_enabled: true
  b.update_autoclass({ enabled: true, terminal_storage_class: "ARCHIVE" })
  got = fresh b
  eq [got.autoclass_enabled, got.autoclass_terminal_storage_class, got.autoclass.enabled], [true, "ARCHIVE", true]
  ok got.autoclass_toggle_time && got.autoclass_terminal_storage_class_update_time, "toggle and update time"
  b.autoclass_enabled = false
  eq fresh(b).autoclass_enabled, false
end

feature "config.rpo" do
  b = bucket "rpo", location: "NAM4"
  eq [b.rpo, b.location_type], %w[DEFAULT dual-region]
  b.rpo = :ASYNC_TURBO
  eq fresh(b).rpo, "ASYNC_TURBO"
end

feature "config.custom_placement" do
  regions = %w[US-EAST1 US-WEST1]
  bucket "placement", location: "US", custom_placement_config: { data_locations: regions }
  b = GCS.bucket "ruby-placement"
  eq [b.data_locations, b.location_type], [regions, "dual-region"]
end

feature "config.soft_delete_policy" do
  b = bucket "softpol"
  eq b.soft_delete_policy.retention_duration_seconds, 7 * 86_400
  b.soft_delete_policy = API::Bucket::SoftDeletePolicy.new retention_duration_seconds: 10 * 86_400
  eq fresh(b).soft_delete_policy.retention_duration_seconds, 10 * 86_400
  ok fresh(b).soft_delete_policy.effective_time, "effectiveTime"
  b.soft_delete_policy = { retention_duration_seconds: 0 }
  put(b, "o").delete
  eq b.files(soft_deleted: true).to_a, []
end

def hns(name)
  bucket(name, hierarchical_namespace: { enabled: true }) { |u| u.uniform_bucket_level_access = true }
end

feature "config.hierarchical_namespace" do
  b = fresh hns("hns")
  eq [b.hierarchical_namespace.enabled, b.uniform_bucket_level_access?], [true, true]
end

feature "config.ip_filter" do
  filter = { mode: "Disabled", public_network_source: { allowed_ip_cidr_ranges: ["203.0.113.5/32"] }, allow_cross_org_vpcs: true,
             allow_all_service_agent_access: true, vpc_network_sources: [{ network: "projects/p/global/networks/n", allowed_ip_cidr_ranges: ["10.0.0.0/8"] }] }
  b = bucket "ipfilter", ip_filter: filter
  eq fresh(b).ip_filter.to_h, filter
  b.ip_filter = { mode: "Disabled", public_network_source: { allowed_ip_cidr_ranges: ["::/0"] } }
  eq fresh(b).ip_filter.public_network_source.allowed_ip_cidr_ranges, ["::/0"]
end

# ---- uploads ----

feature "upload.bytes" do
  o = put bucket("up"), "o", "hello"
  eq [o.size, o.md5, o.crc32c, read(o)], [5, Digest::MD5.base64digest("hello"), Digest::CRC32c.base64digest("hello"), "hello"]
end

feature "upload.empty" do
  o = put bucket("up-empty"), "o", ""
  eq [o.size, read(o)], [0, ""]
end

feature "upload.text_unicode" do
  b = bucket "up-unicode"
  n = "dir/ű név+100%?#&=日本.txt"
  put b, n, "szöveg"
  eq [names(b.files), b.file(n).name, read(b.file(n))], [[n], n, "szöveg".b]
end

feature "upload.file" do
  b = bucket "up-file"
  Dir.mktmpdir do |dir|
    path = "#{dir}/o.txt"
    File.binwrite path, DATA
    o = b.create_file path, "a.txt"
    eq [o.content_type, read(o)], ["text/plain", DATA]
    eq b.upload_file(File.open(path, "rb"), "b", content_type: "a/b").content_type, "a/b"
    eq b.new_file(path).name, path # without a name the path is used
  end
end

feature "upload.stream", note: "only IO objects with a known size (StringIO, File, Tempfile); the SDK cannot upload from a pipe" do
  b = bucket "up-stream"
  Tempfile.create do |f|
    f.binmode
    DATA.each_byte.each_slice(MB) { |s| f.write s.pack("C*") }
    f.flush
    eq read(b.create_file(f, "o")), DATA
  end
end

feature "upload.resumable_chunked" do
  o = connect(upload_chunk_size: 256 * 1024).create_bucket("ruby-up-chunked").create_file io(DATA), "o"
  eq [o.size, read(o)], [DATA.size, DATA]
end

# Runs the block when the upload arrives at the given offset.
class Tripwire < StringIO
  def initialize(data, offset, &block)
    super data
    @offset, @block = offset, block
  end

  def read(length = nil, *)
    block, @block = @block, nil if length && length >= 256 * 1024 && pos == @offset # ignore the checksum's reads
    block&.call
    super
  end
end

feature "upload.resume", note: "create_file continues its own session after an error; only the low-level google-apis-storage_v1 gem can take over a session" do
  b = connect(upload_chunk_size: MB).create_bucket "ruby-up-resume"
  source = Tripwire.new(DATA, MB) { fault method: "PUT", path: "name=auto", status: 503, times: 2 }
  eq read(b.create_file(source, "auto", if_generation_match: 0)), DATA

  start = http "POST", "#{HOST}/upload/storage/v1/b/#{b.name}/o?uploadType=resumable&name=taken-over", ""
  eq status("PUT", start["Location"], DATA[0, MB], { "Content-Range" => "bytes 0-#{MB - 1}/#{DATA.size}" }), 308
  low_level = API::StorageService.new.tap { |s| s.root_url = ENDPOINT }
  low_level.restart_resumable_upload b.name, io(DATA), start["X-GUploader-UploadID"]
  eq read(b.file("taken-over")), DATA
end

na "upload.session_uri", "no method of Bucket or File returns a session URI; starting one with a signed URL is signed.v4_resumable"

feature "upload.metadata" do
  b = bucket "up-meta"
  want = { cache_control: "no-cache", content_disposition: "inline", content_encoding: "identity", content_language: "hu", content_type: "a/b",
           metadata: { "k" => "v" }, custom_time: DateTime.new(2024, 5, 6, 7, 8, 9) }
  put b, "o", **want, temporary_hold: false
  o = b.file "o"
  eq want.to_h { |k, _| [k, o.public_send(k)] }, want
end

feature "upload.storage_class" do
  b = bucket "up-class"
  put b, "o", storage_class: :coldline
  eq b.file("o").storage_class, "COLDLINE"
end

feature "upload.predefined_acl" do
  ok put(bucket("up-acl"), "o", acl: :public_read).acl.readers.include?("allUsers")
end

feature "upload.kms" do
  b = bucket "up-kms"
  put b, "o", kms_key: KMS
  ok b.file("o").kms_key.start_with?(KMS)
end

feature "upload.checksum_ok" do
  b = bucket "up-sum"
  [true, :md5, :crc32c, :all].each { |c| eq put(b, "o-#{c}", DATA, checksum: c).size, DATA.size }
  o = put b, "own", DATA, md5: Digest::MD5.base64digest(DATA), crc32c: Digest::CRC32c.base64digest(DATA)
  eq o.crc32c, Digest::CRC32c.base64digest(DATA)
end

feature "upload.checksum_mismatch" do
  b = bucket "up-badsum"
  raises(BadRequest) { put b, "o", md5: Digest::MD5.base64digest("other") }
  raises(BadRequest) { put b, "o", crc32c: Digest::CRC32c.base64digest("other") }
  eq b.file("o"), nil
end

feature "upload.precondition_create" do
  b = bucket "up-create"
  put b, "o", if_generation_match: 0
  raises(Precondition) { put b, "o", if_generation_match: 0 }
end

feature "upload.precondition_overwrite" do
  b = bucket "up-cas"
  old = put(b, "o").generation
  new = put(b, "o", if_generation_match: old, if_metageneration_match: 1).generation
  raises(Precondition) { put b, "o", if_generation_match: old }
  raises(Precondition) { put b, "o", if_metageneration_match: 9 }
  # Uploads are resumable; starting one answers a failed "not match" with 304, see UploadObjectTest.cs of google-cloud-dotnet.
  eq raises(Google::Cloud::Error) { put b, "o", if_generation_not_match: new }.status_code, 304
  eq raises(Google::Cloud::Error) { put b, "o", if_metageneration_not_match: 1 }.status_code, 304
  eq b.file("o").generation, new
end

feature "upload.gzip", note: "no compression option; compressed by the test" do
  b = bucket "up-gzip"
  put b, "o", gzip(DATA), content_encoding: "gzip", content_type: "text/plain"
  o = b.file "o"
  eq [o.content_encoding, o.content_type, o.size < DATA.size], ["gzip", "text/plain", true]
end

feature "upload.overwrite" do
  b = bucket "up-over"
  first = put(b, "o", "1").generation
  ok put(b, "o", "2").generation > first
  eq read(b.file("o")), "2"
end

# ---- downloads ----

feature "download.bytes" do
  b = bucket "down"
  eq read(put(b, "o", DATA)), DATA
  eq read(b.file("o", skip_lookup: true)), DATA
end

feature "download.file" do
  o = put bucket("down-file"), "o", DATA
  Dir.mktmpdir do |dir|
    eq o.download("#{dir}/a").path, "#{dir}/a"
    o.download Pathname("#{dir}/b")
    File.open("#{dir}/c", "w+b") { |f| o.download f }
    %w[a b c].each { |n| eq File.binread("#{dir}/#{n}"), DATA }
  end
end

feature "download.stream", note: "no reader object; the SDK writes to any IO, here a pipe that is read in small pieces" do
  o = put bucket("down-stream"), "o", DATA
  reader, writer = IO.pipe binmode: true
  download = Thread.new do
    o.download writer, verify: :none, skip_decompress: true
  ensure
    writer.close
  end
  got = +"".b
  while (piece = reader.read 10_000) do got << piece end
  download.join
  eq got, DATA
end

feature "download.range" do
  o = put bucket("down-range"), "o", "0123456789"
  eq [read(o, range: 2..4), read(o, range: "bytes=7-"), read(o, range: 0..1)], %w[234 789 01]
end

feature "download.suffix" do
  eq read(put(bucket("down-suffix"), "o", "0123456789"), range: "bytes=-3"), "789"
end

na "download.chunked", "File#download has no chunk size and returns no seekable remote reader; it takes a single range"

feature "download.generation" do
  b = bucket "down-gen", versioning: true
  old = put(b, "o", "old").generation
  put b, "o", "new"
  eq [read(b.file("o", generation: old)), read(b.file("o", generation: old, skip_lookup: true)), read(b.file("o"))], %w[old old new]
end

feature "download.gzip_transcoded", note: "the SDK asks for the gzip bytes and decompresses them itself" do
  o = put bucket("down-gz"), "o", gzip(DATA), content_encoding: "gzip"
  eq read(o), DATA
  Dir.mktmpdir { |dir| eq File.binread(o.download("#{dir}/o", verify: :all).path), DATA }
end

feature "download.gzip_raw" do
  raw = gzip DATA
  eq read(put(bucket("down-gzraw"), "o", raw, content_encoding: "gzip"), skip_decompress: true), raw
end

class CorruptingIO < StringIO
  def write(data) = super(data.tr("\0", "x"))
end

feature "download.checksum" do
  o = put bucket("down-sum"), "o", DATA
  %i[md5 crc32c all none].each { |v| eq read(o, verify: v), DATA }
  e = raises(Storage::FileVerificationError) { o.download CorruptingIO.new }
  eq [e.type, e.gcloud_digest], [:crc32c, o.crc32c]
  eq raises(Storage::FileVerificationError) { o.download CorruptingIO.new, verify: :md5 }.type, :md5
end

na "download.precondition", "no if_generation_match or similar option in File#download; metadata reads have them, see object.precondition"

feature "download.missing" do
  raises(NotFound) { bucket("down-missing").file("o", skip_lookup: true).download }
end

# ---- metadata ----

feature "object.get" do
  b = bucket "obj-get"
  put b, "o"
  o = b.find_file "o"
  eq [o.id, o.metageneration, o.size, o.storage_class, o.bucket, o.kind], ["#{b.name}/o/#{o.generation}", 1, 4, "STANDARD", b.name, "storage#object"]
  ok o.etag && o.created_at && o.updated_at, "etag and times"
  ok o.media_url.include?("generation=#{o.generation}"), "mediaLink"
  ok o.api_url.end_with?("/b/#{b.name}/o/o"), "selfLink"
  eq [o.public_url, o.url(protocol: :http)], ["https://storage.googleapis.com/#{b.name}/o", "http://storage.googleapis.com/#{b.name}/o"]
end

feature "object.exists" do
  b = filled "obj-exists", "o"
  eq [b.file("o").exists?, b.file("p"), b.file("o", skip_lookup: true).exists?, b.file("p", skip_lookup: true).exists?], [true, nil, true, false]
end

feature "object.update" do
  b = bucket "obj-update"
  o = put b, "o"
  o.update do |f|
    f.metadata["k"] = "v"
    f.cache_control = "no-store"
    f.content_type = "x/y"
  end
  got = b.file "o"
  eq [got.metadata, got.cache_control, got.content_type, got.metageneration], [{ "k" => "v" }, "no-store", "x/y", 2]
  got.metadata = { "l" => "w" }
  got.content_disposition = "inline"
  got.content_language = "hu"
  got.content_encoding = "identity"
  got.cache_control = "private"
  got.content_type = "a/b"
  got = b.file "o"
  eq [got.metadata, got.content_disposition, got.content_language, got.content_encoding, got.cache_control, got.content_type, got.metageneration],
     [{ "k" => "v", "l" => "w" }, "inline", "hu", "identity", "private", "a/b", 8]
end

feature "object.metadata_remove" do
  b = bucket "obj-unset"
  o = put b, "o", metadata: { "a" => "1", "b" => "2" }
  o.update { |f| f.metadata["a"] = nil }
  eq b.file("o").metadata, { "b" => "2" }
  o.metadata = { "b" => nil } # metadata = nil is ignored by the SDK
  eq b.file("o").metadata.to_h, {}
end

feature "object.precondition" do
  b = bucket "obj-cond"
  o = put b, "o"
  raises(Precondition) { o.update(if_metageneration_match: 9) { |f| f.content_type = "x/y" } }
  o.reload!.update(if_metageneration_match: 1, if_generation_match: o.generation, generation: o.generation) { |f| f.content_type = "x/y" }
  eq b.file("o").content_type, "x/y"
  raises(Precondition) { b.file "o", if_generation_match: 1 }
  raises(Precondition) { b.file "o", if_metageneration_match: 1 }
  eq raises(Google::Cloud::Error) { b.file "o", if_generation_not_match: o.generation }.status_code, 304
  eq raises(Google::Cloud::Error) { b.file "o", if_metageneration_not_match: 2 }.status_code, 304
end

feature "object.storage_class" do
  o = put bucket("obj-class"), "o", metadata: { "k" => "v" }
  o.storage_class = :nearline
  eq [o.reload!.storage_class, read(o)], ["NEARLINE", "data"]
end

feature "object.custom_time" do
  o = put bucket("obj-time"), "o"
  o.custom_time = time = DateTime.new(2024, 1, 2)
  eq o.reload!.custom_time, time
  raises(BadRequest) { o.custom_time = time - 1 }
end

def contexts(**values)
  API::Object::Contexts.new custom: values.to_h { |k, v| [k.to_s, v && API::ObjectCustomContextPayload.new(value: v)] }
end

feature "object.contexts" do
  b = bucket "obj-ctx"
  o = put b, "o"
  o.contexts = contexts dept: "hr", tier: "1"
  got = b.file("o").contexts.custom
  eq got.transform_values(&:value), { "dept" => "hr", "tier" => "1" }
  ok got["dept"].create_time && got["dept"].update_time, "createTime and updateTime"
  full = CONTROL.view_object_full_context name: CONTROL.object_path(project: "_", bucket: b.name, object: "o"), context_key: "dept"
  eq [full.type, full.key, full.value, full.create_time.nil?], [:CUSTOM, "dept", "hr", false]
  o.update { |f| f.contexts = contexts dept: "it", tier: nil }
  eq b.file("o").contexts.custom.transform_values(&:value), { "dept" => "it" }
  o.contexts = nil
  eq b.file("o").contexts&.custom.to_h, {}
end

feature "object.delete" do
  b = bucket "obj-del"
  o = put b, "o"
  eq o.delete, true
  eq b.file("o"), nil
  raises(NotFound) { o.delete }
end

feature "object.delete_precondition" do
  b = bucket "obj-delcond"
  o = put b, "o"
  raises(Precondition) { o.delete if_generation_match: 1 }
  raises(Precondition) { o.delete if_metageneration_match: 9 }
  o.delete if_generation_match: o.generation, if_metageneration_match: 1
  eq b.file("o"), nil
end

# ---- listing ----

feature "list.all" do
  b = filled "ls", "b", "a/2", "a/1", "A"
  eq names(b.files), %w[A a/1 a/2 b]
  eq names(b.find_files(max: 2)), %w[A a/1]
end

feature "list.prefix" do
  eq names(filled("ls-prefix", "a/1", "a/2", "b").files(prefix: "a/")), %w[a/1 a/2]
end

feature "list.delimiter" do
  list = filled("ls-delim", "a/1", "a/2", "b", "c/d/e").files delimiter: "/"
  eq [names(list), list.prefixes], [["b"], %w[a/ c/]]
end

na "list.trailing_delimiter", "no include_trailing_delimiter option in Bucket#files"

feature "list.paged" do
  b = filled "ls-page", *%w[a b c d e]
  page = first = b.files(max: 2)
  pages = [names(page)]
  pages << names(page = page.next) while page.next?
  eq pages, [%w[a b], %w[c d], %w[e]]
  eq names(b.files(token: first.token)), %w[c d e]
  eq names(first.all), %w[a b c d e]
  eq names(first.all(request_limit: 1)), %w[a b c d]
end

na "list.offsets", "no start_offset or end_offset option in Bucket#files"

feature "list.glob" do
  eq names(filled("ls-glob", "a.txt", "d/b.txt", "d/c.jpg").files(match_glob: "**/*.txt")), %w[a.txt d/b.txt]
end

feature "list.versions" do
  b = filled "ls-ver", "o", "o", "p", versioning: true
  eq names(b.files(versions: true)), %w[o o p]
  generations = b.file("o").generations.map(&:generation)
  eq [generations.size, generations.uniq.size], [2, 2]
end

feature "list.soft_deleted" do
  b = filled "ls-soft", "o"
  b.file("o").delete
  eq b.files.to_a, []
  list = b.files soft_deleted: true
  eq names(list), ["o"]
  ok list[0].soft_delete_time && list[0].hard_delete_time, "softDeleteTime and hardDeleteTime"
end

na "list.fields", "no fields option in Bucket#files"

feature "list.folders_as_prefixes" do
  b = hns "ls-folders"
  CONTROL.create_folder parent: CONTROL.bucket_path(project: "_", bucket: b.name), folder_id: "empty/"
  list = b.files delimiter: "/", include_folders_as_prefixes: true
  eq [names(list), list.prefixes], [[], ["empty/"]]
end

feature "list.context_filter" do
  b = filled "ls-ctx", "a", "b"
  b.file("a").contexts = contexts k: "v"
  eq names(b.files(filter: 'contexts."k"="v"')), ["a"]
  eq names(b.files(filter: '-contexts."k":*')), ["b"]
end

# ---- copy, compose, move ----

feature "copy.same_bucket" do
  b = bucket "cp"
  o = put b, "o", "x", metadata: { "k" => "v" }, content_type: "a/b"
  c = o.copy "c", acl: "publicRead"
  eq [read(c), c.metadata, c.content_type, c.acl.readers.include?("allUsers")], ["x", { "k" => "v" }, "a/b", true]
end

feature "copy.cross_bucket" do
  a, b = filled("cp-from", "o"), bucket("cp-to")
  a.file("o").copy b, "p"
  a.file("o").copy b.name, "q"
  eq [read(b.file("p")), read(b.file("q"))], %w[data data]
end

feature "copy.override_metadata" do
  b = bucket "cp-meta"
  o = put b, "o", metadata: { "old" => "1" }, content_type: "a/b", cache_control: "no-cache"
  change = lambda do |f|
    f.metadata = { "new" => "2" }
    f.content_type = "c/d"
  end
  o.copy "c", &change
  o.copy "d", force_copy_metadata: true, &change
  got = b.file "c"
  eq [got.metadata, got.content_type], [{ "new" => "2" }, "c/d"]
  got = b.file "d"
  eq [got.metadata, got.content_type, got.cache_control], [{ "new" => "2" }, "c/d", "no-cache"]
end

feature "copy.precondition" do
  b = filled "cp-cond", "o", "c"
  o = b.file "o"
  raises(Precondition) { o.rewrite "c", if_generation_match: 0 }
  raises(Precondition) { o.rewrite "c", if_metageneration_match: 9 }
  raises(Precondition) { o.rewrite "d", if_source_generation_match: 1 }
  raises(Precondition) { o.rewrite "d", if_source_metageneration_match: 9 }
  o.rewrite "d", if_generation_match: 0, if_source_generation_match: o.generation, if_source_metageneration_match: 1
end

feature "copy.generation" do
  b = bucket "cp-gen", versioning: true
  old = put(b, "o", "old").generation
  put(b, "o", "new").copy "o", generation: old
  eq read(b.file("o")), "old"
end

na "rewrite.multi_call", "no max_bytes_rewritten_per_call option in File#rewrite, and the rewrite token is not exposed"

feature "compose.basic", note: "componentCount is not exposed by File" do
  b = bucket "compose"
  c = b.compose([put(b, "1", "a"), "2"].tap { put b, "2", "b" }, "c", acl: "publicRead") { |f| f.content_type = "a/b" }
  eq [read(c), c.md5, c.content_type, c.acl.readers.include?("allUsers")], ["ab", nil, "a/b", true]
  eq read(b.compose_file(%w[1 c], "d")), "aab"
  eq read(b.combine(%w[1 1], "e")), "aa"
end

feature "compose.precondition" do
  b = filled "compose-cond", "1", "2"
  sources = [b.file("1"), b.file("2")]
  generations = sources.map(&:generation)
  b.compose sources, "c", if_source_generation_match: generations, if_generation_match: 0
  raises(Precondition) { b.compose sources, "c", if_source_generation_match: [generations[0], 1] }
  raises(Precondition) { b.compose sources, "c", if_generation_match: 0 }
  raises(Precondition) { b.compose sources, "c", if_metageneration_match: 9 }
end

feature "compose.delete_sources" do
  b = filled "compose-del", "1", "2"
  b.compose %w[1 2], "c", delete_source_objects: true
  eq names(b.files), ["c"]
end

feature "move.object" do
  b = filled "move", "o"
  moved = b.move_file "o", "m", if_generation_match: 0, if_source_metageneration_match: 1, fields: "name"
  eq [moved.name, names(b.files), read(b.file("m"))], ["m", ["m"], "data"]
  raises(Precondition) { b.move_file "m", "n", if_source_generation_match: 1 }
end

# ---- versions, soft delete, holds ----

feature "version.lifecycle" do
  b = bucket "ver", versioning: true
  generation = put(b, "o").generation
  b.file("o").delete
  eq b.file("o"), nil
  old = b.file "o", generation: generation
  eq read(old), "data"
  old.delete generation: true # its own generation
  eq b.files(versions: true).to_a, []
end

feature "soft.restore" do
  b = bucket "soft"
  generation = put(b, "o").generation
  b.file("o").delete
  ok b.file("o", generation: generation, soft_deleted: true).soft_delete_time, "softDeleteTime"
  restored = b.restore_file "o", generation, copy_source_acl: true, if_generation_match: 0, projection: "full"
  ok restored.generation != generation, "new generation"
  eq read(b.file("o")), "data"
end

def held(o)
  raises(Forbidden) { o.delete }
  yield
  o.delete
end

feature "hold.temporary" do
  b = bucket "hold-t"
  o = put b, "o"
  o.set_temporary_hold!
  eq b.file("o").temporary_hold?, true
  held(o) { o.release_temporary_hold! }
  p = put b, "p", temporary_hold: true
  held(p) { p.release_temporary_hold! }
end

feature "hold.event_based" do
  b = bucket "hold-e"
  o = put b, "o", event_based_hold: true
  eq b.file("o").event_based_hold?, true
  held(o) { o.release_event_based_hold! }
  p = put b, "p"
  p.set_event_based_hold!
  held(p) { p.release_event_based_hold! }
end

feature "retention.object" do
  b = bucket "retention", enable_object_retention: true
  time = soon 3600
  o = put b, "o"
  o.retention = { mode: "Unlocked", retain_until_time: time }
  o.reload!
  eq [o.retention_mode, o.retention_retain_until_time, o.retention.mode], ["Unlocked", time, "Unlocked"]
  ok o.retention_expires_at, "retentionExpirationTime"
  raises(Forbidden) { o.delete }
  clear = { mode: nil, retain_until_time: nil }
  raises(Forbidden, BadRequest) { o.retention = clear }
  o.retention = { **clear, override_unlocked_retention: true }
  o.delete
  p = put b, "p"
  p.retention = { mode: "Locked", retain_until_time: time }
  raises(Forbidden) { p.retention = { mode: "Locked", retain_until_time: soon(60), override_unlocked_retention: true } }
end

# ---- encryption ----

KEY, KEY2 = "k" * 32, "K" * 32

feature "csek.roundtrip" do
  b = bucket "csek"
  put b, "o", "secret", encryption_key: KEY
  o = b.file "o", encryption_key: KEY
  eq [read(o, encryption_key: KEY), o.encryption_key_sha256, o.md5], ["secret", Digest::SHA256.digest(KEY), Digest::MD5.base64digest("secret")]
end

feature "csek.wrong_key" do
  o = put bucket("csek-wrong"), "o", encryption_key: KEY
  raises(BadRequest) { o.download }
  raises(BadRequest) { o.download encryption_key: KEY2 }
end

feature "csek.rotate" do
  o = put bucket("csek-rotate"), "o", "secret", encryption_key: KEY
  new = o.rotate encryption_key: KEY, new_encryption_key: KEY2
  eq read(new, encryption_key: KEY2), "secret"
  raises(BadRequest) { new.download encryption_key: KEY }
  managed = new.rotate encryption_key: KEY2, new_kms_key: KMS
  eq read(managed), "secret"
  ok managed.kms_key.start_with?(KMS)
end

feature "csek.resumable" do
  o = connect(upload_chunk_size: 256 * 1024).create_bucket("ruby-csek-res").create_file io(DATA), "o", encryption_key: KEY
  eq [read(o, encryption_key: KEY, range: 5..9), read(o, encryption_key: KEY)], [DATA[5..9], DATA]
end

feature "csek.compose_copy" do
  b = bucket "csek-compose"
  sources = %w[1 2].map { |n| put b, n, n, encryption_key: KEY }
  eq read(b.compose(sources, "c", encryption_key: KEY), encryption_key: KEY), "12"
  eq read(sources[0].copy("same-key", encryption_key: KEY), encryption_key: KEY), "1"
  eq read(sources[0].rewrite("plain", encryption_key: KEY)), "1"
end

# ---- access control ----

USER = "user-a@b.c"

# Each predefined ACL has several names; all of them have to arrive as the same rule.
def predefined(acl, *aliases, reader)
  aliases.each do |name|
    acl.private!
    acl.public_send name
    ok acl.readers.any? { |e| e.start_with? reader }, name
  end
end

AUTH = %i[auth! authenticatedRead! auth_read! authenticated! authenticated_read!].freeze

def exercise(acl)
  acl.reload!
  eq acl.add_reader(USER), USER
  eq acl.refresh! && acl.readers.include?(USER), true
  eq acl.add_owner(USER), USER
  acl.reload!
  eq [acl.owners.include?(USER), acl.readers.include?(USER)], [true, false]
  eq acl.delete(USER), true
  acl.reload!
  eq acl.owners.include?(USER), false
end

feature "acl.bucket" do
  b = bucket "acl"
  exercise b.acl
  b.acl.add_writer USER
  eq fresh(b).acl.writers.include?(USER), true
  b.acl.public!
  eq b.acl.readers, ["allUsers"]
  b.acl.public_write!
  eq b.acl.writers, ["allUsers"]
  b.acl.auth! if_metageneration_match: b.reload!.metageneration
  eq b.acl.readers, ["allAuthenticatedUsers"]
  predefined b.acl, *AUTH, "allAuthenticatedUsers"
  predefined b.acl, :publicRead!, :public_read!, "allUsers"
  predefined b.acl, :project_private!, :projectPrivate!, "project-viewers-"
  b.acl.publicReadWrite!
  eq b.acl.writers, ["allUsers"]
  b.acl.private!
  eq [b.acl.readers, b.acl.writers], [[], []]
end

feature "acl.default_object" do
  b = bucket "acl-default"
  exercise b.default_acl
  b.default_acl.add_reader USER
  eq put(b, "o").acl.readers.include?(USER), true
  b.default_acl.public!
  eq [b.default_acl.readers, put(b, "p").acl.readers], [["allUsers"], ["allUsers"]]
  b.default_acl.auth!
  eq b.default_acl.readers, ["allAuthenticatedUsers"]
  b.default_acl.owner_full!
  ok b.default_acl.owners.any? { |e| e.start_with? "project-owners-" }, "bucket owners as OWNER"
  predefined b.default_acl, *AUTH, "allAuthenticatedUsers"
  predefined b.default_acl, :publicRead!, :public_read!, "allUsers"
  predefined b.default_acl, :owner_read!, :bucketOwnerRead!, "project-owners-"
  predefined b.default_acl, :project_private!, :projectPrivate!, "project-viewers-"
  b.default_acl.bucketOwnerFullControl!
  eq b.default_acl.readers, []
  b.default_acl.private!
  eq b.default_acl.readers, []
end

feature "acl.object" do
  o = put bucket("acl-obj"), "o"
  exercise o.acl
  o.acl.public!
  eq o.acl.readers, ["allUsers"]
  o.acl.auth! if_generation_match: o.generation
  eq o.acl.readers, ["allAuthenticatedUsers"]
  o.acl.owner_full!
  ok o.acl.owners.any? { |e| e.start_with? "project-owners-" }, "bucket owners as OWNER"
  predefined o.acl, *AUTH, "allAuthenticatedUsers"
  predefined o.acl, :publicRead!, :public_read!, "allUsers"
  predefined o.acl, :owner_read!, :bucketOwnerRead!, "project-owners-"
  predefined o.acl, :project_private!, :projectPrivate!, "project-viewers-"
  o.acl.bucketOwnerFullControl!
  eq o.acl.readers, []
  o.acl.private!
  eq o.acl.readers, []
  raises(Precondition) { o.acl.public! if_metageneration_match: 99 }
end

feature "acl.entities" do
  b = bucket "acl-kinds"
  entities = %W[user-u@b.c group-g@b.c domain-b.c project-viewers-#{b.acl.owners[0][/\d+/]} allUsers allAuthenticatedUsers]
  entities.each { |e| b.acl.add_reader e }
  eq entities - b.acl.tap(&:reload!).readers, []
end

VIEWER = "roles/storage.objectViewer"

feature "iam.get_set" do
  b = bucket "iam"
  p = b.policy
  p.add VIEWER, "allUsers"
  b.update_policy p
  eq b.policy.role(VIEWER), ["allUsers"]
  b.policy { |x| x.add VIEWER, "user:a@b.c" }
  b.policy { |x| x.remove VIEWER, "allUsers" }
  p = b.policy
  eq p.roles[VIEWER], ["user:a@b.c"]
  eq p.deep_dup.tap { |copy| copy.add VIEWER, "allUsers" } && p.role(VIEWER), ["user:a@b.c"]
  p.roles.delete VIEWER
  b.policy = p
  eq [b.policy.roles.key?(VIEWER), b.policy.etag.nil?], [false, false]
end

feature "iam.etag_conflict" do
  b = bucket "iam-etag"
  p = b.policy
  b.policy { |x| x.add VIEWER, "allAuthenticatedUsers" }
  p.add VIEWER, "allUsers"
  raises(Precondition) { b.update_policy p }
end

feature "iam.conditions" do
  b = bucket "iam-cond"
  condition = { title: "t", description: "d", expression: 'resource.name.startsWith("x")' }
  b.policy requested_policy_version: 3 do |p|
    p.version = 3
    p.bindings.insert({ role: VIEWER, members: ["user:a@b.c"], condition: condition })
  end
  p = b.policy requested_policy_version: 3
  got = p.bindings.find(&:condition)
  eq [p.version, got.role, got.members, got.condition.to_gapi], [3, VIEWER, ["user:a@b.c"], condition]
  got.condition.title = "t2"
  got.condition.description = "d2"
  got.condition.expression = "true"
  got.members = ["user:x@y.z"]
  got.role = "roles/storage.admin"
  got = b.update_policy(p).bindings.find(&:condition)
  eq [got.role, got.members, got.condition.title, got.condition.description, got.condition.expression], ["roles/storage.admin", ["user:x@y.z"], "t2", "d2", "true"]
  p = b.policy requested_policy_version: 3
  p.bindings.remove p.bindings.find(&:condition)
  b.policy = p
  eq b.policy(requested_policy_version: 3).bindings.any?(&:condition), false
end

feature "iam.test_permissions" do
  want = %w[storage.objects.get storage.objects.list]
  eq bucket("iam-test").test_permissions(*want), want
end

# ---- signed URLs ----

RSA = OpenSSL::PKey::RSA.new JSON.parse(File.read(SA))["private_key"]
V4 = { version: :v4, expires: 300 }.freeze

feature "signed.v4_get" do
  b = bucket "sig"
  o = put b, "a b+é"
  eq http("GET", o.signed_url(**V4)).body, "data"
  eq http("GET", b.signed_url(o.name, **V4, issuer: "x@y.z", signing_key: RSA)).body, "data"
  eq http("GET", GCS.signed_url(b.name, o.name, **V4, client_email: "x@y.z", signer: ->(s) { RSA.sign "SHA256", s })).body, "data"
  ok http("GET", b.signed_url(**V4)).body.include?("<Key>"), "bucket listing"
end

feature "signed.v4_put" do
  b = bucket "sig-put"
  type = { "Content-Type" => "a/b" }
  eq status("PUT", b.signed_url("o", method: "PUT", headers: type, **V4), "x", type), 200
  eq [b.file("o").content_type, read(b.file("o"))], ["a/b", "x"]
end

feature "signed.v4_headers_query" do
  b = bucket "sig-hdr"
  meta = { "x-goog-meta-k" => "v" }
  eq status("PUT", b.signed_url("o", method: "PUT", headers: meta, **V4), "x", meta), 200
  o = b.file "o"
  eq o.metadata, { "k" => "v" }
  query = { "response-content-disposition" => "attachment; filename=f", "response-content-type" => "q/r" }
  res = http "GET", o.signed_url(query: query, **V4)
  eq [res["Content-Disposition"], res["Content-Type"]], ["attachment; filename=f", "q/r"]
end

feature "signed.v4_resumable" do
  b = bucket "sig-res"
  start = { "x-goog-resumable" => "start" }
  res = http "POST", b.signed_url("o", method: "POST", headers: start, **V4), "", start
  eq res.code, "201"
  eq status("PUT", res["Location"], "resumed"), 200
  eq read(b.file("o")), "resumed"
end

feature "signed.v4_delete" do
  b = filled "sig-del", "o"
  eq status("DELETE", b.file("o").signed_url(method: "DELETE", **V4)), 204
  eq b.file("o"), nil
end

feature "signed.v2_get" do
  b = bucket "sig-v2"
  o = put b, "o"
  eq http("GET", o.signed_url(version: :v2)).body, "data"
  eq http("GET", GCS.signed_url(b.name, "o", expires: 60)).body, "data" # version 2 is still the default
  md5 = Digest::MD5.base64digest "x"
  url = b.signed_url "p", method: "PUT", content_type: "a/b", content_md5: md5, headers: { "x-goog-meta-k" => "v" }
  eq status("PUT", url, "x", { "Content-Type" => "a/b", "Content-MD5" => md5, "x-goog-meta-k" => "v" }), 200
  eq [b.file("p").content_type, b.file("p").metadata], ["a/b", { "k" => "v" }]
end

feature "signed.expired" do
  o = put bucket("sig-exp"), "o"
  urls = [o.signed_url(version: :v4, expires: 1), o.signed_url(version: :v2, expires: 1)]
  sleep 2.2
  v4, v2 = urls.map { |u| http "GET", u }
  eq [v4.code, v4.body.include?("ExpiredToken"), v2.code], ["400", true, "400"]
end

feature "signed.url_styles", note: "the bucket-bound host name is only generated; it needs DNS and a load balancer to be served" do
  o = put bucket("sig-style"), "o"
  url = URI o.signed_url(virtual_hosted_style: true, **V4)
  eq [url.host, url.port], ["ruby-sig-style.gcs", 4443]
  eq http("GET", HOST + url.request_uri, nil, { "Host" => "#{url.host}:#{url.port}" }).body, "data"
  ok o.signed_url(bucket_bound_hostname: "cdn.test", scheme: "HTTPS", **V4).start_with?("https://cdn.test/o?")
end

def post_form(url, fields, data, host: nil)
  form = fields.map { |k, v| [k.to_s, v] } << ["file", io(data), { filename: "f" }]
  uri = URI url
  request = Net::HTTP::Post.new uri
  request["Host"] = host if host
  request.set_form form, "multipart/form-data"
  Net::HTTP.start(uri.host, uri.port) { |h| h.request request }.code.to_i
end

feature "signed.post_policy", note: "the SDK hard-codes https://storage.googleapis.com in the form's URL, so the test replaces the host" do
  b = bucket "sig-post"
  policy = ->(**o) { b.generate_signed_post_policy_v4 "o", expires: 300, conditions: [["content-length-range", 0, 4]], fields: { "x-goog-meta-k" => "v" }, **o }
  form = policy.call
  url = form.url.sub "https://storage.googleapis.com", HOST
  eq post_form(url, form.fields, "too long"), 400
  eq post_form(url, form.fields, "fine"), 204
  eq [b.file("o").metadata, read(b.file("o"))], [{ "k" => "v" }, "fine"]
  hosted = policy.call virtual_hosted_style: true, issuer: "x@y.z", signing_key: RSA
  eq hosted.url, "https://#{b.name}.storage.googleapis.com/"
  eq post_form("#{HOST}/", hosted.fields, "host", host: "#{b.name}.storage.googleapis.com"), 204
  eq read(b.file("o")), "host"
  old = b.post_object "o", policy: { expiration: (Time.now + 300).utc.iso8601, conditions: [["starts-with", "$key", ""]] }
  eq [old.url, old.fields[:key]], ["https://storage.googleapis.com", "#{b.name}/o"]
  ok RSA.public_key.verify("SHA256", Base64.decode64(old.fields[:signature]), old.fields[:policy]), "V2 signature"
  eq post_form("#{HOST}/", old.fields, "legacy"), 204
  eq read(b.file("o")), "legacy"
end

# ---- other resources ----

feature "notification.crud" do
  b = bucket "notif"
  n = b.create_notification "topic", custom_attrs: { "a" => "b" }, event_types: %w[finalize delete], prefix: "p/", payload: :json
  eq b.new_notification("projects/p/topics/t", payload: false).payload, "NONE"
  eq b.notifications.size, 2
  got = b.notification n.id
  eq [got.topic, got.custom_attrs, got.event_types, got.prefix, got.payload, got.bucket, got.kind],
     ["//pubsub.googleapis.com/projects/#{PROJECT}/topics/topic", { "a" => "b" }, %w[OBJECT_FINALIZE OBJECT_DELETE], "p/", "JSON_API_V1", b.name, "storage#notification"]
  ok got.api_url.end_with?("/notificationConfigs/#{n.id}"), "selfLink"
  eq got.delete, true
  eq [b.find_notification(n.id), b.find_notifications.size], [nil, 1]
end

feature "hmac.crud" do
  mail = "ruby@x.iam.gserviceaccount.com"
  k = GCS.create_hmac_key mail
  other = GCS.create_hmac_key mail, project_id: PROJECT
  eq [k.secret.size, k.state, k.active?, k.service_account_email, k.project_id], [40, "ACTIVE", true, mail, PROJECT]
  ok k.id && k.etag && k.created_at && k.updated_at && k.api_url, "id, etag, times, selfLink"
  keys = [k, other].map(&:access_id).sort
  eq GCS.hmac_keys(service_account_email: mail).map(&:access_id).sort, keys
  page = GCS.hmac_keys service_account_email: mail, max: 1
  eq [page.size, page.next?, page.next.size], [1, true, 1]
  eq page.all.map(&:access_id).sort & keys, keys
  raises(BadRequest) { k.delete! }
  k.inactive!
  eq [k.inactive?, GCS.hmac_key(k.access_id).state], [true, "INACTIVE"]
  k.active!
  eq k.refresh!.active?, true
  [k, other].each { |x| x.inactive!.delete! }
  eq [k.deleted?, k.reload!.state], [true, "DELETED"]
  eq [GCS.hmac_keys(service_account_email: mail).size, GCS.hmac_keys(service_account_email: mail, show_deleted_keys: true).size], [0, 2]
end

feature "project.service_account" do
  ok GCS.service_account_email.include?("@")
  eq [GCS.project_id, GCS.project, GCS.universe_domain], [PROJECT, PROJECT, "googleapis.com"]
end

na "batch.requests", "google-cloud-storage has no batch method (only the generated google-apis-storage_v1 underneath does)"

# ---- transfer helpers ----

na "transfer.upload_many", "no parallel transfer helper in the gem"
na "transfer.download_many", "no parallel transfer helper in the gem"
na "transfer.chunked_upload", "no XML multipart or parallel composite upload in the gem"
na "transfer.chunked_download", "no parallel ranged download in the gem"

# ---- folders ----

feature "folder.crud" do
  b = hns "folders"
  parent = CONTROL.bucket_path project: "_", bucket: b.name
  path = ->(id) { CONTROL.folder_path project: "_", bucket: b.name, folder: id }
  list = ->(**options) { names CONTROL.list_folders(parent: parent, **options) }
  f = CONTROL.create_folder parent: parent, folder_id: "a/"
  eq [f.name, f.metageneration, f.create_time.nil?], ["projects/_/buckets/ruby-folders/folders/a/", 1, false]
  raises(Conflict) { CONTROL.create_folder parent: parent, folder_id: "a/" }
  raises(Google::Cloud::Error) { CONTROL.create_folder parent: parent, folder_id: "b/c/" }
  CONTROL.create_folder parent: parent, folder_id: "b/c/", recursive: true
  eq CONTROL.get_folder(name: path["b/c/"], if_metageneration_match: 1).name, path["b/c/"]
  raises(Precondition) { CONTROL.get_folder name: path["b/c/"], if_metageneration_match: 9 }
  raises(Google::Cloud::AbortedError) { CONTROL.get_folder name: path["b/c/"], if_metageneration_not_match: 1 }

  eq list[page_size: 1], %w[a/ b/ b/c/].map(&path)
  eq list[prefix: "b/"], %w[b/ b/c/].map(&path)
  eq list[delimiter: "/"], %w[a/ b/].map(&path)
  eq list[lexicographic_start: "b/", lexicographic_end: "b/c/"], [path["b/"]]
  pages = CONTROL.list_folders(parent: parent, page_size: 2).each_page
  eq pages.map { |page| names page }, [%w[a/ b/].map(&path), [path["b/c/"]]]

  raises(Precondition) { CONTROL.delete_folder name: path["b/"] }
  CONTROL.delete_folder name: path["a/"]
  raises(NotFound) { CONTROL.get_folder name: path["a/"] }
  put b, "b/c/o"
  op = CONTROL.delete_folder_recursive name: path["b/"]
  op.wait_until_done!
  eq [op.response?, list[], names(b.files)], [true, [], []]
end

feature "folder.rename" do
  b = hns "rename"
  path = ->(id) { CONTROL.folder_path project: "_", bucket: b.name, folder: id }
  CONTROL.create_folder parent: CONTROL.bucket_path(project: "_", bucket: b.name), folder_id: "old/"
  put b, "old/x"
  op = CONTROL.rename_folder name: path["old/"], destination_folder_id: "new/"
  op.wait_until_done!
  eq [op.response?, op.response.name], [true, path["new/"]]
  eq [op.metadata.source_folder_id, op.metadata.destination_folder_id], ["old/", "new/"]
  eq [names(b.files), read(b.file("new/x"))], [["new/x"], "data"]
  raises(NotFound) { CONTROL.get_folder name: path["old/"] }

  # The operation can be looked up again by its name.
  again = CONTROL.operations_client.get_operation name: op.name
  eq [again.done?, again.response.name], [true, path["new/"]]
end

feature "managed_folder.crud" do
  b = bucket("managed") { |u| u.uniform_bucket_level_access = true }
  parent = CONTROL.bucket_path project: "_", bucket: b.name
  path = ->(id) { CONTROL.managed_folder_path project: "_", bucket: b.name, managed_folder: id }
  name = path["a/"]
  f = CONTROL.create_managed_folder parent: parent, managed_folder_id: "a/"
  eq [f.name, f.metageneration, f.create_time.nil?], ["projects/_/buckets/ruby-managed/managedFolders/a/", 1, false]
  raises(Conflict) { CONTROL.create_managed_folder parent: parent, managed_folder_id: "a/" }
  CONTROL.create_managed_folder parent: parent, managed_folder_id: "b/"
  eq CONTROL.get_managed_folder(name: name).name, name
  eq names(CONTROL.list_managed_folders(parent: parent, page_size: 1)), %w[a/ b/].map(&path)
  eq names(CONTROL.list_managed_folders(parent: parent, prefix: "b")), [path["b/"]]

  policy = CONTROL.get_iam_policy resource: name
  policy.bindings << Google::Iam::V1::Binding.new(role: "roles/storage.objectViewer", members: ["allUsers"])
  CONTROL.set_iam_policy resource: name, policy: policy
  eq CONTROL.get_iam_policy(resource: name).bindings.map { |x| [x.role, x.members.to_a] }, [["roles/storage.objectViewer", ["allUsers"]]]
  eq CONTROL.test_iam_permissions(resource: name, permissions: ["storage.objects.get"]).permissions.to_a, ["storage.objects.get"]
  cache = { policies: { "us-central1-a" => { rapid_cache_id: "us-central1-a", ingest_on_write: :INGEST_ON_WRITE_ENABLED } } }
  CONTROL.update_managed_folder managed_folder: { name: name, rapid_cache_config: cache }, update_mask: { paths: ["rapid_cache_config"] }
  eq CONTROL.get_managed_folder(name: name).rapid_cache_config.to_h, cache

  put b, "a/x"
  raises(Precondition) { CONTROL.delete_managed_folder name: name }
  CONTROL.delete_managed_folder name: name, allow_non_empty: true
  raises(NotFound) { CONTROL.get_managed_folder name: name }
  eq names(b.files), ["a/x"]
end

feature "folder.storage_layout" do
  layout = lambda do |bucket|
    l = CONTROL.get_storage_layout name: CONTROL.storage_layout_path(project: "_", bucket: bucket)
    [l.name, l.location, l.location_type, l.hierarchical_namespace&.enabled || false]
  end
  bucket("layout", location: "EUROPE-WEST1", hierarchical_namespace: { enabled: true }) { |u| u.uniform_bucket_level_access = true }
  bucket "layout-flat"
  eq layout["ruby-layout"], ["projects/_/buckets/ruby-layout/storageLayout", "EUROPE-WEST1", "region", true]
  eq layout["ruby-layout-flat"], ["projects/_/buckets/ruby-layout-flat/storageLayout", "US", "multi-region", false]
  raises(NotFound) { layout["ruby-nope"] }
end

%w[append.upload append.takeover read.multi_range].each do |name|
  na name, "no gRPC transport in google-cloud-storage, and google-cloud-storage-control has no object methods"
end

# ---- client behaviour ----

na "client.emulator_env", "the gem does not read STORAGE_EMULATOR_HOST; use the endpoint option or Storage.configure"

feature "client.endpoint_option" do
  b = connect(timeout: 30, open_timeout: 5, read_timeout: 30, send_timeout: 30, retries: 1, max_elapsed_time: 60, max_interval: 2, multiplier: 2)
      .add_custom_header("x-goog-custom", "1").add_custom_headers({ "x-goog-other" => "2" }).create_bucket "ruby-endpoint"
  eq read(put(b, "o")), "data"
  eq read(Storage.anonymous(endpoint: ENDPOINT).bucket(b.name).file("o")), "data"
  token = Google::Auth::BearerTokenCredentials.make_creds token: "any", expires_at: Time.now + 3600
  eq names(Storage.new(project_id: PROJECT, credentials: Storage::Credentials.new(token), endpoint: ENDPOINT).bucket(b.name).files), ["o"]
  Storage.configure { |c| c.endpoint = ENDPOINT }
  eq [Google::Cloud.new(PROJECT, CREDENTIALS).storage, Google::Cloud.storage(PROJECT, CREDENTIALS)].map { |s| s.bucket(b.name).name }, [b.name] * 2
end

feature "client.error_details" do
  e = raises(NotFound) { GCS.bucket("ruby-nope", skip_lookup: true).reload! }
  error = JSON.parse(e.body)["error"]
  eq [e.status_code, error["code"], error["errors"][0]["reason"]], [404, 404, "notFound"]
  ok e.message.include?("does not exist"), "message #{e.message}"
end

feature "client.retry" do
  b = bucket "retry"
  put b, "retry-me"
  fault method: "GET", path: "ruby-retry/o/retry-me", status: 503, times: 2
  eq b.file("retry-me").size, 4
  fault method: "POST", path: "name=retry-upload", status: 503, times: 2
  eq put(b, "retry-upload", if_generation_match: 0).size, 4 # writes are only retried with a precondition
  fault method: "POST", path: "name=retry-never", status: 503
  raises(Google::Cloud::UnavailableError) { put b, "retry-never" }
end

# A proxy to the emulator that resets its first connection in the middle of the response.
def resetting_proxy(requests, after:)
  server = TCPServer.new "127.0.0.1", 0
  Thread.new do
    while (client = server.accept)
      requests << (head = client.gets "\r\n\r\n")
      upstream = TCPSocket.new URI(HOST).host, URI(HOST).port
      upstream.write head
      next Thread.new(client, upstream) { |c, u| IO.copy_stream u, c } if requests.size > 1
      IO.copy_stream upstream, client, after
      sleep 0.2 # let the client read it
      client.setsockopt Socket::SOL_SOCKET, Socket::SO_LINGER, [1, 0].pack("ii")
      client.close
    end
  end
  "http://127.0.0.1:#{server.addr[1]}/"
end

feature "client.retry_download", note: "tested with a connection reset; Net::HTTP takes a clean early close for the end, which the SDK reports as FileVerificationError" do
  b = bucket "retry-down"
  o = put b, "broken", DATA
  proxied = connect(endpoint: resetting_proxy(requests = [], after: MB)).bucket(b.name, skip_lookup: true).file("broken", skip_lookup: true)
  eq read(proxied), DATA
  eq [requests.size, requests[1].match?(/^Range: bytes=[1-9]\d+-\r$/)], [2, true]
  fault method: "GET", path: "ruby-retry-down/o/broken", truncate: MB
  raises(Storage::FileVerificationError) { o.download }
end

feature "client.concurrency" do
  b = bucket "parallel"
  got = Array.new(20) { |i| Thread.new { read put(b, "o#{i}", i.to_s) } }.map(&:value)
  eq got, Array.new(20, &:to_s)
end

emit :sdk, { name: "google-cloud-storage", version: Storage::VERSION }
surface Storage, Storage::Project, Storage::Bucket, Storage::Bucket::Updater, Storage::Bucket::List, Storage::Bucket::Acl, Storage::Bucket::DefaultAcl,
        Storage::Bucket::Cors, Storage::Bucket::Cors::Rule, Storage::Bucket::Lifecycle, Storage::Bucket::Lifecycle::Rule,
        Storage::File, Storage::File::Updater, Storage::File::List, Storage::File::Acl, Storage::Policy, Storage::PolicyV1, Storage::PolicyV3,
        Storage::Policy::Bindings, Storage::Policy::Binding, Storage::Policy::Condition, Storage::HmacKey, Storage::HmacKey::List,
        Storage::Notification, Storage::PostObject, Storage::Control, Storage::Control::V2::StorageControl::Client, Storage::Control::V2::StorageControl::Paths
run_all

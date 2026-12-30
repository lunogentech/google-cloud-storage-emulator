package server

import (
	"context"
	"encoding/base64"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/storagepb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// writeMessage is what WriteObjectRequest and BidiWriteObjectRequest have in common.
type writeMessage interface {
	GetUploadId() string
	GetWriteObjectSpec() *storagepb.WriteObjectSpec
	GetWriteOffset() int64
	GetChecksummedData() *storagepb.ChecksummedData
	GetObjectChecksums() *storagepb.ObjectChecksums
	GetFinishWrite() bool
	GetCommonObjectRequestParams() *storagepb.CommonObjectRequestParams
}

func toChecksums(c *storagepb.ObjectChecksums) (out checksums) {
	if c != nil && c.Crc32C != nil {
		out.crc32c = crcString(*c.Crc32C)
	}
	if len(c.GetMd5Hash()) > 0 {
		out.md5 = base64.StdEncoding.EncodeToString(c.Md5Hash)
	}
	return out
}

// newPut turns a specification into the description of the object to store.
func (g grpcStorage) newPut(ctx context.Context, spec *storagepb.WriteObjectSpec, common *storagepb.CommonObjectRequestParams, given *storagepb.ObjectChecksums) (store.Put, checksums, error) {
	res := spec.GetResource()
	c, err := g.rpc(ctx).bucket("bucket", res.GetBucket()).set("name", res.GetName()).set("predefinedAcl", spec.GetPredefinedAcl()).conds(spec).
		common(common).call("storage.objects.insert", nil)
	if err != nil {
		return store.Put{}, checksums{}, err
	}
	p, sums, err := c.newObject(objectBody(res), "")
	if want := toChecksums(given); want != (checksums{}) {
		sums = want
	}
	return p, sums, err
}

func (g grpcStorage) StartResumableWrite(ctx context.Context, req *storagepb.StartResumableWriteRequest) (*storagepb.StartResumableWriteResponse, error) {
	p, sums, err := g.newPut(ctx, req.WriteObjectSpec, req.CommonObjectRequestParams, req.ObjectChecksums)
	if err != nil {
		return nil, err
	}
	id, _, err := g.newSession(p, sums, objectSize(req.WriteObjectSpec))
	return &storagepb.StartResumableWriteResponse{UploadId: id}, err
}

func objectSize(spec *storagepb.WriteObjectSpec) int64 {
	if spec.ObjectSize == nil {
		return -1
	}
	return *spec.ObjectSize
}

// writeStatus is the state of an upload: the object once it is finished.
type writeStatus struct {
	size   int64
	crc32c uint32
	object *storagepb.Object
}

func (w writeStatus) sums() *storagepb.ObjectChecksums {
	if w.object != nil {
		return nil
	}
	return &storagepb.ObjectChecksums{Crc32C: proto.Uint32(w.crc32c)}
}

// writeStatus must be called with the session locked.
func (g grpcStorage) writeStatus(ctx context.Context, x *session) (writeStatus, error) {
	switch {
	case x.cancelled:
		return writeStatus{}, &store.Error{Code: 499, Message: "The upload session was cancelled."}
	case x.err != nil:
		return writeStatus{}, x.err
	case x.done != nil:
		o, err := g.stored(ctx, x.done)
		return writeStatus{object: o}, err
	}
	return writeStatus{size: x.w.Size(), crc32c: x.w.CRC32C()}, nil
}

// stored renders an object that was just written.
func (g grpcStorage) stored(ctx context.Context, o *store.Object) (*storagepb.Object, error) {
	c, err := g.rpc(ctx).call("storage.objects.get", nil)
	if err != nil {
		return nil, err
	}
	c.mode = modeUpload // the writer has the encryption key
	m, err := c.object(o, true)
	if err != nil {
		return nil, err
	}
	return objectProto(m.(map[string]any))
}

func (g grpcStorage) QueryWriteStatus(ctx context.Context, req *storagepb.QueryWriteStatusRequest) (*storagepb.QueryWriteStatusResponse, error) {
	x, err := g.session(req.UploadId)
	if err != nil {
		return nil, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	w, err := g.writeStatus(ctx, x)
	if err != nil {
		return nil, err
	}
	res := &storagepb.QueryWriteStatusResponse{WriteStatus: &storagepb.QueryWriteStatusResponse_PersistedSize{PersistedSize: w.size}, PersistedDataChecksums: w.sums()}
	if w.object != nil {
		res.WriteStatus = &storagepb.QueryWriteStatusResponse_Resource{Resource: w.object}
	}
	return res, nil
}

func (g grpcStorage) CancelResumableWrite(_ context.Context, req *storagepb.CancelResumableWriteRequest) (*storagepb.CancelResumableWriteResponse, error) {
	x, err := g.session(req.UploadId)
	if err != nil {
		return nil, err
	}
	x.abort()
	return &storagepb.CancelResumableWriteResponse{}, nil
}

// upload is the session a stream writes to.
type upload struct {
	g       grpcStorage
	ctx     context.Context
	x       *session
	oneShot bool // the session ends with the stream
}

func (u *upload) open(m writeMessage) (err error) {
	if id := m.GetUploadId(); id != "" {
		u.x, err = u.g.session(id)
		return err
	}
	spec := m.GetWriteObjectSpec()
	if spec == nil {
		return store.Invalid("The first message of the stream must have an upload_id or a write_object_spec.")
	}
	p, sums, err := u.g.newPut(u.ctx, spec, m.GetCommonObjectRequestParams(), m.GetObjectChecksums())
	if err != nil {
		return err
	}
	w, err := u.g.st.NewBlob()
	if err != nil {
		return err
	}
	u.oneShot = true
	u.x = &session{put: p, sums: sums, w: w, total: objectSize(spec)}
	return nil
}

func (u *upload) close() {
	if u.oneShot {
		u.x.abort()
	}
}

// newData checks a message's data and drops what is already there.
func newData(m writeMessage, size int64) ([]byte, error) {
	d := m.GetChecksummedData()
	data := d.GetContent()
	if d != nil && d.Crc32C != nil && *d.Crc32C != store.CRC32C(data) {
		return nil, store.Invalid("The CRC32C of the message (%d) doesn't match its content (%d).", *d.Crc32C, store.CRC32C(data))
	}
	off := m.GetWriteOffset()
	if off < 0 || off > size {
		return nil, status.Errorf(codes.OutOfRange, "write_offset %d is beyond the persisted size of %d bytes.", off, size)
	}
	return data[min(size-off, int64(len(data))):], nil
}

// write handles one message. The status has an object once the upload is finished.
func (u *upload) write(m writeMessage) (writeStatus, error) {
	if u.x == nil {
		if err := u.open(m); err != nil {
			return writeStatus{}, err
		}
	}
	x := u.x
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.cancelled || x.err != nil || x.done != nil {
		return u.g.writeStatus(u.ctx, x)
	}
	data, err := newData(m, x.w.Size())
	if err != nil {
		return writeStatus{}, err
	}
	size := x.w.Size() + int64(len(data))
	if x.total >= 0 && (size > x.total || m.GetFinishWrite() && size < x.total) {
		x.w.Abort()
		x.err = status.Errorf(codes.OutOfRange, "The upload has %d bytes, but %d were declared.", size, x.total)
		return writeStatus{}, x.err
	}
	if _, err := x.w.Write(data); err != nil {
		return writeStatus{}, err
	}
	if m.GetFinishWrite() {
		if _, err := u.g.complete(x, toChecksums(m.GetObjectChecksums())); err != nil {
			return writeStatus{}, err
		}
	}
	return u.g.writeStatus(u.ctx, x)
}

// end is called when the client closes the stream before finishing the upload.
func (u *upload) end() (writeStatus, error) {
	if u.x == nil {
		return writeStatus{}, store.Invalid("The stream has no messages.")
	}
	if u.oneShot {
		return writeStatus{}, store.Invalid("The stream ended without finish_write.")
	}
	u.x.mu.Lock()
	defer u.x.mu.Unlock()
	return u.g.writeStatus(u.ctx, u.x)
}

func (g grpcStorage) WriteObject(st storagepb.Storage_WriteObjectServer) error {
	u := &upload{g: g, ctx: st.Context()}
	defer u.close()
	for {
		var w writeStatus
		m, err := st.Recv()
		ended := err == io.EOF
		if ended {
			w, err = u.end()
		} else if err == nil {
			w, err = u.write(m)
		}
		if err != nil {
			return err
		}
		if ended || w.object != nil {
			res := &storagepb.WriteObjectResponse{WriteStatus: &storagepb.WriteObjectResponse_PersistedSize{PersistedSize: w.size}, PersistedDataChecksums: w.sums()}
			if w.object != nil {
				res.WriteStatus = &storagepb.WriteObjectResponse_Resource{Resource: w.object}
			}
			return st.SendAndClose(res)
		}
	}
}

func bidiStatus(w writeStatus) *storagepb.BidiWriteObjectResponse {
	res := &storagepb.BidiWriteObjectResponse{WriteStatus: &storagepb.BidiWriteObjectResponse_PersistedSize{PersistedSize: w.size}, PersistedDataChecksums: w.sums()}
	if w.object != nil {
		res.WriteStatus = &storagepb.BidiWriteObjectResponse_Resource{Resource: w.object}
	}
	return res
}

// awaitHalfClose gives the client a moment to close its side after finish_write.
// The Java library notes only after sending a message that it was the last one, so
// it takes an object that arrives before that for a protocol error. Its next step
// is to close its side. Other clients may wait for the object first.
func awaitHalfClose(st storagepb.Storage_BidiWriteObjectServer) {
	done := make(chan struct{})
	go func() {
		_, _ = st.Recv() // returns at the latest when the call ends
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Millisecond):
	}
}

func (g grpcStorage) BidiWriteObject(st storagepb.Storage_BidiWriteObjectServer) error {
	m, err := st.Recv()
	if err == nil && (m.GetAppendObjectSpec() != nil || m.GetWriteObjectSpec().GetAppendable()) {
		return g.appendObject(st, m)
	}
	u := &upload{g: g, ctx: st.Context()}
	defer u.close()
	for ; ; m, err = st.Recv() {
		var w writeStatus
		ended := err == io.EOF
		if ended {
			w, err = u.end()
		} else if err == nil {
			w, err = u.write(m)
		}
		if err != nil {
			return err
		}
		if w.object != nil && !ended {
			awaitHalfClose(st)
		}
		if ended || w.object != nil || m.StateLookup {
			if err := st.Send(bidiStatus(w)); err != nil || ended || w.object != nil {
				return err
			}
		}
	}
}

// ---- appendable objects ----

// appender writes to an object that is already visible. Opening another one
// for the same object takes over, the previous one fails from then on.
type appender struct {
	g    grpcStorage
	ctx  context.Context
	o    *store.Object
	w    *store.BlobWriter
	last bool // the object is finalized
}

func (g grpcStorage) openAppend(ctx context.Context, m *storagepb.BidiWriteObjectRequest) (*appender, error) {
	a := &appender{g: g, ctx: ctx}
	if spec := m.GetAppendObjectSpec(); spec != nil {
		r := g.rpc(ctx).bucket("bucket", spec.Bucket).name("object", spec.Object).set("generation", spec.Generation)
		if spec.WriteHandle == nil {
			r.conds(spec)
		}
		c, err := r.call("storage.objects.get", nil)
		if err != nil {
			return nil, err
		}
		g.mu.Lock() // the previous writer must not be in the middle of a write
		defer g.mu.Unlock()
		if a.o, err = c.st.GetObject(c.v["bucket"], c.v["object"], c.int64("generation"), c.conds("if")); err != nil {
			return nil, err
		}
		if !a.o.Unfinalized {
			return nil, status.Error(codes.FailedPrecondition, "The object is finalized and cannot be appended to.")
		}
		if a.w, err = g.st.AppendBlob(a.o); err != nil {
			return nil, err
		}
	} else {
		p, _, err := g.newPut(ctx, m.GetWriteObjectSpec(), m.CommonObjectRequestParams, nil)
		if err != nil {
			return nil, err
		}
		b, err := g.st.GetBucket(p.Bucket, store.Conds{})
		if err != nil {
			return nil, err
		}
		if b.Attrs.Str("storageClass") != "RAPID" {
			return nil, store.Invalid("Appendable objects are only supported in zonal buckets, which have the storage class RAPID.")
		}
		if a.w, err = g.st.NewBlob(); err != nil {
			return nil, err
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		p.Appendable, p.Blob = true, a.w.Snapshot()
		if a.o, err = g.st.PutObject(p); err != nil {
			a.w.Close()
			return nil, err
		}
	}
	g.appenders[a.o.BlobID] = a
	return a, nil
}

func (a *appender) close() {
	a.g.mu.Lock()
	if a.g.appenders[a.o.BlobID] == a {
		delete(a.g.appenders, a.o.BlobID)
	}
	a.g.mu.Unlock()
	a.w.Close()
}

// write handles one message; m is nil at the end of the stream.
func (a *appender) write(m *storagepb.BidiWriteObjectRequest) (writeStatus, error) {
	a.g.mu.Lock()
	defer a.g.mu.Unlock()
	if a.g.appenders[a.o.BlobID] != a {
		return writeStatus{}, status.Error(codes.Aborted, "Another writer has taken over the object.")
	}
	finish := m.GetFinishWrite()
	if m != nil {
		data, err := newData(m, a.w.Size())
		if err != nil {
			return writeStatus{}, err
		}
		if _, err := a.w.Write(data); err != nil {
			return writeStatus{}, err
		}
	}
	if finish {
		want := toChecksums(m.GetObjectChecksums())
		want.md5 = "" // appendable objects have none
		if err := want.verify(a.w.Snapshot()); err != nil {
			return writeStatus{}, err
		}
	}
	if m == nil || finish || m.Flush || m.StateLookup || m.GetAppendObjectSpec() != nil || m.GetWriteObjectSpec() != nil {
		o, err := a.g.st.ExtendObject(a.o, a.w.Snapshot(), finish)
		if err != nil {
			return writeStatus{}, err
		}
		a.o, a.last = o, finish
	}
	return writeStatus{size: a.w.Size(), crc32c: a.w.CRC32C()}, nil
}

func (g grpcStorage) appendObject(st storagepb.Storage_BidiWriteObjectServer, m *storagepb.BidiWriteObjectRequest) error {
	a, err := g.openAppend(st.Context(), m)
	if err != nil {
		return err
	}
	defer a.close()
	for first := true; ; first = false {
		w, err := a.write(m)
		if err != nil {
			return err
		}
		// The first response tells the client the generation.
		if first || a.last {
			if w.object, err = g.stored(st.Context(), a.o); err != nil {
				return err
			}
		}
		if first || a.last || m == nil || m.StateLookup {
			res := bidiStatus(w)
			res.WriteHandle = &storagepb.BidiWriteHandle{Handle: []byte(itoa(a.o.Generation))}
			if err := st.Send(res); err != nil || a.last || m == nil {
				return err
			}
		}
		if m, err = st.Recv(); err == io.EOF {
			m = nil
		} else if err != nil {
			_, _ = a.write(nil) // keep what has arrived
			return err
		}
	}
}

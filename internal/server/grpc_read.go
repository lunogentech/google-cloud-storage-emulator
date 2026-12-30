package server

import (
	"context"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/lunogentech/google-cloud-storage-emulator/internal/gen/storagepb"
	"github.com/lunogentech/google-cloud-storage-emulator/internal/store"
)

// maxChunk is ServiceConstants.MAX_READ_CHUNK_BYTES.
const maxChunk = 2 << 20

// readSpec is what ReadObjectRequest and BidiReadObjectSpec have in common.
type readSpec interface {
	proto.Message
	GetBucket() string
	GetObject() string
	GetGeneration() int64
	GetCommonObjectRequestParams() *storagepb.CommonObjectRequestParams
	GetReadMask() *fieldmaskpb.FieldMask
}

func (g grpcStorage) openRead(ctx context.Context, spec readSpec) (*store.Object, store.BlobReader, *storagepb.Object, error) {
	c, err := g.rpc(ctx).bucket("bucket", spec.GetBucket()).name("object", spec.GetObject()).set("generation", spec.GetGeneration()).conds(spec).
		common(spec.GetCommonObjectRequestParams()).call("storage.objects.get", nil)
	if err != nil {
		return nil, nil, nil, err
	}
	o, body, err := c.st.OpenObject(c.v["bucket"], c.v["object"], c.int64("generation"), c.conds("if"))
	if err != nil {
		return nil, nil, nil, err
	}
	meta, err := func() (*storagepb.Object, error) {
		key, err := encryptionKey(c.r.Header, "X-Goog-")
		if err != nil {
			return nil, err
		}
		if err := o.CheckKey(key); err != nil {
			return nil, err
		}
		m, err := c.object(o, true)
		if err != nil {
			return nil, err
		}
		meta, err := objectProto(m.(map[string]any))
		if err != nil {
			return nil, err
		}
		return meta, readMask(meta, spec.GetReadMask())
	}()
	if err != nil {
		body.Close()
		return nil, nil, nil, err
	}
	return o, body, meta, nil
}

// span resolves an offset, negative from the end, and a length, 0 for all.
func span(offset, length, size int64) (start, end int64, err error) {
	if offset > size || length < 0 {
		return 0, 0, status.Errorf(codes.OutOfRange, "The requested range (offset %d, length %d) is not satisfiable for an object of %d bytes.", offset, length, size)
	}
	if offset < 0 {
		offset = max(0, size+offset)
	}
	if length == 0 || length > size-offset {
		length = size - offset
	}
	return offset, offset + length, nil
}

// chunks passes on the content in messages of the usual size, an empty one if there is none.
func chunks(body io.ReadSeeker, start, end int64, send func(data *storagepb.ChecksummedData, offset int64, last bool) error) error {
	if _, err := body.Seek(start, io.SeekStart); err != nil {
		return err
	}
	for {
		buf := make([]byte, min(maxChunk, end-start))
		if _, err := io.ReadFull(body, buf); err != nil {
			return err
		}
		next := start + int64(len(buf))
		if err := send(&storagepb.ChecksummedData{Content: buf, Crc32C: proto.Uint32(store.CRC32C(buf))}, start, next == end); err != nil {
			return err
		}
		if start = next; start == end {
			return nil
		}
	}
}

func (g grpcStorage) ReadObject(req *storagepb.ReadObjectRequest, st storagepb.Storage_ReadObjectServer) error {
	if req.ReadLimit < 0 {
		return store.Invalid("read_limit must not be negative.")
	}
	o, body, meta, err := g.openRead(st.Context(), req)
	if err != nil {
		return err
	}
	defer body.Close()
	start, end, err := span(req.ReadOffset, req.ReadLimit, o.Size)
	if err != nil {
		return err
	}
	first := &storagepb.ReadObjectResponse{Metadata: meta, ObjectChecksums: &storagepb.ObjectChecksums{Crc32C: proto.Uint32(o.CRC32C), Md5Hash: o.MD5}}
	if req.ReadOffset != 0 || req.ReadLimit != 0 {
		first.ContentRange = &storagepb.ContentRange{Start: start, End: end, CompleteLength: o.Size}
	}
	return chunks(body, start, end, func(data *storagepb.ChecksummedData, _ int64, _ bool) error {
		res := first
		res.ChecksummedData = data
		first = &storagepb.ReadObjectResponse{}
		return st.Send(res)
	})
}

func (g grpcStorage) BidiReadObject(st storagepb.Storage_BidiReadObjectServer) error {
	req, err := st.Recv()
	if err != nil {
		return err
	}
	spec := req.GetReadObjectSpec()
	if spec == nil {
		return store.Invalid("The first message of the stream must have a read_object_spec.")
	}
	o, body, meta, err := g.openRead(st.Context(), spec)
	if err != nil {
		return err
	}
	defer body.Close()
	res := &storagepb.BidiReadObjectResponse{Metadata: meta, ReadHandle: &storagepb.BidiReadHandle{Handle: []byte(o.ETag())}}
	if spec.ReadHandle != nil {
		res.Metadata = nil
	}
	if err := st.Send(res); err != nil {
		return err
	}
	for {
		for _, r := range req.ReadRanges {
			start, end, err := span(r.ReadOffset, r.ReadLength, o.Size)
			if err != nil {
				s := status.Convert(err)
				failed, err := s.WithDetails(&storagepb.BidiReadObjectError{ReadRangeErrors: []*storagepb.ReadRangeError{{ReadId: r.ReadId, Status: s.Proto()}}})
				if err != nil {
					return err
				}
				return failed.Err()
			}
			err = chunks(body, start, end, func(data *storagepb.ChecksummedData, offset int64, last bool) error {
				return st.Send(&storagepb.BidiReadObjectResponse{ObjectDataRanges: []*storagepb.ObjectRangeData{{ChecksummedData: data, RangeEnd: last,
					ReadRange: &storagepb.ReadRange{ReadOffset: offset, ReadLength: int64(len(data.Content)), ReadId: r.ReadId}}}})
			})
			if err != nil {
				return err
			}
		}
		if req, err = st.Recv(); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
	}
}

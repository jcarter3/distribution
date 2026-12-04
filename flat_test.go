package distribution

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"testing"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestFuncsDefaultsToUnsupported(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	var reg Registry = (*Funcs)(nil)
	dgst := digest.FromString("hello")

	if _, err := reg.ResolveBlob(ctx, "repo", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("ResolveBlob err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.ResolveManifest(ctx, "repo", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("ResolveManifest err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.ResolveTag(ctx, "repo", "latest"); !errors.Is(err, ErrUnsupported) {
		t.Errorf("ResolveTag err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.GetBlob(ctx, "repo", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("GetBlob err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.GetBlobRange(ctx, "repo", dgst, 0, 10); !errors.Is(err, ErrUnsupported) {
		t.Errorf("GetBlobRange err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.GetManifest(ctx, "repo", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("GetManifest err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.GetTag(ctx, "repo", "latest"); !errors.Is(err, ErrUnsupported) {
		t.Errorf("GetTag err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.PushBlob(ctx, "repo", v1.Descriptor{}, nil); !errors.Is(err, ErrUnsupported) {
		t.Errorf("PushBlob err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.PushBlobChunked(ctx, "repo", 0); !errors.Is(err, ErrUnsupported) {
		t.Errorf("PushBlobChunked err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.PushBlobChunkedResume(ctx, "repo", "id", 0, 0); !errors.Is(err, ErrUnsupported) {
		t.Errorf("PushBlobChunkedResume err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.MountBlob(ctx, "from", "to", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("MountBlob err = %v, want ErrUnsupported", err)
	}
	if _, err := reg.PushManifest(ctx, "repo", v1.MediaTypeImageManifest, nil, nil); !errors.Is(err, ErrUnsupported) {
		t.Errorf("PushManifest err = %v, want ErrUnsupported", err)
	}
	if err := reg.DeleteBlob(ctx, "repo", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("DeleteBlob err = %v, want ErrUnsupported", err)
	}
	if err := reg.DeleteManifest(ctx, "repo", dgst); !errors.Is(err, ErrUnsupported) {
		t.Errorf("DeleteManifest err = %v, want ErrUnsupported", err)
	}
	if err := reg.DeleteTag(ctx, "repo", "latest"); !errors.Is(err, ErrUnsupported) {
		t.Errorf("DeleteTag err = %v, want ErrUnsupported", err)
	}

	for _, err := range reg.Tags(ctx, "repo", nil) {
		if !errors.Is(err, ErrUnsupported) {
			t.Errorf("Tags err = %v, want ErrUnsupported", err)
		}
	}
	for _, err := range reg.Referrers(ctx, "repo", dgst, nil) {
		if !errors.Is(err, ErrUnsupported) {
			t.Errorf("Referrers err = %v, want ErrUnsupported", err)
		}
	}
	for _, err := range reg.Repositories(ctx, nil) {
		if !errors.Is(err, ErrUnsupported) {
			t.Errorf("Repositories err = %v, want ErrUnsupported", err)
		}
	}
}

type redirectStub struct {
	*Funcs
	url string
}

func (r *redirectStub) RedirectBlob(*http.Request, string, v1.Descriptor) (string, error) {
	return r.url, nil
}

type wrapStub struct {
	Registry
}

func (w *wrapStub) Unwrap() Registry { return w.Registry }

func TestAsUnwrapsCapabilities(t *testing.T) {
	t.Parallel()

	base := &redirectStub{url: "https://cdn.example.com/blob"}
	wrapped := &wrapStub{Registry: &wrapStub{Registry: base}}

	redir, ok := As[BlobRedirecter](wrapped)
	if !ok {
		t.Fatal("expected As[BlobRedirecter] to find wrapped capability")
	}
	gotURL, err := redir.RedirectBlob(nil, "repo", v1.Descriptor{})
	if err != nil || gotURL != base.url {
		t.Fatalf("RedirectBlob() = (%q, %v), want (%q, nil)", gotURL, err, base.url)
	}

	if _, ok := As[GarbageCollector](wrapped); ok {
		t.Fatal("expected As[GarbageCollector] to return false")
	}
	if _, ok := As[BlobRedirecter](nil); ok {
		t.Fatal("expected As on nil Registry to return false")
	}
}

func TestBytesBlobReader(t *testing.T) {
	t.Parallel()

	payload := []byte("hello world")
	desc := v1.Descriptor{
		MediaType: "application/octet-stream",
		Digest:    digest.FromBytes(payload),
		Size:      int64(len(payload)),
	}
	br := NewBytesBlobReader(desc, payload)
	defer br.Close()

	if !reflect.DeepEqual(br.Descriptor(), desc) {
		t.Fatalf("Descriptor() = %+v, want %+v", br.Descriptor(), desc)
	}
	rs, ok := br.(io.ReadSeeker)
	if !ok {
		t.Fatal("expected BytesBlobReader to implement io.ReadSeeker")
	}
	if _, err := rs.Seek(6, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(br)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "world" {
		t.Fatalf("read %q, want %q", got, "world")
	}
}

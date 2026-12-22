package verifier

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"maps"
	"slices"
	"testing"
)

func archive(t *testing.T, w io.Writer, headers ...*tar.Header) {
	t.Helper()
	f := golden(t)
	a := tar.NewWriter(w)
	for _, key := range slices.Sorted(maps.Keys(f)) {
		if err := a.WriteHeader(&tar.Header{Name: key, Size: int64(len(f[key])), Mode: 0o600}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Write(f[key]); err != nil {
			t.Fatal(err)
		}
	}
	for _, h := range headers {
		if err := a.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArchives(t *testing.T) {
	var plain, zipped bytes.Buffer
	archive(t, &plain, &tar.Header{Name: "cg/", Typeflag: tar.TypeDir})
	z := gzip.NewWriter(&zipped)
	archive(t, z)
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{"tar": plain.Bytes(), "gzip": zipped.Bytes()} {
		f, err := ReadArchive(bytes.NewReader(b))
		if err != nil || !maps.EqualFunc(f, golden(t), bytes.Equal) {
			t.Errorf("%s: %d files, %v", name, len(f), err)
		}
	}
	for at := 0; at < plain.Len()-tarEnd; at += 256 {
		if _, err := ReadArchive(bytes.NewReader(plain.Bytes()[:at])); err == nil {
			t.Errorf("an archive cut at %d was accepted", at)
		}
	}
	if _, err := ReadArchive(bytes.NewReader(zipped.Bytes()[:zipped.Len()-9])); err == nil {
		t.Error("a cut gzip was accepted")
	}
	for name, h := range map[string]*tar.Header{
		"link":  {Name: "x", Typeflag: tar.TypeSymlink, Linkname: "/etc/hosts"},
		"twice": {Name: "cluster.json"},
	} {
		var b bytes.Buffer
		archive(t, &b, h)
		if _, err := ReadArchive(&b); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

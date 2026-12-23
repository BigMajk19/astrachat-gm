package main

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func TestMediaJSONCarriesARefThatDownloadReads(t *testing.T) {
	mc := &gmproto.MediaContent{
		MediaID:          "media-1",
		DecryptionKey:    []byte{1, 2, 3},
		ThumbnailMediaID: "thumb-1",
		MimeType:         "image/jpeg",
		Size:             1234,
		Dimensions:       &gmproto.Dimensions{Width: 640, Height: 480},
	}
	f := mediaJSON("msg-1", "part-1", mc)
	if f == nil {
		t.Fatal("no media")
	}
	if f["name"] != "zdjecie.jpg" || f["mime"] != "image/jpeg" || f["size"] != int64(1234) {
		t.Fatalf("unexpected %v", f)
	}
	raw, err := base64.RawURLEncoding.DecodeString(f["ref"].(string))
	if err != nil {
		t.Fatal(err)
	}
	var ref mediaRef
	if err := json.Unmarshal(raw, &ref); err != nil {
		t.Fatal(err)
	}
	if ref.Media != "media-1" || string(ref.Key) != "\x01\x02\x03" || ref.Message != "msg-1" || ref.Part != "part-1" {
		t.Fatalf("unexpected ref %+v", ref)
	}
}

func TestMediaJSONWithoutAnythingToFetchIsNil(t *testing.T) {
	if mediaJSON("msg-1", "", &gmproto.MediaContent{MimeType: "image/png"}) != nil {
		t.Fatal("expected nil")
	}
}

func TestDefaultNameKeepsTheOwnName(t *testing.T) {
	cases := map[[2]string]string{
		{"video/mp4", ""}:         "film.mp4",
		{"audio/amr", ""}:         "nagranie.amr",
		{"application/x-foo", ""}: "plik",
		{"image/png", "IMG_0001"}: "IMG_0001.png",
	}
	for in, want := range cases {
		if got := defaultName(in[0], in[1]); got != want {
			t.Errorf("defaultName(%q, %q) = %q, want %q", in[0], in[1], got, want)
		}
	}
}

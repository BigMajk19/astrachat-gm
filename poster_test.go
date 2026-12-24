package main

import (
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestAFilmGetsTheRefOfItsThumbnailOnly(t *testing.T) {
	film := mediaRef{Media: "film-id", Key: []byte{1, 2}, Thumb: "thumb-id", ThumbKey: []byte{3, 4}, Message: "m", Part: "p", Mime: "video/mp4"}
	encoded := posterRef("video/mp4", film)
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("poster ref is not base64url: %v", err)
	}
	var poster mediaRef
	if err := json.Unmarshal(raw, &poster); err != nil {
		t.Fatal(err)
	}
	if poster.Media != "" || len(poster.Key) != 0 || poster.Message != "" || poster.Part != "" {
		t.Fatalf("the poster ref must not fetch the film: %+v", poster)
	}
	if poster.Thumb != "thumb-id" || string(poster.ThumbKey) != string([]byte{3, 4}) || poster.Mime != "image/jpeg" {
		t.Fatalf("unexpected poster ref: %+v", poster)
	}
	if posterRef("image/jpeg", film) != "" {
		t.Fatal("a photo has no poster")
	}
	if posterRef("video/mp4", mediaRef{Media: "film-id", Key: []byte{1}}) != "" {
		t.Fatal("a film without a thumbnail has no poster")
	}
}

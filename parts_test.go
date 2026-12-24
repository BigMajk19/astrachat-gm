package main

import (
	"bytes"
	"encoding/base64"
	"testing"
	"time"
)

func TestALargeFileGoesInPartsAndIsForgottenWithTheLast(t *testing.T) {
	p := &parts{files: map[string]keptFile{}, now: time.Now}
	data := bytes.Repeat([]byte{7}, downloadPart*2+10)
	var got []byte
	for offset := int64(0); offset < int64(len(data)); {
		answer, ok := p.answer("r", data, offset)
		if !ok || answer["size"] != int64(len(data)) {
			t.Fatalf("offset %d: %v", offset, ok)
		}
		part, _ := base64.StdEncoding.DecodeString(answer["data"].(string))
		if len(part) == 0 || len(part) > downloadPart {
			t.Fatalf("part of %d bytes", len(part))
		}
		got = append(got, part...)
		offset += int64(len(part))
		if offset < int64(len(data)) && p.kept("r") == nil {
			t.Fatal("not kept for the next part")
		}
	}
	if !bytes.Equal(got, data) {
		t.Fatal("parts do not make the file")
	}
	if p.kept("r") != nil {
		t.Fatal("still kept after the last part")
	}
}

func TestASmallFileIsOnePartAndNotKept(t *testing.T) {
	p := &parts{files: map[string]keptFile{}, now: time.Now}
	answer, ok := p.answer("r", []byte("abc"), 0)
	if !ok || answer["size"] != int64(3) || answer["data"] != "YWJj" || p.kept("r") != nil {
		t.Fatalf("unexpected %v %v", answer, ok)
	}
	if _, ok := p.answer("r", []byte("abc"), 3); ok {
		t.Fatal("offset past the end accepted")
	}
}

func TestKeptFilesExpireAndOnlyAFewAreKept(t *testing.T) {
	now := time.Unix(1000, 0)
	p := &parts{files: map[string]keptFile{}, now: func() time.Time { return now }}
	big := make([]byte, downloadPart+1)
	for i, ref := range []string{"a", "b", "c"} {
		now = now.Add(time.Duration(i) * time.Second)
		p.answer(ref, big, 0)
	}
	if p.kept("a") != nil || p.kept("b") == nil || p.kept("c") == nil {
		t.Fatal("the oldest should make room")
	}
	now = now.Add(keptFor + time.Second)
	if p.kept("c") != nil {
		t.Fatal("kept past its time")
	}
}

package main

import (
	"encoding/base64"
	"sync"
	"time"
)

// A received file goes to AstraChat in parts: one answer carries at most downloadPart bytes, and AstraChat asks for
// the rest by "offset". A whole film of up to maxDownload bytes in one line would need several times its size in
// memory on both sides (base64 and the copies around it), which a phone may not have.
const (
	maxDownload  = 100 << 20 // AttachmentRules.MaxReceivedBytes
	downloadPart = 4 << 20   // AttachmentRules.DownloadPartBytes
	keptFor      = 3 * time.Minute
	keptFiles    = 2
)

type keptFile struct {
	data  []byte
	until time.Time
}

// parts keeps a file fetched for AstraChat until its last part is asked for (or a few minutes pass), so the next
// parts do not fetch it again. Only a couple are kept: a film is asked for when it is opened, one at a time.
type parts struct {
	mu    sync.Mutex
	files map[string]keptFile
	now   func() time.Time
}

var received = &parts{files: map[string]keptFile{}, now: time.Now}

// kept: the file fetched before under ref, or nil when it is not kept (any more).
func (p *parts) kept(ref string) []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sweep()
	return p.files[ref].data
}

// answer: the part of data from offset, with the whole size; false for an offset outside the file. The file is kept
// while parts after this one remain and forgotten with the last.
func (p *parts) answer(ref string, data []byte, offset int64) (map[string]any, bool) {
	size := int64(len(data))
	if offset < 0 || offset >= size {
		return nil, false
	}
	end := min(offset+downloadPart, size)
	p.mu.Lock()
	p.sweep()
	if end < size {
		if _, known := p.files[ref]; !known && len(p.files) >= keptFiles {
			p.dropOldest()
		}
		p.files[ref] = keptFile{data: data, until: p.now().Add(keptFor)}
	} else {
		delete(p.files, ref)
	}
	p.mu.Unlock()
	return map[string]any{"data": base64.StdEncoding.EncodeToString(data[offset:end]), "size": size}, true
}

func (p *parts) sweep() {
	now := p.now()
	for ref, f := range p.files {
		if now.After(f.until) {
			delete(p.files, ref)
		}
	}
}

func (p *parts) dropOldest() {
	oldest := ""
	for ref, f := range p.files {
		if oldest == "" || f.until.Before(p.files[oldest].until) {
			oldest = ref
		}
	}
	delete(p.files, oldest)
}

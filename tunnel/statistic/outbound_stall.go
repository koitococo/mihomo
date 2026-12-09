package statistic

import (
	"time"

	"github.com/metacubex/mihomo/common/buf"
	C "github.com/metacubex/mihomo/constant"
)

const outboundWriteStallThreshold = 15 * time.Second

type connectionSnapshot struct {
	*TrackerInfo
	OutboundHealth *outboundHealth `json:"outboundHealth,omitempty"`
}

type outboundHealth struct {
	Status    string `json:"status"`
	BlockedMs int64  `json:"blockedMs"`
}

func (info *TrackerInfo) outboundHealth(now time.Time) *outboundHealth {
	started := info.outboundWriteStarted.Load()
	if started == 0 {
		return nil
	}
	elapsed := now.Sub(info.Start) - time.Duration(started-1)
	if elapsed < outboundWriteStallThreshold {
		return nil
	}
	return &outboundHealth{Status: "outbound_write_stalled", BlockedMs: elapsed.Milliseconds()}
}

// outboundWriteObserver wraps only the upload writer used by the relay. The
// relay has a single writer per flow; readers of the snapshot only sample its
// current write. A blocked call does not prove that it made no partial progress.
type outboundWriteObserver struct {
	conn C.Conn
	info *TrackerInfo
}

func (w *outboundWriteObserver) Upstream() any {
	return w.conn // Preserve the writer's buffer headroom hints.
}

func (w *outboundWriteObserver) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return w.conn.Write(p)
	}
	w.begin()
	defer w.info.outboundWriteStarted.Store(0)
	return w.conn.Write(p)
}

func (w *outboundWriteObserver) WriteBuffer(buffer *buf.Buffer) error {
	if buffer.Len() == 0 {
		return w.conn.WriteBuffer(buffer)
	}
	w.begin()
	defer w.info.outboundWriteStarted.Store(0)
	return w.conn.WriteBuffer(buffer)
}

func (w *outboundWriteObserver) begin() {
	// Measure in monotonic nanoseconds since tracker creation; reserve zero
	// for no write in flight.
	w.info.outboundWriteStarted.Store(time.Since(w.info.Start).Nanoseconds() + 1)
}

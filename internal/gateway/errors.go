package gateway

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// gwError là lỗi do chính gateway tạo ra, trả cho client.
type gwError struct {
	status int
	code   string
	msg    string
}

func (e *gwError) Error() string { return e.code + ": " + e.msg }

var (
	errBadPath         = &gwError{400, "bad_path", "Đường dẫn không hợp lệ"}
	errBodyRead        = &gwError{400, "body_read_failed", "Không đọc được hết body của request"}
	errNoRoute         = &gwError{404, "no_route", "Không có service nào ở địa chỉ này"}
	errBodyTooLarge    = &gwError{413, "body_too_large", "Body quá lớn"}
	errWorkerLost      = &gwError{502, "worker_lost", "Worker mất kết nối khi đang xử lý"}
	errWorkerFailed    = &gwError{502, "worker_failed", "Không giao được request cho worker nào"}
	errNoWorker        = &gwError{503, "no_worker", "Không có worker nào sẵn sàng"}
	errQueueFull       = &gwError{503, "queue_full", "Hàng đợi đã đầy"}
	errQueueTimeout    = &gwError{503, "queue_timeout", "Tất cả worker đang bận"}
	errUpstreamTimeout = &gwError{504, "upstream_timeout", "Service không trả lời kịp"}
)

func writeError(w http.ResponseWriter, e *gwError, requestID string) {
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Portpool-Error", e.code)
	h.Set("X-Request-Id", requestID)
	if e.status == http.StatusServiceUnavailable {
		h.Set("Retry-After", strconv.Itoa(5))
	}
	w.WriteHeader(e.status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{"code": e.code, "message": e.msg, "request_id": requestID},
	})
}

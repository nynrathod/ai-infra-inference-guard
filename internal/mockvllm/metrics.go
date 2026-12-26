package mockvllm

import (
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// ttftBucketBounds are the histogram buckets of the (fake) vLLM
// time-to-first-token histogram, chosen so the demo shows meaningful bucket
// counts across the idle and saturated regimes.
var ttftBucketBounds = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// recordTTFT folds one observed time to first token into the cumulative
// histogram exported on /metrics.
func (s *Server) recordTTFT(d time.Duration) {
	seconds := d.Seconds()
	s.ttftMu.Lock()
	defer s.ttftMu.Unlock()
	for i, bound := range ttftBucketBounds {
		if seconds <= bound {
			s.ttftBuckets[i]++
		}
	}
	s.ttftCount++
	s.ttftSum += seconds
}

// metrics renders a Prometheus text exposition with the exact metric names
// the gateway's signal scraper understands: a waiting-queue gauge, a KV cache
// gauge and a time-to-first-token histogram, all under the vllm: prefix, so
// the AIMD controller cannot tell the mock from a real deployment.
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	running := s.running.Load()
	waiting := s.waiting.Load()
	kv := s.kvCacheUsage()

	s.ttftMu.Lock()
	buckets := make([]uint64, len(ttftBucketBounds))
	for i, count := range s.ttftBuckets {
		buckets[i] = count
	}
	count, sum := s.ttftCount, s.ttftSum
	s.ttftMu.Unlock()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	out := ""
	out += fmt.Sprintf("# TYPE vllm:num_requests_running gauge\nvllm:num_requests_running %d\n", running)
	out += fmt.Sprintf("# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting %d\n", waiting)
	out += fmt.Sprintf("# TYPE vllm:kv_cache_usage_perc gauge\nvllm:kv_cache_usage_perc %s\n", formatFloat(kv))
	out += "# HELP vllm:time_to_first_token_seconds Histogram of time to first token.\n"
	out += "# TYPE vllm:time_to_first_token_seconds histogram\n"
	for i, bound := range ttftBucketBounds {
		out += fmt.Sprintf("vllm:time_to_first_token_seconds_bucket{le=%q} %d\n", formatFloat(bound), buckets[i])
	}
	out += fmt.Sprintf("vllm:time_to_first_token_seconds_bucket{le=\"+Inf\"} %d\n", count)
	out += fmt.Sprintf("vllm:time_to_first_token_seconds_sum %s\n", formatFloat(sum))
	out += fmt.Sprintf("vllm:time_to_first_token_seconds_count %d\n", count)

	_, _ = w.Write([]byte(out))
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// Package metrics instruments the gateway with Prometheus metrics and
// exposes them on a scrape endpoint.
package metrics

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// TTFTObserver receives the measured time to first content token of a
// request, attributed to the authenticated tenant.
type TTFTObserver func(tenant string, d time.Duration)

// RequestOutcome is one completed gateway request as seen by the
// instrumentation middleware: the same numbers Prometheus receives, in a
// form the demo console can serve directly. Code carries the machine-
// readable error envelope code (e.g. tenant_concurrency_limit) for failed
// requests and is empty for successes.
type RequestOutcome struct {
	Tenant     string
	Status     int
	Code       string
	Duration   time.Duration
	TTFT       time.Duration
	HasTTFT    bool
	RetryAfter string
}

// RequestObserver receives every instrumented request outcome.
type RequestObserver func(RequestOutcome)

// Metrics is the gateway's Prometheus instrumentation. All instruments are
// registered on a private registry so the gateway never collides with
// default-process collectors and tests run in isolation.
type Metrics struct {
	reg              *prometheus.Registry
	requestsTotal    *prometheus.CounterVec
	requestsInFlight *prometheus.GaugeVec
	requestDuration  *prometheus.HistogramVec
	timeToFirstByte  *prometheus.HistogramVec
	timeToFirstToken *prometheus.HistogramVec
	authRejections   *prometheus.CounterVec

	ttftMu       sync.RWMutex
	ttftObserver TTFTObserver

	reqMu       sync.RWMutex
	reqObserver RequestObserver
}

// New returns an initialized Metrics ready to be wired into the handler
// chain.
func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total",
			Help: "Completed gateway requests by tenant and response status.",
		}, []string{"tenant", "status"}),
		requestsInFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_requests_in_flight",
			Help: "Requests currently being served, by tenant.",
		}, []string{"tenant"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_request_duration_seconds",
			Help:    "Total time requests spend in the gateway, by tenant.",
			Buckets: prometheus.DefBuckets,
		}, []string{"tenant"}),
		timeToFirstByte: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_time_to_first_byte_seconds",
			Help:    "Time from request admission to the first response byte, by tenant (diagnostic; includes rejected responses).",
			Buckets: prometheus.DefBuckets,
		}, []string{"tenant"}),
		timeToFirstToken: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_time_to_first_token_seconds",
			Help:    "Time from request admission to the first streamed content token, by tenant (the controller's latency signal; rejections excluded).",
			Buckets: prometheus.DefBuckets,
		}, []string{"tenant"}),
		authRejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_auth_rejections_total",
			Help: "Requests rejected by authentication, by reason.",
		}, []string{"reason"}),
	}
	m.reg.MustRegister(
		m.requestsTotal,
		m.requestsInFlight,
		m.requestDuration,
		m.timeToFirstByte,
		m.timeToFirstToken,
		m.authRejections,
	)
	return m
}

// Handler serves the Prometheus scrape endpoint.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// Registry exposes the private registry so background components can add
// their own collectors to the same scrape endpoint.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.reg
}

// SetTTFTObserver registers a callback invoked for every instrumented
// request that produced a first content token. Rejected requests never
// invoke it. Pass nil to detach one.
func (m *Metrics) SetTTFTObserver(o TTFTObserver) {
	m.ttftMu.Lock()
	m.ttftObserver = o
	m.ttftMu.Unlock()
}

// notifyTTFT invokes the registered TTFT observer, if any.
func (m *Metrics) notifyTTFT(tenant string, d time.Duration) {
	m.ttftMu.RLock()
	o := m.ttftObserver
	m.ttftMu.RUnlock()
	if o != nil {
		o(tenant, d)
	}
}

// SetRequestObserver registers a callback invoked for every completed
// request on the instrumented path — the single funnel the demo console
// consumes instead of reading Prometheus back. Pass nil to detach.
func (m *Metrics) SetRequestObserver(o RequestObserver) {
	m.reqMu.Lock()
	m.reqObserver = o
	m.reqMu.Unlock()
}

// notifyRequest invokes the registered request observer, if any.
func (m *Metrics) notifyRequest(o RequestOutcome) {
	m.reqMu.RLock()
	observer := m.reqObserver
	m.reqMu.RUnlock()
	if observer != nil {
		observer(o)
	}
}

// RecordRejection counts a request that failed authentication.
func (m *Metrics) RecordRejection(reason string) {
	m.authRejections.WithLabelValues(reason).Inc()
}

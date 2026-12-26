// Command gateway runs the inference-guard API gateway: a multi-tenant,
// OpenAI-compatible entry point in front of a model inference server.
//
// Two opt-in modes extend the same binary for the cheap public demo on
// Cloud Run, both disabled by default and untouched by the Kubernetes
// manifests:
//
//   - mock mode (GATEWAY_MOCK_ENABLED) starts the built-in OpenAI-compatible
//     model server on a loopback port, so the demo needs no GPU vLLM;
//   - demo mode (GATEWAY_DEMO_ENABLED) mounts the /api console (CORS,
//     ephemeral sandbox keys, in-process traffic generator).
package main

import (
        "context"
        "crypto/rand"
        "encoding/hex"
        "fmt"
        "log/slog"
        "net"
        "os"
        "os/signal"
        "strings"
        "syscall"
        "time"

        "github.com/nynrathod/inference-guard/internal/admission"
        "github.com/nynrathod/inference-guard/internal/aimd"
        "github.com/nynrathod/inference-guard/internal/auth"
        "github.com/nynrathod/inference-guard/internal/config"
        "github.com/nynrathod/inference-guard/internal/demoapi"
        "github.com/nynrathod/inference-guard/internal/metering"
        "github.com/nynrathod/inference-guard/internal/metrics"
        "github.com/nynrathod/inference-guard/internal/middleware"
        "github.com/nynrathod/inference-guard/internal/mockvllm"
        "github.com/nynrathod/inference-guard/internal/overview"
        "github.com/nynrathod/inference-guard/internal/proxy"
        "github.com/nynrathod/inference-guard/internal/ratelimit"
        "github.com/nynrathod/inference-guard/internal/router"
        "github.com/nynrathod/inference-guard/internal/sandbox"
        "github.com/nynrathod/inference-guard/internal/server"
        "github.com/nynrathod/inference-guard/internal/trafficgen"
)

func main() {
        log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
        slog.SetDefault(log)

        ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
        defer stop()

        cfg, err := config.Load()
        if err != nil {
                log.Error("invalid configuration", "error", err)
                os.Exit(1)
        }

        m := metrics.New()
        admissionCtl := admission.New(cfg.TenantConcurrency)

        var rateLimiter *ratelimit.Limiter
        if cfg.RateLimitRPS > 0 {
                rateLimiter = ratelimit.New(cfg.RateLimitRPS, cfg.RateLimitBurst)
                log.Info("per-tenant request rate limit enabled",
                        "rps", cfg.RateLimitRPS, "burst", cfg.RateLimitBurst)
        }

        budget := budgetStore(cfg, log)
        meter := metering.New(metering.Options{
                Window:         cfg.BudgetWindow,
                ReserveTokens:  cfg.BudgetReserveTokens,
                TokenEstimator: cfg.TokenEstimator,
                Budgets:        cfg.TenantBudgets,
                DefaultBudget:  cfg.DefaultTenantBudget,
        }, budget, usageSink(cfg, log), log)
        defer meter.Close()

        var aimdCtl *aimd.Controller
        if cfg.AIMDEnabled {
                aimdCtl = aimd.New(
                        aimd.Config{
                                BaseLimit:      cfg.TenantConcurrency,
                                MinLimit:       cfg.AIMDMinTenantConcurrency,
                                DecreaseFactor: cfg.AIMDDecreaseFactor,
                                AdditiveStep:   cfg.AIMDAdditiveStep,
                                RecoveryTicks:  cfg.AIMDRecoveryTicks,
                                QueueDepthHigh: cfg.AIMDQueueDepthHigh,
                                KVCacheHigh:    cfg.AIMDKVCacheHigh,
                                TTFTHigh:       cfg.AIMDTTFTHigh,
                                DominantShare:  cfg.AIMDDominantShare,
                                Interval:       cfg.AIMDInterval,
                        },
                        aimd.NewSignalScraper(cfg.VLLMMetricsURL, cfg.VLLMMetricsTimeout),
                        admissionCtl,
                        m.Registry(),
                        log,
                )
                m.SetTTFTObserver(aimdCtl.ObserveTTFT)
                go aimdCtl.Run(ctx)
        }

        // The mock model server is a plain loopback dependency: the gateway
        // still reaches it through the configured upstream URL.
        if cfg.MockEnabled {
                mockSrv := mockvllm.New(mockvllm.Config{
                        Addr:                  cfg.MockAddr,
                        Model:                 cfg.MockModel,
                        TTFT:                  cfg.MockTTFT,
                        TokenDelay:            cfg.MockTokenDelay,
                        SaturationConcurrency: cfg.MockSaturationConcurrency,
                        MaxTokens:             cfg.MockMaxTokens,
                }, log)
                go func() {
                        if err := mockSrv.Run(ctx); err != nil && ctx.Err() == nil {
                                log.Error("mock model server failed", "error", err)
                                os.Exit(1)
                        }
                }()
                log.Info("mock model server enabled",
                        "addr", cfg.MockAddr, "model", cfg.MockModel)
        }

        // Demo console wiring: ephemeral sandbox keys, the single-source-of-truth
        // snapshot collector, the in-process traffic generator, CORS, and the
        // gate that keeps /v1 closed without a live key.
        var demoOpts []router.Option
        if cfg.DemoEnabled {
                internalToken, err := newInternalToken()
                if err != nil {
                        log.Error("could not generate the internal token", "error", err)
                        os.Exit(1)
                }

                store := sandbox.NewStore(cfg.DemoSessionTTL, cfg.DemoMaxSessions, cfg.DemoMintPerMinute)
                go store.Run(ctx)
                gate := sandbox.NewGate(store, internalToken, cfg.DemoSandboxPin)

                collector := overview.New(overview.Deps{
                        Slots:         cfg.TenantConcurrency,
                        Tenants:       tenantList(cfg.APIKeys),
                        Keys:          cfg.DemoKeys,
                        Budgets:       cfg.TenantBudgets,
                        DefaultBudget: cfg.DefaultTenantBudget,
                        SessionTTL:    cfg.DemoSessionTTL,
                        ModelLabel:    cfg.DemoModelLabel,
                        Admission:     admissionCtl,
                        Usage:         usageReader(budget),
                        Signals:       aimdCtl,
                        Workers:       nil, // set below, once the generator exists
                })
                go collector.Run(ctx)

                traffic := trafficgen.New(trafficgen.Config{
                        BaseURL:        loopbackBaseURL(cfg.Addr),
                        InternalToken:  internalToken,
                        Model:          cfg.DemoTrafficModel,
                        MaxConcurrency: cfg.DemoTrafficMaxConc,
                })
                defer traffic.Close()
                collector.SetWorkers(traffic.Status)

                // One instrumentation point: the metrics middleware funnels every
                // completed /v1 request into the snapshot collector.
                m.SetRequestObserver(collector.Record)

                demoOpts = append(demoOpts,
                        router.WithDemoAPI(demoapi.Handler(demoapi.Deps{
                                Log:        log,
                                Store:      store,
                                Gate:       gate,
                                Collector:  collector,
                                Traffic:    traffic,
                                // Every card the overview lists is derived from
                                // the full API key set, so the traffic controls
                                // must accept the same set: GATEWAY_DEMO_KEYS
                                // only filters which keys the playground
                                // publishes, never which tenants can be driven.
                                // Inverting the full map guarantees a listed
                                // tenant is never rejected as unknown.
                                TenantKeys: tenantKeys(cfg.APIKeys),
                        })),
                        router.WithV1Gate(gate.Middleware),
                        router.WithCORS(middleware.CORS(cfg.DemoCORSOrigins)),
                )
                log.Info("demo console enabled",
                        "session_ttl", cfg.DemoSessionTTL.String(),
                        "max_sessions", cfg.DemoMaxSessions,
                        "cors_origins", strings.Join(cfg.DemoCORSOrigins, ","),
                        "pin_protected", cfg.DemoSandboxPin != "")
        }

        srv := server.New(
                server.Config{
                        Addr:              cfg.Addr,
                        ReadHeaderTimeout: cfg.ReadHeaderTimeout,
                        ShutdownTimeout:   cfg.ShutdownTimeout,
                },
                router.New(
                        log,
                        auth.New(cfg.APIKeys, log, m),
                        admissionCtl,
                        rateLimiter,
                        m,
                        meter,
                        proxy.New(cfg.UpstreamURL, log).Handler(),
                        demoOpts...,
                ),
                log,
        )

        if err := srv.Run(); err != nil {
                log.Error("gateway terminated", "error", err)
                os.Exit(1)
        }
}

// budgetStore returns the shared token budget store: Redis when an address is
// configured, so budgets hold across gateway replicas, otherwise an
// in-process store for single-replica deployments.
func budgetStore(cfg *config.Config, log *slog.Logger) metering.BudgetStore {
        if cfg.RedisAddr == "" {
                return metering.NewMemoryBudgetStore(cfg.BudgetWindow)
        }
        store := metering.NewRedisBudgetStore(cfg.RedisAddr, cfg.RedisPassword, cfg.BudgetWindow)
        ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
        defer cancel()
        if err := store.Ping(ctx); err != nil {
                log.Error("redis budget store unreachable", "addr", cfg.RedisAddr, "error", err)
                os.Exit(1)
        }
        return store
}

// usageSink returns the usage event sink: a Kafka producer when brokers are
// configured, otherwise nil, which makes metering discard events.
func usageSink(cfg *config.Config, log *slog.Logger) metering.EventSink {
        if len(cfg.KafkaBrokers) == 0 {
                return nil
        }
        return metering.NewKafkaSink(cfg.KafkaBrokers, cfg.UsageTopic, log)
}

// usageReader exposes the in-memory budget store's usage counters to the
// demo console; Redis-backed deployments report usage as unavailable.
func usageReader(store metering.BudgetStore) func(tenant string) (int64, bool) {
        if memory, ok := store.(*metering.MemoryBudgetStore); ok {
                return func(tenant string) (int64, bool) {
                        return memory.Used(tenant), true
                }
        }
        return nil
}

// tenantList returns the unique, deduplicated tenants behind the configured
// API keys — the cards the console displays.
func tenantList(keys map[string]string) []string {
        seen := make(map[string]bool, len(keys))
        tenants := make([]string, 0, len(keys))
        for _, tenant := range keys {
                if !seen[tenant] {
                        seen[tenant] = true
                        tenants = append(tenants, tenant)
                }
        }
        return tenants
}

// tenantKeys inverts the key->tenant map into tenant->key so the traffic
// generator can be driven per tenant. It is built from the full API key map
// (never the published demo subset) so the drivable set always covers every
// tenant the overview lists; the chosen key stays server-side.
func tenantKeys(keys map[string]string) map[string]string {
        out := make(map[string]string, len(keys))
        for key, tenant := range keys {
                out[tenant] = key
        }
        return out
}

// loopbackBaseURL turns the gateway's listen address into the origin its own
// traffic generator calls: wildcard hosts are folded to 127.0.0.1 so the
// generated load never leaves the container.
func loopbackBaseURL(addr string) string {
        host, port, err := net.SplitHostPort(addr)
        if err != nil {
                return "http://127.0.0.1:8080"
        }
        if host == "" || host == "0.0.0.0" || host == "::" {
                host = "127.0.0.1"
        }
        return "http://" + net.JoinHostPort(host, port)
}

// newInternalToken mints the process-private credential the traffic
// generator uses against the sandbox gate. It never touches the environment
// and is wiped with the process.
func newInternalToken() (string, error) {
        buf := make([]byte, 32)
        if _, err := rand.Read(buf); err != nil {
                return "", fmt.Errorf("read entropy: %w", err)
        }
        return hex.EncodeToString(buf), nil
}

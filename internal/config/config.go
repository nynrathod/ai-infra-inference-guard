package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/viper"
)

// Config is the complete runtime configuration of the gateway, resolved once
// at startup from the environment.
//
// The Demo and Mock sections exist so the same binary can run the cheap,
// single-container public demo (Cloud Run) without touching the production
// deployment: both default to off, and the Kubernetes manifests never set
// them, so the cluster keeps its exact existing behaviour.
type Config struct {
	Addr              string
	UpstreamURL       *url.URL
	APIKeys           map[string]string
	TenantConcurrency int
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration

	AIMDEnabled              bool
	AIMDInterval             time.Duration
	AIMDMinTenantConcurrency int
	AIMDDecreaseFactor       float64
	AIMDAdditiveStep         int
	AIMDRecoveryTicks        int
	AIMDQueueDepthHigh       float64
	AIMDKVCacheHigh          float64
	AIMDTTFTHigh             time.Duration
	AIMDDominantShare        float64

	RateLimitRPS   float64
	RateLimitBurst int

	VLLMMetricsURL     string
	VLLMMetricsTimeout time.Duration

	RedisAddr           string
	RedisPassword       string
	KafkaBrokers        []string
	BudgetWindow        time.Duration
	BudgetReserveTokens int64
	TokenEstimator      string
	TenantBudgets       map[string]int64
	DefaultTenantBudget int64
	UsageTopic          string

	// Demo turns on the browser console: the /api/* demo API, CORS and the
	// ephemeral sandbox keys guarding it, plus the in-process load
	// generator the console drives.
	DemoEnabled        bool
	DemoSessionTTL     time.Duration
	DemoMaxSessions    int
	DemoMintPerMinute  int
	DemoCORSOrigins    []string
	DemoSandboxPin     string
	DemoKeys           map[string]string
	DemoTrafficMaxConc int
	DemoTrafficModel   string
	DemoModelLabel     string

	// Mock runs the built-in OpenAI-compatible model server on its own
	// loopback port so the demo needs no GPU-backed vLLM.
	MockEnabled               bool
	MockAddr                  string
	MockModel                 string
	MockTTFT                  time.Duration
	MockTokenDelay            time.Duration
	MockSaturationConcurrency int
	MockMaxTokens             int
}

const (
	envPrefix = "GATEWAY"

	keyAddr              = "addr"
	keyUpstream          = "upstream"
	keyAPIKeys           = "api_keys"
	keyTenantConcurrency = "tenant_concurrency"
	keyReadHeaderTimeout = "read_header_timeout"
	keyShutdownTimeout   = "shutdown_timeout"

	keyAIMDEnabled         = "aimd_enabled"
	keyAIMDInterval        = "aimd_interval"
	keyAIMDMinTenantLimits = "aimd_min_tenant_concurrency"
	keyAIMDDecreaseFactor  = "aimd_decrease_factor"
	keyAIMDAdditiveStep    = "aimd_additive_step"
	keyAIMDRecoveryTicks   = "aimd_recovery_ticks"
	keyAIMDQueueDepthHigh  = "aimd_queue_depth_high"
	keyAIMDKVCacheHigh     = "aimd_kv_cache_high"
	keyAIMDTTFTHigh        = "aimd_ttft_high"
	keyAIMDDominantShare   = "aimd_dominant_share"

	keyRateLimitRPS   = "rate_limit_rps"
	keyRateLimitBurst = "rate_limit_burst"

	keyVLLMMetricsURL     = "vllm_metrics_url"
	keyVLLMMetricsTimeout = "vllm_metrics_timeout"

	keyRedisAddr           = "redis_addr"
	keyRedisPassword       = "redis_password"
	keyKafkaBrokers        = "kafka_brokers"
	keyBudgetWindow        = "budget_window"
	keyBudgetReserveTokens = "budget_reserve_tokens"
	keyTokenEstimator      = "token_estimator"
	keyTenantBudgets       = "tenant_budgets"
	keyDefaultTenantBudget = "default_tenant_budget"
	keyUsageTopic          = "usage_topic"

	keyDemoEnabled        = "demo_enabled"
	keyDemoSessionTTL     = "demo_session_ttl"
	keyDemoMaxSessions    = "demo_max_sessions"
	keyDemoMintPerMinute  = "demo_mint_per_minute"
	keyDemoCORSOrigins    = "demo_cors_origins"
	keyDemoSandboxPin     = "demo_sandbox_pin"
	keyDemoKeys           = "demo_keys"
	keyDemoTrafficMaxConc = "demo_traffic_max_concurrency"
	keyDemoTrafficModel   = "demo_traffic_model"
	keyDemoModelLabel     = "demo_model_label"

	keyMockEnabled        = "mock_enabled"
	keyMockAddr           = "mock_addr"
	keyMockModel          = "mock_model"
	keyMockTTFT           = "mock_ttft"
	keyMockTokenDelay     = "mock_token_delay"
	keyMockSaturationConc = "mock_saturation_concurrency"
	keyMockMaxTokens      = "mock_max_tokens"

	defaultAddr                = ":8080"
	defaultTenantConcurrency   = 8
	defaultReadHeaderTimeout   = 10 * time.Second
	defaultShutdownTimeout     = 15 * time.Second
	defaultAIMDInterval        = 2 * time.Second
	defaultAIMDMinTenantLimits = 2
	defaultAIMDDecreaseFactor  = 0.5
	defaultAIMDAdditiveStep    = 1
	defaultAIMDRecoveryTicks   = 3
	defaultAIMDQueueDepthHigh  = 12
	defaultAIMDKVCacheHigh     = 0.90
	defaultAIMDTTFTHigh        = 2500 * time.Millisecond
	defaultAIMDDominantShare   = 0.6
	defaultVLLMMetricsTimeout  = time.Second

	defaultBudgetWindow        = 24 * time.Hour
	defaultBudgetReserveTokens = int64(1024)
	defaultTokenEstimator      = "chars4"
	defaultUsageTopic          = "inference-usage"

	// Demo defaults: a 30-minute sandbox key, wiped with the process.
	defaultDemoSessionTTL     = 30 * time.Minute
	defaultDemoMaxSessions    = 100
	defaultDemoMintPerMinute  = 10
	defaultDemoTrafficMaxConc = 16
	defaultDemoModelLabel     = "simulated model"

	defaultMockAddr           = "127.0.0.1:8001"
	defaultMockModel          = "inference-guard-mock-0.5b"
	defaultMockTTFT           = 300 * time.Millisecond
	defaultMockTokenDelay     = 35 * time.Millisecond
	defaultMockSaturationConc = 8
	defaultMockMaxTokens      = 512

	// Estimator choices: "fixed" reserves a flat amount per request,
	// "chars4" estimates prompt tokens from message length (bytes/4) and
	// adds the requested max_tokens.
	tokenEstimatorFixed  = "fixed"
	tokenEstimatorChars4 = "chars4"
)

// Load reads all GATEWAY_* environment variables and fails fast on any
// invalid or missing required value.
func Load() (*Config, error) {
	v := viper.New()
	v.SetEnvPrefix(envPrefix)
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	v.SetDefault(keyAddr, defaultAddr)
	v.SetDefault(keyTenantConcurrency, defaultTenantConcurrency)
	v.SetDefault(keyReadHeaderTimeout, defaultReadHeaderTimeout)
	v.SetDefault(keyShutdownTimeout, defaultShutdownTimeout)
	v.SetDefault(keyAIMDEnabled, true)
	v.SetDefault(keyAIMDInterval, defaultAIMDInterval)
	v.SetDefault(keyAIMDMinTenantLimits, defaultAIMDMinTenantLimits)
	v.SetDefault(keyAIMDDecreaseFactor, defaultAIMDDecreaseFactor)
	v.SetDefault(keyAIMDAdditiveStep, defaultAIMDAdditiveStep)
	v.SetDefault(keyAIMDRecoveryTicks, defaultAIMDRecoveryTicks)
	v.SetDefault(keyAIMDQueueDepthHigh, defaultAIMDQueueDepthHigh)
	v.SetDefault(keyAIMDKVCacheHigh, defaultAIMDKVCacheHigh)
	v.SetDefault(keyAIMDTTFTHigh, defaultAIMDTTFTHigh)
	v.SetDefault(keyAIMDDominantShare, defaultAIMDDominantShare)
	v.SetDefault(keyRateLimitRPS, 0)
	v.SetDefault(keyRateLimitBurst, 0)
	v.SetDefault(keyVLLMMetricsTimeout, defaultVLLMMetricsTimeout)
	v.SetDefault(keyBudgetWindow, defaultBudgetWindow)
	v.SetDefault(keyBudgetReserveTokens, defaultBudgetReserveTokens)
	v.SetDefault(keyTokenEstimator, defaultTokenEstimator)
	v.SetDefault(keyUsageTopic, defaultUsageTopic)

	v.SetDefault(keyDemoEnabled, false)
	v.SetDefault(keyDemoSessionTTL, defaultDemoSessionTTL)
	v.SetDefault(keyDemoMaxSessions, defaultDemoMaxSessions)
	v.SetDefault(keyDemoMintPerMinute, defaultDemoMintPerMinute)
	v.SetDefault(keyDemoCORSOrigins, "*")
	v.SetDefault(keyDemoSandboxPin, "")
	v.SetDefault(keyDemoKeys, "")
	v.SetDefault(keyDemoTrafficMaxConc, defaultDemoTrafficMaxConc)
	v.SetDefault(keyDemoTrafficModel, "")
	v.SetDefault(keyDemoModelLabel, defaultDemoModelLabel)

	v.SetDefault(keyMockEnabled, false)
	v.SetDefault(keyMockAddr, defaultMockAddr)
	v.SetDefault(keyMockModel, defaultMockModel)
	v.SetDefault(keyMockTTFT, defaultMockTTFT)
	v.SetDefault(keyMockTokenDelay, defaultMockTokenDelay)
	v.SetDefault(keyMockSaturationConc, defaultMockSaturationConc)
	v.SetDefault(keyMockMaxTokens, defaultMockMaxTokens)

	var errs []error

	concurrency := v.GetInt(keyTenantConcurrency)
	if concurrency < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyTenantConcurrency)))
	}

	upstream, err := url.Parse(v.GetString(keyUpstream))
	if err != nil || upstream.Scheme == "" || upstream.Host == "" {
		errs = append(errs, fmt.Errorf("%s must be an absolute URL (e.g. http://localhost:8000)", envName(keyUpstream)))
	}

	apiKeys, err := parseAPIKeys(v.GetString(keyAPIKeys))
	if err != nil {
		errs = append(errs, err)
	}

	if minLimit := v.GetInt(keyAIMDMinTenantLimits); minLimit < 1 || minLimit > concurrency {
		errs = append(errs, fmt.Errorf("%s must be between 1 and %s",
			envName(keyAIMDMinTenantLimits), envName(keyTenantConcurrency)))
	}
	if factor := v.GetFloat64(keyAIMDDecreaseFactor); factor <= 0 || factor > 1 {
		errs = append(errs, fmt.Errorf("%s must be within (0, 1]", envName(keyAIMDDecreaseFactor)))
	}
	if step := v.GetInt(keyAIMDAdditiveStep); step < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyAIMDAdditiveStep)))
	}
	if ticks := v.GetInt(keyAIMDRecoveryTicks); ticks < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyAIMDRecoveryTicks)))
	}
	if depth := v.GetFloat64(keyAIMDQueueDepthHigh); depth <= 0 {
		errs = append(errs, fmt.Errorf("%s must be > 0", envName(keyAIMDQueueDepthHigh)))
	}
	if kv := v.GetFloat64(keyAIMDKVCacheHigh); kv <= 0 || kv > 1 {
		errs = append(errs, fmt.Errorf("%s must be within (0, 1]", envName(keyAIMDKVCacheHigh)))
	}
	if ttft := v.GetDuration(keyAIMDTTFTHigh); ttft <= 0 {
		errs = append(errs, fmt.Errorf("%s must be > 0", envName(keyAIMDTTFTHigh)))
	}
	if share := v.GetFloat64(keyAIMDDominantShare); share <= 0 || share > 1 {
		errs = append(errs, fmt.Errorf("%s must be within (0, 1]", envName(keyAIMDDominantShare)))
	}
	if interval := v.GetDuration(keyAIMDInterval); interval <= 0 {
		errs = append(errs, fmt.Errorf("%s must be > 0", envName(keyAIMDInterval)))
	}
	if timeout := v.GetDuration(keyVLLMMetricsTimeout); timeout <= 0 {
		errs = append(errs, fmt.Errorf("%s must be > 0", envName(keyVLLMMetricsTimeout)))
	}
	if rps := v.GetFloat64(keyRateLimitRPS); rps < 0 {
		errs = append(errs, fmt.Errorf("%s must be >= 0 (0 disables the rate limiter)", envName(keyRateLimitRPS)))
	}
	if burst := v.GetInt(keyRateLimitBurst); burst < 0 {
		errs = append(errs, fmt.Errorf("%s must be >= 0", envName(keyRateLimitBurst)))
	}
	switch strings.ToLower(v.GetString(keyTokenEstimator)) {
	case tokenEstimatorFixed, tokenEstimatorChars4:
	default:
		errs = append(errs, fmt.Errorf("%s must be one of %q, %q",
			envName(keyTokenEstimator), tokenEstimatorFixed, tokenEstimatorChars4))
	}

	budgets, err := parseTenantBudgets(v.GetString(keyTenantBudgets))
	if err != nil {
		errs = append(errs, err)
	}
	brokers := parseBrokers(v.GetString(keyKafkaBrokers))
	if window := v.GetDuration(keyBudgetWindow); window <= 0 {
		errs = append(errs, fmt.Errorf("%s must be a positive duration (e.g. 24h)", envName(keyBudgetWindow)))
	}
	if reserve := v.GetInt64(keyBudgetReserveTokens); reserve < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyBudgetReserveTokens)))
	}
	if def := v.GetInt64(keyDefaultTenantBudget); def < 0 {
		errs = append(errs, fmt.Errorf("%s must be >= 0", envName(keyDefaultTenantBudget)))
	}

	metricsURL := ""
	if raw := strings.TrimSpace(v.GetString(keyVLLMMetricsURL)); raw != "" {
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Host == "" {
			errs = append(errs, fmt.Errorf("%s must be an absolute URL (e.g. http://vllm:8000/metrics)",
				envName(keyVLLMMetricsURL)))
		} else {
			metricsURL = raw
		}
	}

	// Demo and mock validation. Everything tolerates the disabled
	// state, so the production (Kubernetes) configuration always loads.
	demoKeys, err := parseDemoKeys(v.GetString(keyDemoKeys), apiKeys)
	if err != nil {
		errs = append(errs, err)
	}
	corsOrigins := parseOrigins(v.GetString(keyDemoCORSOrigins))
	if len(corsOrigins) == 0 {
		errs = append(errs, fmt.Errorf("%s must list at least one origin or *", envName(keyDemoCORSOrigins)))
	}
	if ttl := v.GetDuration(keyDemoSessionTTL); ttl <= 0 {
		errs = append(errs, fmt.Errorf("%s must be a positive duration (e.g. 30m)", envName(keyDemoSessionTTL)))
	}
	if maxSessions := v.GetInt(keyDemoMaxSessions); maxSessions < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyDemoMaxSessions)))
	}
	if perMinute := v.GetInt(keyDemoMintPerMinute); perMinute < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyDemoMintPerMinute)))
	}
	if maxConc := v.GetInt(keyDemoTrafficMaxConc); maxConc < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyDemoTrafficMaxConc)))
	}
	if ttft := v.GetDuration(keyMockTTFT); ttft < 0 {
		errs = append(errs, fmt.Errorf("%s must be >= 0", envName(keyMockTTFT)))
	}
	if delay := v.GetDuration(keyMockTokenDelay); delay < 0 {
		errs = append(errs, fmt.Errorf("%s must be >= 0", envName(keyMockTokenDelay)))
	}
	if sat := v.GetInt(keyMockSaturationConc); sat < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyMockSaturationConc)))
	}
	if mt := v.GetInt(keyMockMaxTokens); mt < 1 {
		errs = append(errs, fmt.Errorf("%s must be >= 1", envName(keyMockMaxTokens)))
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	if metricsURL == "" {
		clone := *upstream
		clone.Path = "/metrics"
		clone.RawQuery = ""
		metricsURL = clone.String()
	}

	usageTopic := strings.TrimSpace(v.GetString(keyUsageTopic))
	if usageTopic == "" {
		usageTopic = defaultUsageTopic
	}

	trafficModel := strings.TrimSpace(v.GetString(keyDemoTrafficModel))
	if trafficModel == "" {
		trafficModel = v.GetString(keyMockModel)
	}

	// The console lists demo keys (or every key when no subset is
	// configured) — the demo keys are public by design.
	listedKeys := demoKeys
	if len(listedKeys) == 0 {
		listedKeys = apiKeys
	}

	return &Config{
		Addr:              v.GetString(keyAddr),
		UpstreamURL:       upstream,
		APIKeys:           apiKeys,
		TenantConcurrency: concurrency,
		ReadHeaderTimeout: v.GetDuration(keyReadHeaderTimeout),
		ShutdownTimeout:   v.GetDuration(keyShutdownTimeout),

		AIMDEnabled:              v.GetBool(keyAIMDEnabled),
		AIMDInterval:             v.GetDuration(keyAIMDInterval),
		AIMDMinTenantConcurrency: v.GetInt(keyAIMDMinTenantLimits),
		AIMDDecreaseFactor:       v.GetFloat64(keyAIMDDecreaseFactor),
		AIMDAdditiveStep:         v.GetInt(keyAIMDAdditiveStep),
		AIMDRecoveryTicks:        v.GetInt(keyAIMDRecoveryTicks),
		AIMDQueueDepthHigh:       v.GetFloat64(keyAIMDQueueDepthHigh),
		AIMDKVCacheHigh:          v.GetFloat64(keyAIMDKVCacheHigh),
		AIMDTTFTHigh:             v.GetDuration(keyAIMDTTFTHigh),
		AIMDDominantShare:        v.GetFloat64(keyAIMDDominantShare),

		RateLimitRPS:   v.GetFloat64(keyRateLimitRPS),
		RateLimitBurst: v.GetInt(keyRateLimitBurst),

		VLLMMetricsURL:     metricsURL,
		VLLMMetricsTimeout: v.GetDuration(keyVLLMMetricsTimeout),

		RedisAddr:           strings.TrimSpace(v.GetString(keyRedisAddr)),
		RedisPassword:       v.GetString(keyRedisPassword),
		KafkaBrokers:        brokers,
		BudgetWindow:        v.GetDuration(keyBudgetWindow),
		BudgetReserveTokens: v.GetInt64(keyBudgetReserveTokens),
		TokenEstimator:      strings.ToLower(v.GetString(keyTokenEstimator)),
		TenantBudgets:       budgets,
		DefaultTenantBudget: v.GetInt64(keyDefaultTenantBudget),
		UsageTopic:          usageTopic,

		DemoEnabled:        v.GetBool(keyDemoEnabled),
		DemoSessionTTL:     v.GetDuration(keyDemoSessionTTL),
		DemoMaxSessions:    v.GetInt(keyDemoMaxSessions),
		DemoMintPerMinute:  v.GetInt(keyDemoMintPerMinute),
		DemoCORSOrigins:    corsOrigins,
		DemoSandboxPin:     strings.TrimSpace(v.GetString(keyDemoSandboxPin)),
		DemoKeys:           listedKeys,
		DemoTrafficMaxConc: v.GetInt(keyDemoTrafficMaxConc),
		DemoTrafficModel:   trafficModel,
		DemoModelLabel:     v.GetString(keyDemoModelLabel),

		MockEnabled:               v.GetBool(keyMockEnabled),
		MockAddr:                  strings.TrimSpace(v.GetString(keyMockAddr)),
		MockModel:                 v.GetString(keyMockModel),
		MockTTFT:                  v.GetDuration(keyMockTTFT),
		MockTokenDelay:            v.GetDuration(keyMockTokenDelay),
		MockSaturationConcurrency: v.GetInt(keyMockSaturationConc),
		MockMaxTokens:             v.GetInt(keyMockMaxTokens),
	}, nil
}

// parseAPIKeys turns "key=tenant,key=tenant" into the key-to-tenant map used
// for authentication and per-tenant accounting.
func parseAPIKeys(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("%s is required (format: \"key=tenant,key=tenant\")", envName(keyAPIKeys))
	}
	keys := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		key, tenant, ok := strings.Cut(pair, "=")
		if !ok || key == "" || tenant == "" {
			return nil, fmt.Errorf("%s contains invalid entry %q (expected \"key=tenant\")", envName(keyAPIKeys), pair)
		}
		keys[key] = tenant
	}
	return keys, nil
}

// parseBrokers splits a comma-separated broker list; empty input yields nil.
func parseBrokers(raw string) []string {
	var brokers []string
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	return brokers
}

// parseTenantBudgets turns "tenant:tokens, tenant:tokens" into the per-tenant
// window budget map; empty input yields a nil map (no per-tenant caps).
func parseTenantBudgets(raw string) (map[string]int64, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	budgets := make(map[string]int64)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		tenant, tokens, ok := strings.Cut(pair, ":")
		tenant = strings.TrimSpace(tenant)
		tokens = strings.TrimSpace(tokens)
		if !ok || tenant == "" {
			return nil, fmt.Errorf("%s contains invalid entry %q (expected \"tenant:tokens\")", envName(keyTenantBudgets), pair)
		}
		n, err := strconv.ParseInt(tokens, 10, 64)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("%s contains an invalid token count for tenant %q", envName(keyTenantBudgets), tenant)
		}
		budgets[tenant] = n
	}
	return budgets, nil
}

func envName(key string) string {
	return envPrefix + "_" + strings.ToUpper(key)
}

// parseDemoKeys validates the optional "key=tenant,key=tenant" subset of
// demo keys the console may publish. Empty input means "publish every
// configured key" and yields nil; entries must exist in the full API key
// map with the same tenant, so the console can never publish a credential
// that does not work or mislabel one.
func parseDemoKeys(raw string, apiKeys map[string]string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	keys := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		key, tenant, ok := strings.Cut(pair, "=")
		if !ok || key == "" || tenant == "" {
			return nil, fmt.Errorf("%s contains invalid entry %q (expected \"key=tenant\")", envName(keyDemoKeys), pair)
		}
		if full, found := apiKeys[key]; !found || full != tenant {
			return nil, fmt.Errorf("%s entry %q does not match a %s pair", envName(keyDemoKeys), pair, envName(keyAPIKeys))
		}
		keys[key] = tenant
	}
	return keys, nil
}

// parseOrigins splits the comma-separated CORS origin list. A "*" entry
// collapses the whole list to ["*"]: access control rests with the sandbox
// keys, so wildcard mode is the documented demo default.
func parseOrigins(raw string) []string {
	var origins []string
	sawWildcard := false
	for _, o := range strings.Split(raw, ",") {
		o = strings.TrimSpace(o)
		if o == "" {
			continue
		}
		if o == "*" {
			sawWildcard = true
			continue
		}
		origins = append(origins, o)
	}
	if sawWildcard {
		return []string{"*"}
	}
	return origins
}

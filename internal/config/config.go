// Package config loads and validates the proxy's YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Config is the whole configuration. Keys without a default in Defaults are
// required, unless marked optional.
type Config struct {
	Listen      string `yaml:"listen"`
	AdminListen string `yaml:"admin_listen"`

	Primary struct {
		Address    string `yaml:"address"`
		ServerName string `yaml:"server_name"`
		CAFile     string `yaml:"ca_file"`
		CertFile   string `yaml:"cert_file"`
		KeyFile    string `yaml:"key_file"`
	} `yaml:"primary"`

	Roles struct {
		RecheckDSN       string `yaml:"recheck_dsn"`
		CatalogDSN       string `yaml:"catalog_dsn"`
		ShadowDSN        string `yaml:"shadow_dsn"`
		ShadowCatalogDSN string `yaml:"shadow_catalog_dsn"`
	} `yaml:"roles"`

	Replication struct {
		Publication  string `yaml:"publication"`
		Subscription string `yaml:"subscription"`
	} `yaml:"replication"`

	// SecretsFile is optional: a YAML map of name to value for ${NAME}
	// references.
	SecretsFile string `yaml:"secrets_file"`

	Settings struct {
		Allowlist []string `yaml:"allowlist"`
		Ignore    []string `yaml:"ignore"`
	} `yaml:"settings"`

	Gate struct {
		MaxBytes             ByteSize `yaml:"max_bytes"`
		MaxAge               Duration `yaml:"max_age"`
		ProgressPollInterval Duration `yaml:"progress_poll_interval"`
		PollTimeout          Duration `yaml:"poll_timeout"`
	} `yaml:"gate"`

	WAL struct {
		SampleInterval     Duration `yaml:"sample_interval"`
		IdleSampleInterval Duration `yaml:"idle_sample_interval"`
	} `yaml:"wal"`

	Shadow struct {
		Workers          int      `yaml:"workers"`
		StatementTimeout Duration `yaml:"statement_timeout"`
		LockTimeout      Duration `yaml:"lock_timeout"`
	} `yaml:"shadow"`

	Recheck struct {
		LockTimeout        Duration `yaml:"lock_timeout"`
		Pool               int      `yaml:"pool"`
		BudgetFraction     float64  `yaml:"budget_fraction"`
		BudgetWindow       Duration `yaml:"budget_window"`
		MaxRounds          int      `yaml:"max_rounds"`
		ConfirmDelay       Duration `yaml:"confirm_delay"`
		SecondConfirmDelay Duration `yaml:"second_confirm_delay"`
		TimeoutFactor      int      `yaml:"timeout_factor"`
		MinTimeout         Duration `yaml:"min_timeout"`
		CandidateMaxWait   Duration `yaml:"candidate_max_wait"`
		MaxCandidateBytes  ByteSize `yaml:"max_candidate_bytes"`
		ChurnLimit         int      `yaml:"churn_limit"`
	} `yaml:"recheck"`

	Compare struct {
		ExampleBytes           ByteSize             `yaml:"example_bytes"`
		CanonicalMaxValueBytes ByteSize             `yaml:"canonical_max_value_bytes"`
		AllowColumnShape       []ColumnShapeAllowed `yaml:"allow_column_shape"`
	} `yaml:"compare"`

	Breaker struct {
		Window        Duration `yaml:"window"`
		MinAttempts   int      `yaml:"min_attempts"`
		FailureRatio  float64  `yaml:"failure_ratio"`
		OpenPeriod    Duration `yaml:"open_period"`
		MaxOpenPeriod Duration `yaml:"max_open_period"`
		Trials        int      `yaml:"trials"`
	} `yaml:"breaker"`

	Catalog struct {
		Refresh      Duration `yaml:"refresh"`
		QueryTimeout Duration `yaml:"query_timeout"`
	} `yaml:"catalog"`

	Preflight struct {
		SubscriptionPoll Duration `yaml:"subscription_poll"`
	} `yaml:"preflight"`

	Classify struct {
		Workers          int      `yaml:"workers"`
		CacheEntries     int      `yaml:"cache_entries"`
		WorkerChannel    int      `yaml:"worker_channel"`
		MaxInflightBytes ByteSize `yaml:"max_inflight_bytes"`
		MaxHeldBytes     ByteSize `yaml:"max_held_bytes"`
		DeniedViews      []string `yaml:"denied_views"`
		AllowedFunctions []string `yaml:"allowed_functions"`
	} `yaml:"classify"`

	Session struct {
		MaxDecodedMessage ByteSize `yaml:"max_decoded_message"`
		MaxRecordBytes    ByteSize `yaml:"max_record_bytes"`
	} `yaml:"session"`

	Results struct {
		MaxShapes int `yaml:"max_shapes"`
	} `yaml:"results"`

	Drain struct {
		Deadline Duration `yaml:"deadline"`
	} `yaml:"drain"`

	Run struct {
		Warmup        Duration `yaml:"warmup"`
		Duration      Duration `yaml:"duration"`
		MaxStatements int64    `yaml:"max_statements"`
		MaxShadowed   int64    `yaml:"max_shadowed"`
	} `yaml:"run"`

	Verdict struct {
		MinSamplesPerShape    int     `yaml:"min_samples_per_shape"`
		MinCoverage           float64 `yaml:"min_coverage"`
		MaxUnverifiedFraction float64 `yaml:"max_unverified_fraction"`
	} `yaml:"verdict"`

	Report struct {
		TopN             int      `yaml:"top_n"`
		InterimInterval  Duration `yaml:"interim_interval"`
		ExamplesPerClass int      `yaml:"examples_per_class"`
		MaxExampleBytes  ByteSize `yaml:"max_example_bytes"`
		ShowValues       bool     `yaml:"show_values"`
		Dir              string   `yaml:"dir"`
	} `yaml:"report"`
}

// ColumnShapeAllowed allows one column's type to differ between the primary
// and the shadow. From and To are written as format_type prints them.
type ColumnShapeAllowed struct {
	Column string `yaml:"column"`
	From   string `yaml:"from"`
	To     string `yaml:"to"`
}

// Default returns a Config holding only the defaults.
func Default() Config {
	var cfg Config
	if err := decodeStrict(defaultsYAML(), &cfg); err != nil {
		panic(fmt.Sprintf("config: defaults table doesn't decode: %v", err))
	}
	return cfg
}

// defaultsYAML renders the defaults table as nested YAML.
func defaultsYAML() []byte {
	var out bytes.Buffer
	section := ""
	for _, entry := range Defaults {
		group, leaf, isNested := strings.Cut(entry.Key, ".")
		if !isNested {
			section = ""
			fmt.Fprintf(&out, "%s: %s\n", entry.Key, quoteScalar(entry.Default))
			continue
		}
		if group != section {
			fmt.Fprintf(&out, "%s:\n", group)
			section = group
		}
		fmt.Fprintf(&out, "  %s: %s\n", leaf, quoteScalar(entry.Default))
	}
	return out.Bytes()
}

// quoteScalar quotes values YAML would otherwise misread, such as ":6432".
// Numbers and lists stay unquoted so they decode into their field types.
func quoteScalar(value string) string {
	if strings.HasPrefix(value, ":") {
		return fmt.Sprintf("%q", value)
	}
	return value
}

// Load reads a config file over the defaults, resolves ${NAME} references
// and validates the result.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the operator chooses the config file.
	if err != nil {
		return Config{}, err
	}
	return Parse(data, os.LookupEnv)
}

// Parse decodes YAML over the defaults, resolves ${NAME} references and
// validates. A reference resolves from the secrets file when it holds the
// name, and from the environment otherwise.
func Parse(data []byte, lookupEnv func(string) (string, bool)) (Config, error) {
	cfg := Default()
	if err := decodeStrict(data, &cfg); err != nil {
		return Config{}, err
	}
	secrets := map[string]string{}
	if cfg.SecretsFile != "" {
		secretData, err := os.ReadFile(cfg.SecretsFile)
		if err != nil {
			return Config{}, fmt.Errorf("secrets_file: %w", err)
		}
		if err := yaml.Unmarshal(secretData, &secrets); err != nil {
			return Config{}, fmt.Errorf("secrets_file: %w", err)
		}
	}
	lookup := func(name string) (string, bool) {
		if value, ok := secrets[name]; ok {
			return value, true
		}
		return lookupEnv(name)
	}
	if err := resolveReferences(&cfg, lookup); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func decodeStrict(data []byte, cfg *Config) error {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("config: %w", err)
	}
	return nil
}

var reference = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// resolveReferences replaces ${NAME} in the fields that hold addresses,
// DSNs and file paths.
func resolveReferences(cfg *Config, lookup func(string) (string, bool)) error {
	fields := []*string{
		&cfg.Primary.Address, &cfg.Primary.ServerName, &cfg.Primary.CAFile, &cfg.Primary.CertFile, &cfg.Primary.KeyFile,
		&cfg.Roles.RecheckDSN, &cfg.Roles.CatalogDSN, &cfg.Roles.ShadowDSN, &cfg.Roles.ShadowCatalogDSN,
	}
	var missing []string
	for _, field := range fields {
		*field = reference.ReplaceAllStringFunc(*field, func(match string) string {
			name := reference.FindStringSubmatch(match)[1]
			value, ok := lookup(name)
			if !ok {
				missing = append(missing, name)
			}
			return value
		})
	}
	if len(missing) > 0 {
		return fmt.Errorf("config: unresolved references: %s", strings.Join(missing, ", "))
	}
	return nil
}

// Validate checks required keys, durations, the key file's mode and the
// settings lists.
func (c Config) Validate() error {
	var problems []string
	required := map[string]string{
		"primary.address": c.Primary.Address, "primary.server_name": c.Primary.ServerName,
		"primary.ca_file": c.Primary.CAFile, "primary.cert_file": c.Primary.CertFile,
		"primary.key_file":  c.Primary.KeyFile,
		"roles.recheck_dsn": c.Roles.RecheckDSN, "roles.catalog_dsn": c.Roles.CatalogDSN,
		"roles.shadow_dsn": c.Roles.ShadowDSN, "roles.shadow_catalog_dsn": c.Roles.ShadowCatalogDSN,
		"replication.publication": c.Replication.Publication, "replication.subscription": c.Replication.Subscription,
	}
	for _, key := range slices.Sorted(maps.Keys(required)) {
		if required[key] == "" {
			problems = append(problems, key+" is required")
		}
	}

	durations := map[string]Duration{
		"gate.max_age": c.Gate.MaxAge, "gate.progress_poll_interval": c.Gate.ProgressPollInterval,
		"gate.poll_timeout": c.Gate.PollTimeout, "wal.sample_interval": c.WAL.SampleInterval,
		"wal.idle_sample_interval": c.WAL.IdleSampleInterval, "shadow.statement_timeout": c.Shadow.StatementTimeout,
		"shadow.lock_timeout": c.Shadow.LockTimeout, "recheck.lock_timeout": c.Recheck.LockTimeout,
		"recheck.budget_window": c.Recheck.BudgetWindow, "recheck.min_timeout": c.Recheck.MinTimeout,
		"recheck.candidate_max_wait": c.Recheck.CandidateMaxWait,
		"recheck.confirm_delay":      c.Recheck.ConfirmDelay, "breaker.window": c.Breaker.Window,
		"breaker.open_period": c.Breaker.OpenPeriod, "breaker.max_open_period": c.Breaker.MaxOpenPeriod,
		"catalog.refresh": c.Catalog.Refresh, "catalog.query_timeout": c.Catalog.QueryTimeout,
		"preflight.subscription_poll": c.Preflight.SubscriptionPoll, "drain.deadline": c.Drain.Deadline,
		"report.interim_interval": c.Report.InterimInterval,
	}
	for _, key := range slices.Sorted(maps.Keys(durations)) {
		if durations[key] <= 0 {
			problems = append(problems, key+" must be positive")
		}
	}
	counts := map[string]int{
		"shadow.workers": c.Shadow.Workers, "recheck.pool": c.Recheck.Pool,
		"recheck.max_rounds": c.Recheck.MaxRounds, "recheck.timeout_factor": c.Recheck.TimeoutFactor,
		"recheck.churn_limit": c.Recheck.ChurnLimit,
	}
	for _, key := range slices.Sorted(maps.Keys(counts)) {
		if counts[key] <= 0 {
			problems = append(problems, key+" must be positive")
		}
	}
	if c.Classify.MaxHeldBytes <= 0 {
		problems = append(problems, "classify.max_held_bytes must be positive")
	}
	if c.Recheck.BudgetFraction <= 0 || c.Recheck.BudgetFraction > 1 {
		problems = append(problems, "recheck.budget_fraction must be above 0 and at most 1")
	}
	if c.Recheck.SecondConfirmDelay < 0 {
		problems = append(problems, "recheck.second_confirm_delay must not be negative")
	}
	if c.Run.Duration < 0 {
		problems = append(problems, "run.duration must not be negative")
	}
	if c.Run.Warmup < 0 {
		problems = append(problems, "run.warmup must not be negative")
	}

	for _, name := range c.Settings.Allowlist {
		if slices.Contains(c.Settings.Ignore, name) {
			problems = append(problems, fmt.Sprintf("setting %q is in both settings.allowlist and settings.ignore", name))
		}
	}

	if c.Primary.KeyFile != "" {
		if info, err := os.Stat(c.Primary.KeyFile); err != nil {
			problems = append(problems, fmt.Sprintf("primary.key_file: %v", err))
		} else if info.Mode().Perm()&0o077 != 0 {
			problems = append(problems, fmt.Sprintf("primary.key_file has mode %04o; it must be 0600 or stricter", info.Mode().Perm()))
		}
	}

	if len(problems) > 0 {
		return fmt.Errorf("config: %s", strings.Join(problems, "; "))
	}
	return nil
}

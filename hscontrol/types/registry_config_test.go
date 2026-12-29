package types

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The bearer is the whole of the head's authority on the registry channel, so
// where it may come from — and which source wins — is part of the contract
// rather than an implementation detail.
func TestResolveRegistryBearer(t *testing.T) {
	const (
		fromEnv    = "bearer-from-env-marker"    //nolint:gosec // test marker, not a real credential
		fromFile   = "bearer-from-file-marker"   //nolint:gosec // test marker, not a real credential
		fromConfig = "bearer-from-config-marker" //nolint:gosec // test marker, not a real credential
	)

	writeBearer := func(t *testing.T, contents string) string {
		t.Helper()

		path := filepath.Join(t.TempDir(), "bearer")
		require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))

		return path
	}

	t.Run("unset is empty", func(t *testing.T) {
		withViper(t, nil)

		bearer, err := resolveRegistryBearer()
		require.NoError(t, err)
		assert.Empty(t, bearer)
	})

	t.Run("the config key", func(t *testing.T) {
		withViper(t, map[string]any{"registry.bearer": fromConfig})

		bearer, err := resolveRegistryBearer()
		require.NoError(t, err)
		assert.Equal(t, fromConfig, bearer)
	})

	t.Run("a file, trimmed of the newline an editor leaves", func(t *testing.T) {
		withViper(t, map[string]any{"registry.bearer_path": writeBearer(t, fromFile+"\n")})

		bearer, err := resolveRegistryBearer()
		require.NoError(t, err)
		assert.Equal(t, fromFile, bearer)
	})

	t.Run("the environment wins over the config key", func(t *testing.T) {
		withViper(t, map[string]any{"registry.bearer": fromConfig})
		t.Setenv("REGISTRY_BEARER", fromEnv)

		bearer, err := resolveRegistryBearer()
		require.NoError(t, err)
		assert.Equal(t, fromEnv, bearer)
	})

	t.Run("the environment wins over the file, and does not read it", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.bearer_path": filepath.Join(t.TempDir(), "absent"),
		})
		t.Setenv("REGISTRY_BEARER", fromEnv)

		bearer, err := resolveRegistryBearer()
		require.NoError(t, err)
		assert.Equal(t, fromEnv, bearer)
	})

	t.Run("two config answers is a refusal", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.bearer":      fromConfig,
			"registry.bearer_path": writeBearer(t, fromFile),
		})

		_, err := resolveRegistryBearer()
		require.ErrorIs(t, err, errRegistryBearerExclusive)
	})

	// A config nobody can read is a config nobody can fix. The environment
	// winning is about which ANSWER is used; whether the file asks two
	// questions is a separate fault, and one an operator would otherwise
	// meet for the first time on the deploy that stopped injecting the
	// variable.
	t.Run("two config answers is a refusal even when the environment wins", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.bearer":      fromConfig,
			"registry.bearer_path": writeBearer(t, fromFile),
		})
		t.Setenv("REGISTRY_BEARER", fromEnv)

		_, err := resolveRegistryBearer()
		require.ErrorIs(t, err, errRegistryBearerExclusive)
	})

	t.Run("a file that is not there", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.bearer_path": filepath.Join(t.TempDir(), "absent"),
		})

		_, err := resolveRegistryBearer()
		require.Error(t, err)
	})
}

// withViper installs settings for one subtest and puts the global viper back
// afterwards, since the config loader reads it rather than being handed one.
func withViper(t *testing.T, settings map[string]any) {
	t.Helper()

	viper.Reset()
	t.Cleanup(viper.Reset)

	for key, value := range settings {
		viper.Set(key, value)
	}
}

// The bearer is the whole of the head's authority on this channel, so a
// registry named without one is a head that would call Gentility and be
// refused every time. It refuses to boot instead: a control plane that starts
// and then serves nothing is far harder to diagnose than one that does not
// start.
func TestResolveRegistry(t *testing.T) {
	const (
		bearer     = "bearer-from-config-marker" //nolint:gosec // test marker, not a real credential
		url        = "https://gentility.example"
		baseDomain = "overlay.example"
	)

	t.Run("no registry at all", func(t *testing.T) {
		withViper(t, nil)

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Empty(t, got.URL)
		assert.Empty(t, got.Bearer)
	})

	t.Run("a url and a bearer", func(t *testing.T) {
		withViper(t, map[string]any{"registry.url": url, "registry.bearer": bearer})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, url, got.URL)
		assert.Equal(t, bearer, got.Bearer)
	})

	t.Run("a url with no bearer refuses to boot", func(t *testing.T) {
		withViper(t, map[string]any{"registry.url": url})

		_, err := resolveRegistry(baseDomain)
		require.ErrorIs(t, err, errRegistryBearerRequired)
	})

	// The rendered World composes its names under the registry's own base
	// domain, and the head needs the same one to build the search domains it
	// hands a client and to compose a name for a World that carries none.
	// A head with no base domain at all would serve nodes no search domain
	// and, on that fallback, no name — a control plane that starts and then
	// resolves nothing.
	t.Run("a url with no base domain refuses to boot", func(t *testing.T) {
		withViper(t, map[string]any{"registry.url": url, "registry.bearer": bearer})

		_, err := resolveRegistry("")
		require.ErrorIs(t, err, errRegistryBaseDomainRequired)
	})

	// No registry, no requirement: upstream headscale runs happily with no
	// base domain at all.
	t.Run("no base domain is fine without a registry", func(t *testing.T) {
		withViper(t, nil)

		_, err := resolveRegistry("")
		require.NoError(t, err)
	})

	// A bearer with no url is inert rather than wrong: nothing reads it,
	// and refusing would break a config that pre-stages the secret.
	t.Run("a bearer with no url is inert", func(t *testing.T) {
		withViper(t, map[string]any{"registry.bearer": bearer})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Empty(t, got.URL)
		assert.Equal(t, bearer, got.Bearer)
	})
}

// The cache path is where the head's persisted World cache and change cursor
// live (design §4: "the head persists its cache to disk"). It has a default
// because a head that lost it would silently fall back to full refreshes on
// every boot, which looks like nothing at all until the installation is big
// enough for it to matter.
func TestResolveRegistryCachePath(t *testing.T) {
	const (
		bearer     = "bearer-from-config-marker" //nolint:gosec // test marker, not a real credential
		url        = "https://gentility.example"
		baseDomain = "overlay.example"
	)

	t.Run("unset falls back to the default", func(t *testing.T) {
		withViper(t, map[string]any{"registry.url": url, "registry.bearer": bearer})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, defaultRegistryCachePath, got.CachePath)
	})

	t.Run("set is honoured", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":        url,
			"registry.bearer":     bearer,
			"registry.cache_path": "/srv/head/cache.json",
		})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, "/srv/head/cache.json", got.CachePath)
	})
}

// The grace and the audit each have a default, and for each zero is an
// operator's answer rather than an absent one: zero grace never closes a node,
// zero audit never audits.
func TestResolveRegistryGraceAndAudit(t *testing.T) {
	const (
		bearer     = "bearer-from-config-marker" //nolint:gosec // test marker, not a real credential
		url        = "https://gentility.example"
		baseDomain = "overlay.example"
	)

	t.Run("unset falls back to the defaults", func(t *testing.T) {
		withViper(t, map[string]any{"registry.url": url, "registry.bearer": bearer})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, 30*time.Second, got.RefusedWorldGrace)
		assert.Equal(t, time.Hour, got.AuditInterval)
	})

	t.Run("set is honoured", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":                 url,
			"registry.bearer":              bearer,
			"registry.refused_world_grace": "90s",
			"registry.audit_interval":      "10m",
		})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, 90*time.Second, got.RefusedWorldGrace)
		assert.Equal(t, 10*time.Minute, got.AuditInterval)
	})

	t.Run("zero is zero, and turns each off", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":                 url,
			"registry.bearer":              bearer,
			"registry.refused_world_grace": "0s",
			"registry.audit_interval":      "0s",
		})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Zero(t, got.RefusedWorldGrace)
		assert.Zero(t, got.AuditInterval)
	})

	// A bare 0, as YAML gives it, is zero too.
	t.Run("a bare zero is zero", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":                 url,
			"registry.bearer":              bearer,
			"registry.refused_world_grace": 0,
			"registry.audit_interval":      0,
		})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Zero(t, got.RefusedWorldGrace)
		assert.Zero(t, got.AuditInterval)
	})

	// A number with no unit is nanoseconds to a duration: 30 would be a
	// grace of thirty nanoseconds. It refuses to boot, and so does anything
	// under a second and anything negative.
	for _, key := range []string{"registry.refused_world_grace", "registry.audit_interval"} {
		for name, value := range map[string]any{
			"a number with no unit":           30,
			"a number with no unit, in words": "30",
			"under a second":                  "500ms",
			"a nanosecond":                    "1ns",
			"negative":                        "-5s",
			"not a duration":                  "soon",
		} {
			t.Run(key+": "+name+" refuses to boot", func(t *testing.T) {
				withViper(t, map[string]any{"registry.url": url, "registry.bearer": bearer, key: value})

				_, err := resolveRegistry(baseDomain)
				require.ErrorIs(t, err, errRegistryDuration)
			})
		}
	}

	t.Run("a second is the least", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":                 url,
			"registry.bearer":              bearer,
			"registry.refused_world_grace": "1s",
		})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, time.Second, got.RefusedWorldGrace)
	})

	// A config written for the head before this one still loads: the key
	// it sets is simply no longer read.
	t.Run("the retired refresh_timeout is ignored", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":             url,
			"registry.bearer":          bearer,
			"registry.refresh_timeout": "90s",
		})

		_, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
	})
}

// What the head may ask of the registry: 480 reads at once and 8 a second
// unless it is told otherwise, and never nothing.
func TestResolveRegistryReadBudget(t *testing.T) {
	const (
		bearer     = "bearer-from-config-marker" //nolint:gosec // test marker, not a real credential
		url        = "https://gentility.example"
		baseDomain = "overlay.example"
	)

	t.Run("unset falls back to the defaults", func(t *testing.T) {
		withViper(t, map[string]any{"registry.url": url, "registry.bearer": bearer})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, 480, got.ReadBurst)
		assert.Equal(t, 8, got.ReadRate)
	})

	t.Run("set is honoured", func(t *testing.T) {
		withViper(t, map[string]any{
			"registry.url":        url,
			"registry.bearer":     bearer,
			"registry.read_burst": 4800,
			"registry.read_rate":  80,
		})

		got, err := resolveRegistry(baseDomain)
		require.NoError(t, err)
		assert.Equal(t, 4800, got.ReadBurst)
		assert.Equal(t, 80, got.ReadRate)
	})

	for name, settings := range map[string]map[string]any{
		"a burst of zero":      {"registry.read_burst": 0},
		"a negative burst":     {"registry.read_burst": -1},
		"a rate of zero":       {"registry.read_rate": 0},
		"a negative rate":      {"registry.read_rate": -8},
		"a rate past the most": {"registry.read_rate": 1001},
		"a rate in words":      {"registry.read_rate": "fast"},
	} {
		t.Run(name+" refuses to boot", func(t *testing.T) {
			settings["registry.url"] = url
			settings["registry.bearer"] = bearer
			withViper(t, settings)

			_, err := resolveRegistry(baseDomain)
			require.ErrorIs(t, err, errRegistryReadBudget)
		})
	}
}

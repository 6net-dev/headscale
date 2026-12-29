package hscontrol

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/state"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

// TestRegisterErrorIsAKind: a device whose registration fails is told what kind
// of failure it was, in words of the head's own. The text of the error is for
// the log.
//
// Not parallel: it reads the global logger.
func TestRegisterErrorIsAKind(t *testing.T) {
	var logged bytes.Buffer

	logger := log.Logger
	log.Logger = zerolog.New(&logged)

	t.Cleanup(func() { log.Logger = logger })

	app, _ := registryApp(t)
	user := app.state.CreateUserForTest("register-error")
	ns := &noiseServer{headscale: app, machineKey: key.NewMachine().Public()}

	send := func(t *testing.T, body []byte) string {
		t.Helper()
		logged.Reset()

		rec := httptest.NewRecorder()
		ns.RegistrationHandler(rec, httptest.NewRequestWithContext(
			t.Context(), http.MethodPost, "/machine/register", bytes.NewReader(body),
		))
		require.Equal(t, http.StatusOK, rec.Code)

		var resp tailcfg.RegisterResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		assert.Equal(t, resp.Error == "", resp.MachineAuthorized)

		return resp.Error
	}

	register := func(t *testing.T, change func(*tailcfg.RegisterRequest)) string {
		t.Helper()

		req := unansweredRequest(t, app, user)(key.NewNode().Public())
		req.Version = tailcfg.CurrentCapabilityVersion

		if change != nil {
			change(&req)
		}

		body, err := json.Marshal(req)
		require.NoError(t, err)

		return send(t, body)
	}

	answering := func(t *testing.T, status int) string {
		t.Helper()

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)

		return server.URL
	}

	away := httptest.NewServer(http.NotFoundHandler())
	away.Close()

	tests := []struct {
		name     string
		registry string
		told     string
		logged   string
	}{
		{"not reached", away.URL, regErrNotRecorded, away.URL},
		{"answers 500", answering(t, http.StatusInternalServerError), regErrNotRecorded, "500"},
		{"answers 401", answering(t, http.StatusUnauthorized), regErrNotRecorded, "not the head"},
		{"answers 200 with nothing", answering(t, http.StatusOK), regErrNotRecorded, "decoding registration"},
		{"answers 429", answering(t, http.StatusTooManyRequests), regErrBusy, "too many calls"},
	}

	for _, tt := range tests {
		t.Run("the registry "+tt.name, func(t *testing.T) {
			app.state.SetRegistryHook(state.NewRegistryHook(registry.New(tt.registry, "test-bearer"), nil))

			told := register(t, nil)
			assert.Equal(t, tt.told, told)
			assert.NotContains(t, told, strings.TrimPrefix(tt.registry, "http://"))
			assert.Contains(t, logged.String(), tt.logged)
			assert.NotContains(t, logged.String(), "test-bearer")
		})
	}

	t.Run("a refusal of the registry's", func(t *testing.T) {
		conflict := registry.New(answering(t, http.StatusConflict), "test-bearer")
		app.state.SetRegistryHook(state.NewRegistryHook(conflict, nil))

		assert.Equal(t, "registration refused by the registry", register(t, nil))
	})

	t.Run("tags the key does not have", func(t *testing.T) {
		told := register(t, func(req *tailcfg.RegisterRequest) {
			req.Hostinfo.RequestTags = []string{"tag:asked-for"}
		})
		assert.Equal(t, regErrTags, told)
		assert.Contains(t, logged.String(), "tag:asked-for")
	})

	t.Run("a request that cannot be read", func(t *testing.T) {
		// The version and the node key can be, and the expiry cannot.
		body := `{"Version":999,"NodeKey":"` + key.NewNode().Public().String() + `","Expiry":"never"}`
		assert.Equal(t, regErrRequest, send(t, []byte(body)))
		assert.Contains(t, logged.String(), "never")
	})

	// loggedError is the text that was logged, which has to have been cut.
	loggedError := func(t *testing.T) string {
		t.Helper()

		var line struct{ Error string }
		require.NoError(t, json.Unmarshal(logged.Bytes(), &line))
		assert.True(t, strings.HasSuffix(line.Error, "..."), line.Error)
		assert.LessOrEqual(t, len(line.Error), maxLoggedRegErr+len("..."))

		return line.Error
	}

	t.Run("a long request that cannot be read", func(t *testing.T) {
		body := `{"Version":999,"NodeKey":"` + key.NewNode().Public().String() +
			`","Expiry":"` + strings.Repeat("x", 500_000) + `"}`
		assert.Equal(t, regErrRequest, send(t, []byte(body)))
		assert.True(t, strings.HasPrefix(loggedError(t), errRegisterRequest.Error()))
	})

	t.Run("long tags the key does not have", func(t *testing.T) {
		// One of the three is cut inside a character.
		for _, before := range []string{"", "x", "xx"} {
			told := register(t, func(req *tailcfg.RegisterRequest) {
				req.Hostinfo.RequestTags = []string{"tag:" + before + strings.Repeat("\u20ac", 10_000)}
			})
			assert.Equal(t, regErrTags, told)

			text := loggedError(t)
			assert.Contains(t, text, "\u20ac")
			assert.NotContains(t, text, "\ufffd")
		}
	})

	t.Run("a node key of another machine's", func(t *testing.T) {
		app.state.SetRegistryHook(nil)

		taken := key.NewNode().Public()
		other := &noiseServer{headscale: app, machineKey: key.NewMachine().Public()}

		req := unansweredRequest(t, app, user)(taken)
		_, err := app.handleRegisterWithAuthKey(req, other.machineKey)
		require.NoError(t, err)

		require.Empty(t, register(t, nil), "this machine has a node")

		pak, err := app.state.CreatePreAuthKey(user.TypedID(), true, false, new(time.Now().Add(time.Hour)), nil)
		require.NoError(t, err)

		told := register(t, func(req *tailcfg.RegisterRequest) {
			req.NodeKey = taken
			req.Auth = &tailcfg.RegisterResponseAuth{AuthKey: pak.Key}
		})
		assert.Equal(t, state.ErrNodeKeyInUse.Error(), told)
	})

	t.Run("anything else", func(t *testing.T) {
		require.NoError(t, app.state.DB().DB.Exec(`CREATE TRIGGER fail BEFORE UPDATE ON nodes
			BEGIN SELECT RAISE(ABORT, 'what the database says'); END`).Error)

		assert.Equal(t, regErrInternal, register(t, nil))
		assert.Contains(t, logged.String(), "what the database says")
	})
}

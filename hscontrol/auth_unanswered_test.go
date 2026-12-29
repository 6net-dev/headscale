package hscontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/state"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

// unansweredRequest is a registration with a single-use key made for user.
func unansweredRequest(
	t *testing.T,
	app *Headscale,
	user *types.User,
) func(key.NodePublic) tailcfg.RegisterRequest {
	t.Helper()

	pak, err := app.state.CreatePreAuthKey(user.TypedID(), false, false, nil, nil)
	require.NoError(t, err)

	return func(nodeKey key.NodePublic) tailcfg.RegisterRequest {
		return tailcfg.RegisterRequest{
			Auth:     &tailcfg.RegisterResponseAuth{AuthKey: pak.Key},
			NodeKey:  nodeKey,
			Hostinfo: &tailcfg.Hostinfo{Hostname: "unanswered-node"},
			Expiry:   time.Now().Add(24 * time.Hour),
		}
	}
}

// TestRegisterAgainAfterAnUnansweredRegistration is what a device sees when
// the answer to its registration is lost: it asks again with the same machine
// key and the same single-use key, under a new node key, because the client
// makes one for every login it tries. From then on the first node key, which
// it was never told it had, is no node's.
func TestRegisterAgainAfterAnUnansweredRegistration(t *testing.T) {
	app := createTestApp(t)

	user := app.state.CreateUserForTest("unanswered")
	request := unansweredRequest(t, app, user)

	machineKey := key.NewMachine()
	firstKey := key.NewNode().Public()

	_, err := app.handleRegisterWithAuthKey(request(firstKey), machineKey.Public())
	require.NoError(t, err)

	// The answer is lost here.
	secondKey := key.NewNode().Public()

	resp, err := app.handleRegisterWithAuthKey(request(secondKey), machineKey.Public())
	require.NoError(t, err, "the same machine, with the key its node was made with")
	require.True(t, resp.MachineAuthorized)

	nodes := app.state.ListNodesByUser(types.UserID(user.ID))
	require.Equal(t, 1, nodes.Len(), "one machine has one node")
	require.Equal(t, secondKey, nodes.At(0).NodeKey())

	ns := &noiseServer{headscale: app, machineKey: machineKey.Public()}

	_, err = ns.getAndValidateNode(tailcfg.MapRequest{NodeKey: firstKey})
	require.Error(t, err, "a map request under the first node key")

	node, err := ns.getAndValidateNode(tailcfg.MapRequest{NodeKey: secondKey})
	require.NoError(t, err)
	require.Equal(t, nodes.At(0).ID(), node.ID())
}

// TestRegisterAgainWhenTheRegistryDoesNotAnswer: a head with a registry
// records the new node key there before it keeps it. With the registry away
// the device is not given a node, and is not told its key is refused: the
// answer is an error of the head's, as for any registration the registry was
// not there for.
func TestRegisterAgainWhenTheRegistryDoesNotAnswer(t *testing.T) {
	app, _ := registryApp(t)

	user := app.state.CreateUserForTest("unanswered")
	request := unansweredRequest(t, app, user)

	machineKey := key.NewMachine()
	firstKey := key.NewNode().Public()

	_, err := app.handleRegisterWithAuthKey(request(firstKey), machineKey.Public())
	require.NoError(t, err)

	// The registry goes away: a server that is closed before it is asked.
	away := httptest.NewServer(http.NotFoundHandler())
	away.Close()

	app.state.SetRegistryHook(state.NewRegistryHook(registry.New(away.URL, "test-bearer"), nil))

	resp, err := app.handleRegisterWithAuthKey(request(key.NewNode().Public()), machineKey.Public())
	require.Error(t, err)
	assert.Nil(t, resp)

	_, refused := errors.AsType[HTTPError](err)
	assert.False(t, refused, "the device is not told its key is refused: %v", err)

	nodes := app.state.ListNodesByUser(types.UserID(user.ID))
	require.Equal(t, 1, nodes.Len())
	require.Equal(t, firstKey, nodes.At(0).NodeKey(), "the node keeps the node key it had")
}

// TestRegisterAgainFromARequestThatWasAbandoned goes through the handler a
// device's request arrives at. A request whose sender has gone does not move
// the node, and one whose sender is there does.
func TestRegisterAgainFromARequestThatWasAbandoned(t *testing.T) {
	app := createTestApp(t)

	user := app.state.CreateUserForTest("unanswered")
	request := unansweredRequest(t, app, user)
	ns := &noiseServer{headscale: app, machineKey: key.NewMachine().Public()}

	register := func(ctx context.Context, nodeKey key.NodePublic) tailcfg.RegisterResponse {
		t.Helper()

		req := request(nodeKey)
		req.Version = tailcfg.CurrentCapabilityVersion

		body, err := json.Marshal(req)
		require.NoError(t, err)

		rec := httptest.NewRecorder()
		ns.RegistrationHandler(rec, httptest.NewRequestWithContext(
			ctx, http.MethodPost, "/machine/register", bytes.NewReader(body),
		))
		require.Equal(t, http.StatusOK, rec.Code)

		var resp tailcfg.RegisterResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))

		return resp
	}

	held := func() key.NodePublic {
		t.Helper()

		nodes := app.state.ListNodesByUser(types.UserID(user.ID))
		require.Equal(t, 1, nodes.Len())

		return nodes.At(0).NodeKey()
	}

	gone, cancel := context.WithCancel(t.Context())
	cancel()

	firstKey := key.NewNode().Public()
	require.Empty(t, register(t.Context(), firstKey).Error)

	resp := register(gone, key.NewNode().Public())
	assert.Equal(t, "authkey already used", resp.Error)
	assert.Equal(t, firstKey, held())

	secondKey := key.NewNode().Public()
	require.Empty(t, register(t.Context(), secondKey).Error)
	assert.Equal(t, secondKey, held())
}

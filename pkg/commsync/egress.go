// mautrix-discord - A Matrix-Discord puppeting bridge.
// Copyright (C) 2026 Haven Media Solutions
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.
package commsync

// Every request of a login goes through the link gateway, and a program on
// the person's own computer makes it (github.com/havenms/bridge-linktransport).
// That is the REST API (discord.com/api), the gateway WebSocket
// (gateway.discord.gg), and the media downloads (cdn.discordapp.com,
// media.discordapp.net, and the external image proxy
// images-ext-*.discordapp.net).
//
// Three kinds of client exist:
//   - the REST client of a login (NewLinkClient on the login's link);
//   - the gateway client of a login (NewGatewayClient): the transport
//     carries the WebSocket upgrade, and every gateway host goes to
//     gateway.discord.gg (see GatewayHost);
//   - the shared download client of the connector (NewDownloadClient): it
//     takes the link from the request context, and refuses a request that
//     has none.
//
// Voice is never used: CommSync bridges text only, and a voice connection
// would leave from the bridge (UDP).
//
// This file is the only place that builds a transport. The test in
// transport_guard_test.go fails on any other.

import (
	"context"
	"net/http"
	"strings"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
)

// GatewayHost is the one gateway host that the link carries. Discord names
// a regional host for a resume (resume_gateway_url in READY). The helper on
// the computer takes exact hosts only, so a resume goes to GatewayHost too.
// Discord can refuse that resume; the session then identifies again, and
// the catch-up brings what the gap held.
const GatewayHost = "gateway.discord.gg"

// LinkTransport returns the transport for one sign-in. A sign-in with no
// credential, or a bridge with no gateway, gets a transport that refuses
// every request.
func LinkTransport(gatewayURL, linkLogin string) *linktransport.Transport {
	return linktransport.New(gatewayURL, linkLogin)
}

// Refusing is the transport of a client before it has a link: it refuses
// every request.
var Refusing = linktransport.Refusing

// NewLinkClient is an http.Client whose every request goes through link.
func NewLinkClient(link http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{Transport: link, Timeout: timeout}
}

// NewGatewayClient is the gateway client of a login. coder/websocket sends
// the upgrade through the transport, and the link carries it (a 101 answer
// has a body that reads and writes the socket).
func NewGatewayClient(link http.RoundTripper) *http.Client {
	return &http.Client{Transport: gatewayTransport{link: link}}
}

// gatewayTransport sends every gateway host to GatewayHost, and asks for
// plain JSON messages.
//
// The computer keeps the Discord token. It puts the token into the
// IDENTIFY and RESUME messages, and it takes a new token out of READY, so
// it must read each message. A compressed message it cannot read ends the
// socket. So the gateway URL carries no `compress` parameter, and Discord
// sends each message as a text frame that discordgo reads as JSON.
type gatewayTransport struct{ link http.RoundTripper }

func (g gatewayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if IsGatewayHost(req.URL.Hostname()) {
		req = req.Clone(req.Context())
		req.URL.Host = GatewayHost
		req.Host = GatewayHost
		q := req.URL.Query()
		if q.Has("compress") {
			q.Del("compress")
			req.URL.RawQuery = q.Encode()
		}
	}
	return g.link.RoundTrip(req)
}

// IsGatewayHost is true for gateway.discord.gg and the regional gateway
// hosts (gateway-us-east1-b.discord.gg).
func IsGatewayHost(host string) bool {
	host = strings.ToLower(host)
	if !strings.HasSuffix(host, ".discord.gg") {
		return false
	}
	name := strings.TrimSuffix(host, ".discord.gg")
	return name == "gateway" || (strings.HasPrefix(name, "gateway-") && !strings.Contains(name, "."))
}

type linkKey struct{}

// WithLink puts the link of a login on a context, for the shared download
// client.
func WithLink(ctx context.Context, link http.RoundTripper) context.Context {
	if link == nil {
		return ctx
	}
	return context.WithValue(ctx, linkKey{}, link)
}

// ContextTransport sends a request through the link on its context. A
// request with no link is refused: the bridge never fetches a Discord file,
// avatar, or emoji from its own address.
type ContextTransport struct{}

func (ContextTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if link, ok := req.Context().Value(linkKey{}).(http.RoundTripper); ok {
		return link.RoundTrip(req)
	}
	return Refusing.RoundTrip(req)
}

// NewDownloadClient is the shared download client of the connector: every
// request goes through the link on its context.
func NewDownloadClient(timeout time.Duration) *http.Client {
	return &http.Client{Transport: ContextTransport{}, Timeout: timeout}
}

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

import (
	"bufio"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// networkSite matches a line that can build or pick a network path: a
// client, a transport, a dialer, a proxy, the uTLS client of upstream, or
// the link of a client.
var networkSite = regexp.MustCompile(`http\.DefaultClient|http\.DefaultTransport|http\.Client\{|http\.Transport\{|websocket\.Dial\(|websocket\.Dialer\{|net\.Dial|tls\.Dial|DialContext|DialUDP|NetDialTLSContext|http\.(Get|Post|Head|PostForm)\(|\.Transport = |\.Client = |GatewayHTTPClient = |NewLinkClient\(|NewGatewayClient\(|NewDownloadClient\(|commsync\.Refusing|LinkTransport\(|discordtransport\.|req\.C\(|utls\.UClient|\.Compile\(\)|GetHTTPClientSettings\(\)`)

// notBuilt are folders of the tree that the bridge binary does not build.
// TestNotBuiltStaysOut checks that nothing imports them.
var notBuilt = []string{
	// A copy of the discordgo library that upstream is moving to. The
	// binary uses github.com/bwmarrin/discordgo (replaced by
	// github.com/beeper/discordgo) instead.
	"pkg/meowcord/",
}

// knownSites are the network sites of the tree, each with why it cannot
// reach Discord except through the link. A new site fails the test until a
// person checks it and adds it here.
var knownSites = map[string]string{
	// The session of a login: REST and gateway through the link of the login.
	"pkg/connector/session.go|session.Client = commsync.NewLinkClient(link, 20*time.Second)": "link",
	"pkg/connector/session.go|session.GatewayHTTPClient = commsync.NewGatewayClient(link)":   "link: the gateway client",
	// The sign-in: the link of the sign-in's credential.
	"pkg/connector/login_generic.go|session, err := NewDiscordSession(ctx, commsync.LinkTransport(dl.connector.Config.LinkGatewayURL, linkLogin), token)": "link",
	// Avatars and icons of a login: the link of the login.
	"pkg/connector/client.go|httpClient:      commsync.NewLinkClient(link.Transport, 60*time.Second),": "link",
	"pkg/connector/client.go|login.Client = &cl":                                                       "not a network client: the bridgev2 client of the login",
	// Emoji and stickers: the link on the request context (msgconv.ToMatrix).
	"pkg/connector/connector.go|d.httpClient = commsync.NewDownloadClient(60 * time.Second)": "link of the context",
	// The proxy is off: proxyConfigured is always false, and every call of
	// these lines sits behind it.
	"pkg/connector/proxy.go|settings, err := d.Bridge.GetHTTPClientSettings().WithProxy(proxyURL)":                                               "unreachable: proxy off",
	"pkg/connector/proxy.go|settings = d.Bridge.GetHTTPClientSettings()":                                                                         "unreachable: proxy off",
	"pkg/connector/proxy.go|restClient, err = discordtransport.CompileTransport(settings, discordtransport.TransportOptions{CookieJar: true})":   "unreachable: proxy off",
	"pkg/connector/proxy.go|wsClient, err = discordtransport.CompileGatewayClient(settings, discordtransport.TransportOptions{CookieJar: true})": "unreachable: proxy off",
	"pkg/connector/proxy.go|return discordtransport.ApplyToSession(session, settings)":                                                           "unreachable: proxy off",
	"pkg/connector/proxy.go|if err := discordtransport.ApplyToSession(d.Session, settings); err != nil {":                                        "unreachable: proxy off",
	"pkg/connector/proxy.go|d.httpClient = settings.Compile()":                                                                                   "unreachable: proxy off",
	// The email and password flow is off (GetLoginFlows, CreateLogin).
	"pkg/connector/login_machine.go|return &http.Client{Transport: rt, Jar: jar}, nil":                                     "unreachable: flow off",
	"pkg/connector/login_machine.go|settings = d.connector.Bridge.GetHTTPClientSettings()":                                 "unreachable: flow off",
	"pkg/connector/login_machine.go|return discordtransport.CompileTransport(settings, discordtransport.TransportOptions{": "unreachable: flow off",
	// The QR flow is off (GetLoginFlows, CreateLogin); only it uses remoteauth.
	"pkg/remoteauth/client.go|wsHTTPClient = http.DefaultClient":                                      "unreachable: flow off",
	"pkg/remoteauth/client.go|restHTTPClient = http.DefaultClient":                                    "unreachable: flow off",
	"pkg/remoteauth/client.go|conn, _, err := websocket.Dial(dialCtx, c.URL, &websocket.DialOptions{": "unreachable: flow off",
	"pkg/remoteauth/client.go|sess.Client = c.restHTTPClient":                                         "unreachable: flow off",
	// Upstream's uTLS client: only proxy.go and login_machine.go call it.
	"pkg/discordtransport/http.go|reqClient := req.C().ImpersonateChrome()":                         "unreachable: proxy and flow off",
	"pkg/discordtransport/http.go|http := req.WithTransportOverride(settings, reqClient).Compile()": "unreachable: proxy and flow off",
	"pkg/discordtransport/http.go|uconn := utls.UClient(plainConn, &utls.Config{":                   "unreachable: proxy and flow off",
	"pkg/discordtransport/http.go|session.Client = restClient":                                      "unreachable: proxy and flow off",
	"pkg/discordtransport/http.go|session.GatewayHTTPClient = gatewayClient":                        "unreachable: proxy and flow off",
	// A developer tool; build.sh builds ./cmd/mautrix-discord only.
	"cmd/authtester/main.go|client, err := discordtransport.CompileTransport(exhttp.SensibleClientSettings, discordtransport.TransportOptions{})": "not in the bridge binary",
	// This package.
	"pkg/commsync/watch.go|t := LinkTransport(gatewayURL, linkLogin)":                                         "link",
	"pkg/commsync/egress.go|func LinkTransport(gatewayURL, linkLogin string) *linktransport.Transport {":      "link",
	"pkg/commsync/egress.go|func NewLinkClient(link http.RoundTripper, timeout time.Duration) *http.Client {": "NewLinkClient",
	"pkg/commsync/egress.go|return &http.Client{Transport: link, Timeout: timeout}":                           "NewLinkClient",
	"pkg/commsync/egress.go|func NewGatewayClient(link http.RoundTripper) *http.Client {":                     "NewGatewayClient",
	"pkg/commsync/egress.go|return &http.Client{Transport: gatewayTransport{link: link}}":                     "NewGatewayClient: the link",
	"pkg/commsync/egress.go|func NewDownloadClient(timeout time.Duration) *http.Client {":                     "NewDownloadClient",
	"pkg/commsync/egress.go|return &http.Client{Transport: ContextTransport{}, Timeout: timeout}":             "NewDownloadClient: the link of the context",
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(filepath.Dir(wd))
}

func walkGo(t *testing.T, root string, fn func(rel, line string)) {
	t.Helper()
	for _, dir := range []string{"pkg", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			if d.IsDir() || !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
				return nil
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			scanner := bufio.NewScanner(f)
			scanner.Buffer(make([]byte, 1024*1024), 1024*1024)
			for scanner.Scan() {
				fn(rel, strings.TrimSpace(scanner.Text()))
			}
			return scanner.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestNoDirectPathToDiscord fails on a network site that the table does not
// list, and on a listed site that is gone.
func TestNoDirectPathToDiscord(t *testing.T) {
	found := map[string]bool{}
	walkGo(t, repoRoot(t), func(rel, line string) {
		for _, dir := range notBuilt {
			if strings.HasPrefix(rel, dir) {
				return
			}
		}
		if strings.HasPrefix(line, "//") || !networkSite.MatchString(line) {
			return
		}
		key := rel + "|" + line
		found[key] = true
		if _, ok := knownSites[key]; !ok {
			t.Errorf("new network site: %s\n  %s\nCheck that it reaches Discord only through CommSync Link, then add it to knownSites.", rel, line)
		}
	})
	for key := range knownSites {
		if !found[key] {
			t.Errorf("a listed network site is gone; remove it from knownSites: %s", key)
		}
	}
}

// TestNotBuiltStaysOut fails when a built file imports a folder that
// TestNoDirectPathToDiscord skips.
func TestNotBuiltStaysOut(t *testing.T) {
	walkGo(t, repoRoot(t), func(rel, line string) {
		for _, dir := range notBuilt {
			if strings.HasPrefix(rel, dir) {
				return
			}
			if strings.Contains(line, "\"go.mau.fi/mautrix-discord/"+strings.TrimSuffix(dir, "/")+"\"") {
				t.Errorf("%s imports %s, which the transport guard skips", rel, dir)
			}
		}
	})
}

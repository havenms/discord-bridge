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
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type fakeStore struct {
	msgs   map[id.EventID]*database.Message
	logins map[networkid.UserLoginID]*database.UserLogin
}

func (f fakeStore) GetPartByMXID(_ context.Context, mxid id.EventID) (*database.Message, error) {
	return f.msgs[mxid], nil
}

func (f fakeStore) GetLoginByID(_ context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	return f.logins[loginID], nil
}

const (
	hana  = id.UserID("@hana:northwind.example")
	other = id.UserID("@other:northwind.example")
)

func TestMessageDelivered(t *testing.T) {
	at := time.UnixMilli(1765800000000)
	store := fakeStore{
		msgs: map[id.EventID]*database.Message{
			"$taken":  {ID: "mid.1", SenderMXID: hana, Timestamp: at, Room: networkid.PortalKey{ID: "1", Receiver: "100"}},
			"$noid":   {SenderMXID: hana},
			"$theirs": {ID: "mid.2", SenderMXID: other},
			"$moved":  {ID: "mid.3", SenderMXID: hana, Room: networkid.PortalKey{ID: "2", Receiver: "200"}},
			"$orphan": {ID: "mid.4", SenderMXID: hana, Room: networkid.PortalKey{ID: "3", Receiver: "300"}},
		},
		logins: map[networkid.UserLoginID]*database.UserLogin{
			"100": {UserMXID: hana},
			"200": {UserMXID: other},
		},
	}
	cases := map[id.EventID]RespMessage{
		"$taken":   {Delivered: true, At: at.UnixMilli()},
		"$noid":    {},
		"$theirs":  {},
		"$moved":   {},
		"$orphan":  {Delivered: true},
		"$missing": {},
	}
	for evt, want := range cases {
		got, err := messageDelivered(context.Background(), store, hana, evt)
		if err != nil || got != want {
			t.Errorf("%s: got %+v, %v; want %+v", evt, got, err, want)
		}
	}
}

func TestForceSettings(t *testing.T) {
	cfg := &bridgeconfig.Config{}
	if !ForceMessageStatusEvents(cfg) || !cfg.Matrix.MessageStatusEvents || ForceMessageStatusEvents(cfg) {
		t.Fatal("message_status_events is not forced on once")
	}
	bc := &bridgeconfig.BridgeConfig{}
	bc.CleanupOnLogout.Enabled = true
	bc.CleanupOnLogout.Manual.Private = bridgeconfig.CleanupActionDelete
	bc.CleanupOnLogout.BadCredentials.Private = bridgeconfig.CleanupActionDelete
	bc.CleanupOnLogout.BadCredentials.SharedHasUsers = bridgeconfig.CleanupActionKick
	if !ForceKeepOnBadCredentials(bc) || ForceKeepOnBadCredentials(bc) {
		t.Fatal("the bad_credentials actions are not forced to nothing once")
	}
	if !bc.CleanupOnLogout.Enabled || bc.CleanupOnLogout.Manual.Private != bridgeconfig.CleanupActionDelete {
		t.Fatal("the manual cleanup changed")
	}
	if bc.CleanupOnLogout.BadCredentials.Private != bridgeconfig.CleanupActionNothing || bc.CleanupOnLogout.BadCredentials.SharedHasUsers != bridgeconfig.CleanupActionNothing {
		t.Fatal("a bad_credentials action is not nothing")
	}
	if ForceMessageStatusEvents(nil) || ForceKeepOnBadCredentials(nil) {
		t.Fatal("a nil config changed")
	}
}

func TestTakeLinkLogin(t *testing.T) {
	fields := map[string]string{"c_user": "1", LinkLoginField: "lnk_northwind"}
	if got := TakeLinkLogin(fields); got != "lnk_northwind" {
		t.Fatalf("got %q", got)
	}
	if _, ok := fields[LinkLoginField]; ok || len(fields) != 1 {
		t.Fatalf("the credential stayed in the cookies: %v", fields)
	}
}

func linkErr(code string) error {
	_, err := linktransport.New("", "").RoundTrip(httptest.NewRequest(http.MethodGet, "https://x.com/i/api/1.1/dm/inbox_initial_state.json", nil))
	if code == linktransport.CodeNoGateway {
		return err
	}
	return &linktransport.Error{Code: code}
}

func TestWrapSendError(t *testing.T) {
	plain := errors.New("x said no")
	if WrapSendError(plain) != plain {
		t.Fatal("a plain error changed")
	}
	var status bridgev2.MessageStatus
	if !errors.As(WrapSendError(linkErr(linktransport.CodeDeviceOffline)), &status) {
		t.Fatal("not a message status")
	}
	if status.ErrorReason != LinkSendStatusDeviceOffline || !status.IsCertain || status.Status != event.MessageStatusFail ||
		!strings.Contains(status.Message, "CommSync Link unavailable") {
		t.Fatalf("offline: %+v", status)
	}
	if !errors.As(WrapSendError(linkErr(linktransport.CodeTunnelLost)), &status) {
		t.Fatal("not a message status")
	}
	if status.IsCertain || status.Status != event.MessageStatusFail || !strings.Contains(status.Message, "CommSync Link interrupted") {
		t.Fatalf("interrupted: %+v", status)
	}
	if !errors.As(WrapSendError(linkErr(linktransport.CodeNoGateway)), &status) || status.ErrorReason != event.MessageStatusNetworkError || !status.IsCertain {
		t.Fatalf("no gateway: %+v", status)
	}
}

func TestLinkUnavailable(t *testing.T) {
	if LinkUnavailable(errors.New("x")) != nil {
		t.Fatal("a plain error mapped")
	}
	var resp bridgev2.RespError
	if !errors.As(LinkUnavailable(linkErr(linktransport.CodeDeviceOffline)), &resp) {
		t.Fatal("not a RespError")
	}
	if resp.ErrCode != "COM.COMMSYNC.LINK_UNAVAILABLE" || resp.ExtraData[LinkErrorExtraField] != linktransport.CodeDeviceOffline {
		t.Fatalf("got %+v", resp)
	}
}

func TestValidateGatewayURL(t *testing.T) {
	if ValidateGatewayURL("") != nil || ValidateGatewayURL("http://127.0.0.1:8444") != nil {
		t.Fatal("a good value failed")
	}
	if ValidateGatewayURL("http://gateway.northwind.example:8444") == nil || ValidateGatewayURL("ftp://127.0.0.1") == nil {
		t.Fatal("a plain http gateway off loopback passed")
	}
}

type recorder struct {
	hosts []string
	urls  []string
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.hosts = append(r.hosts, req.URL.Host)
	r.urls = append(r.urls, req.URL.String())
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func TestGatewayClientSendsEveryGatewayHostToOneHost(t *testing.T) {
	link := &recorder{}
	client := NewGatewayClient(link)
	for _, raw := range []string{
		"https://gateway.discord.gg/?v=9&encoding=json",
		"https://gateway-us-east1-b.discord.gg/?v=9&encoding=json",
		"https://cdn.discordapp.com/attachments/1/2/a.png",
	} {
		resp, err := client.Get(raw)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	if strings.Join(link.hosts, ",") != "gateway.discord.gg,gateway.discord.gg,cdn.discordapp.com" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
	for host, want := range map[string]bool{
		"gateway.discord.gg":                   true,
		"gateway-us-east1-b.discord.gg":        true,
		"GATEWAY.discord.gg":                   true,
		"discord.gg":                           false,
		"gateway.discord.gg.northwind.example": false,
		"x.gateway-us.discord.gg":              false,
		"remote-auth-gateway.discord.gg":       false,
	} {
		if IsGatewayHost(host) != want {
			t.Errorf("IsGatewayHost(%q) = %v", host, !want)
		}
	}
}

// The computer reads each gateway message, so the bridge asks for plain
// JSON: no zlib-stream.
func TestGatewayClientAsksForPlainMessages(t *testing.T) {
	link := &recorder{}
	client := NewGatewayClient(link)
	resp, err := client.Get("https://gateway-us-east1-b.discord.gg/?v=9&encoding=json&compress=zlib-stream")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if link.urls[0] != "https://gateway.discord.gg/?encoding=json&v=9" {
		t.Fatalf("gateway url: %s", link.urls[0])
	}
}

func TestGatewayClientRefusesWithNoGateway(t *testing.T) {
	client := NewGatewayClient(LinkTransport("", ""))
	if _, err := client.Get("https://gateway.discord.gg/?v=9"); err == nil {
		t.Fatal("a link with no gateway opened the gateway")
	} else if _, ok := linktransport.AsError(err); !ok {
		t.Fatalf("not a link refusal: %v", err)
	}
}

func TestDownloadClientUsesTheLinkOfTheContext(t *testing.T) {
	client := NewDownloadClient(time.Second)
	// No link on the context: refused, nothing leaves.
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://cdn.discordapp.com/attachments/1/2/a.png", nil)
	if _, err := client.Do(req); err == nil {
		t.Fatal("a download with no link left")
	} else if _, ok := linktransport.AsError(err); !ok {
		t.Fatalf("not a link refusal: %v", err)
	}
	link := &recorder{}
	ctx := WithLink(context.Background(), link)
	for _, raw := range []string{"https://cdn.discordapp.com/avatars/1/a.png", "https://media.discordapp.net/stickers/1.gif", "https://images-ext-1.discordapp.net/external/x/y.png"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	if strings.Join(link.hosts, ",") != "cdn.discordapp.com,media.discordapp.net,images-ext-1.discordapp.net" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
	if WithLink(context.Background(), nil).Value(linkKey{}) != nil {
		t.Fatal("a nil link went on the context")
	}
}

func TestLinkClientUsesTheLink(t *testing.T) {
	link := &recorder{}
	client := NewLinkClient(link, time.Second)
	resp, err := client.Get("https://discord.com/api/v9/users/@me/channels")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if len(link.hosts) != 1 || link.hosts[0] != "discord.com" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
}

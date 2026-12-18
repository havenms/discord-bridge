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
package connector

import (
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"

	"go.mau.fi/mautrix-discord/pkg/commsync"
	"go.mau.fi/mautrix-discord/pkg/discordid"
)

// snowflakeAt is a Discord id with the time at.
func snowflakeAt(at time.Time) string {
	return strconv.FormatInt((at.UnixMilli()-1420070400000)<<22, 10)
}

func TestChangedDMsListsDirectMessagesOnly(t *testing.T) {
	since := time.UnixMilli(1765800000000)
	before, after := since.Add(-time.Minute), since.Add(time.Minute)
	chans := []*discordgo.Channel{
		{ID: "1", Type: discordgo.ChannelTypeDM, LastMessageID: snowflakeAt(after)},
		{ID: "2", Type: discordgo.ChannelTypeGroupDM, LastMessageID: snowflakeAt(after)},
		{ID: "3", Type: discordgo.ChannelTypeDM, LastMessageID: snowflakeAt(before)},
		{ID: "4", Type: discordgo.ChannelTypeGuildText, LastMessageID: snowflakeAt(after)},
		{ID: "5", Type: discordgo.ChannelTypeDM},
		{ID: "1", Type: discordgo.ChannelTypeDM, LastMessageID: snowflakeAt(after)},
		nil,
	}
	got := changedDMs(chans, since)
	if len(got) != 2 || got[0].ID != "1" || got[1].ID != "2" {
		t.Fatalf("changed DMs: %+v", got)
	}
}

func TestCatchUpErrorMarksAnExpiredToken(t *testing.T) {
	expired := &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusUnauthorized}}
	if !errors.Is(catchUpError(expired), commsync.ErrSessionExpired) {
		t.Fatal("a 401 is not an expired session")
	}
	limited := &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusTooManyRequests}}
	if errors.Is(catchUpError(limited), commsync.ErrSessionExpired) {
		t.Fatal("a 429 is an expired session")
	}
	if catchUpError(nil) != nil {
		t.Fatal("nil is an error")
	}
}

func TestChatErrorMarksTheErrorsOfOneChat(t *testing.T) {
	coded := func(status, code int) error {
		return &discordgo.RESTError{
			Response: &http.Response{StatusCode: status},
			Message:  &discordgo.APIErrorMessage{Code: code},
		}
	}
	for _, code := range []int{
		discordgo.ErrCodeMissingPermissions,
		discordgo.ErrCodeMissingAccess,
		discordgo.ErrCodeUnknownChannel,
		errCodeMissingAgeGatedAccess,
	} {
		err := chatError(coded(http.StatusForbidden, code))
		if !errors.Is(err, commsync.ErrChat) || errors.Is(err, commsync.ErrSessionExpired) {
			t.Fatalf("code %d: got %v; want an error of one chat", code, err)
		}
	}
	// The upstream fetch wraps a REST error in a message status.
	wrapped := wrapRejection(coded(http.StatusForbidden, discordgo.ErrCodeMissingPermissions), "", "")
	if !errors.Is(chatError(wrapped), commsync.ErrChat) {
		t.Fatal("a wrapped Missing Permissions is not an error of one chat")
	}
	// An expired token, a rate limit, and a link error concern the login.
	if err := chatError(coded(http.StatusUnauthorized, 0)); !errors.Is(err, commsync.ErrSessionExpired) || errors.Is(err, commsync.ErrChat) {
		t.Fatalf("a 401: got %v", err)
	}
	if err := chatError(coded(http.StatusTooManyRequests, 0)); errors.Is(err, commsync.ErrChat) {
		t.Fatalf("a 429: got %v", err)
	}
	if chatError(nil) != nil {
		t.Fatal("no error became an error")
	}
}

func TestOnlyTheSignInWindowFlow(t *testing.T) {
	flows := (&DiscordConnector{}).GetLoginFlows()
	if len(flows) != 1 || flows[0].ID != LoginFlowIDBrowser {
		t.Fatalf("login flows: %+v", flows)
	}
	for _, id := range []string{LoginFlowIDRemoteAuth, LoginFlowIDToken, LoginFlowIDMachine} {
		if _, err := (&DiscordConnector{}).CreateLogin(t.Context(), nil, id); err == nil {
			t.Errorf("flow %s is on", id)
		}
	}
}

func TestNewSignInKeepsTheWatermark(t *testing.T) {
	existing := &discordid.UserLoginMetadata{Token: "old", LinkLogin: "link-old", CommSyncSyncedUntilMS: 2000}
	existing.CopyFrom(&discordid.UserLoginMetadata{Token: "new", LinkLogin: "link-new"})
	if existing.Token != "new" || existing.LinkLogin != "link-new" || existing.CommSyncSyncedUntilMS != 2000 {
		t.Fatalf("merged metadata: %+v", existing)
	}
}

func TestSessionGoesThroughTheLink(t *testing.T) {
	session, err := NewDiscordSession(t.Context(), commsync.LinkTransport("", ""), "MTE4.example.token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.User("@me"); err == nil {
		t.Fatal("a session with no link reached Discord")
	} else if _, ok := commsync.AsLinkError(err); !ok {
		t.Fatalf("not a link refusal: %v", err)
	}
	if err := session.Open(); err == nil {
		t.Fatal("a session with no link opened the gateway")
	}
}

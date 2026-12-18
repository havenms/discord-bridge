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

// The CommSync hooks of the Discord connector. pkg/commsync holds the shared
// code; this file adapts it to discordgo.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-discord/pkg/commsync"
	"go.mau.fi/mautrix-discord/pkg/discordid"
)

// DCLinkUnavailable is the bridge state error of a connect that the link
// could not carry: the computer of the person is offline.
const DCLinkUnavailable status.BridgeStateErrorCode = "commsync-link-unavailable"

func init() {
	status.BridgeStateHumanErrors.Update(status.BridgeStateErrorMap{
		DCLinkUnavailable: "The computer that connects this account to Discord is offline",
	})
}

// commsyncState is the CommSync part of a DiscordClient.
type commsyncState struct {
	link     *commsync.Link
	incoming *commsync.Incoming
}

// linkOf makes the link of a loaded login. Every request of the login goes
// through it.
func (d *DiscordConnector) linkOf(meta *discordid.UserLoginMetadata) *commsync.Link {
	return commsync.NewLink(d.Config.LinkGatewayURL, meta.LinkLogin)
}

// initCommSync makes the catch-up of a loaded login.
func (d *DiscordClient) initCommSync(link *commsync.Link) {
	d.commsync.link = link
	d.commsync.incoming = commsync.NewIncoming(discordCatchUp{d}, d.UserLogin.Log)
}

// CommSyncLink is the link of the login.
func (d *DiscordClient) CommSyncLink() http.RoundTripper {
	if d == nil || d.commsync.link == nil {
		return nil
	}
	return d.commsync.link.Transport
}

// startCommSync starts the catch-up and the watch of the online edges. An
// online edge wakes a connect retry that waits, and asks for a pass.
func (d *DiscordClient) startCommSync() {
	if d.commsync.incoming == nil {
		return
	}
	ctx := d.connector.Bridge.BackgroundCtx
	d.commsync.incoming.Start(ctx)
	d.commsync.link.Watch(ctx, func() { d.commsync.incoming.Trigger(commsync.ReasonOnline) })
}

// stopCommSync ends the catch-up and the watch. Stop sets the stop flag
// first.
func (d *DiscordClient) stopCommSync() {
	if d.commsync.incoming != nil {
		d.commsync.incoming.Stop()
	}
	if d.commsync.link != nil {
		d.commsync.link.Stop()
	}
}

// linkWake gives a value after an online edge of the computer.
func (d *DiscordClient) linkWake() <-chan struct{} {
	return d.commsync.link.Wake()
}

// noteSocketUp records a READY or a RESUMED of the gateway. Each one is a
// (re)connect of Discord's own stream, so it asks for a pass.
func (d *DiscordClient) noteSocketUp() {
	if d.commsync.incoming != nil {
		d.commsync.incoming.StreamUp()
	}
}

// noteSocketDown records that the gateway socket is down.
func (d *DiscordClient) noteSocketDown() {
	if d.commsync.incoming != nil {
		d.commsync.incoming.StreamDown()
	}
}

// handleLinkConnectError reports a connect that the link could not carry.
// It is never a sign-out: Discord did not answer. True when err is a link
// error.
func (d *DiscordClient) handleLinkConnectError(err error) bool {
	if commsync.LinkUnavailable(err) == nil {
		return false
	}
	d.UserLogin.BridgeState.Send(status.BridgeState{
		StateEvent: status.StateTransientDisconnect,
		Error:      DCLinkUnavailable,
	})
	return true
}

// fillCommSyncState adds the incoming health to a connected state.
func (d *DiscordClient) fillCommSyncState(state status.BridgeState) status.BridgeState {
	if state.StateEvent != status.StateConnected || d.commsync.incoming == nil {
		return state
	}
	if info := d.commsync.incoming.Info(); info != nil {
		if state.Info == nil {
			state.Info = map[string]any{}
		}
		for key, value := range info {
			state.Info[key] = value
		}
	}
	return state
}

// HandleMatrixMessage sends a message, and gives a link error its CommSync
// send status.
func (d *DiscordClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	resp, err := d.handleMatrixMessage(ctx, msg)
	return resp, commsync.WrapSendError(err)
}

// saveLogin changes the login and saves it under loginMetaLock. The
// catch-up goroutine and the gateway handlers both change the login
// metadata, and Save marshals all of it, so every change and every Save
// takes the same lock. change reports whether it changed anything; nothing
// changed means no Save.
func (d *DiscordClient) saveLogin(ctx context.Context, change func() bool) error {
	d.loginMetaLock.Lock()
	defer d.loginMetaLock.Unlock()
	if !change() {
		return nil
	}
	return d.UserLogin.Save(ctx)
}

// discordCatchUp is the catch-up source of a Discord login.
type discordCatchUp struct{ d *DiscordClient }

var _ commsync.Source = discordCatchUp{}

func (c discordCatchUp) Ready() bool {
	return c.d.Session != nil && c.d.IsLoggedIn()
}

func (c discordCatchUp) Watermark() time.Time {
	c.d.loginMetaLock.Lock()
	ms := c.d.userLoginMetadata().CommSyncSyncedUntilMS
	c.d.loginMetaLock.Unlock()
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func (c discordCatchUp) SaveWatermark(ctx context.Context, at time.Time) error {
	return c.d.saveLogin(ctx, func() bool {
		c.d.userLoginMetadata().CommSyncSyncedUntilMS = at.UnixMilli()
		return true
	})
}

func (c discordCatchUp) SessionExpired(ctx context.Context, err error) {
	zerolog.Ctx(ctx).Warn().Err(err).Msg("The catch-up found an expired Discord session")
	c.d.tokenInvalidated(ctx, "during the CommSync catch-up")
}

func (c discordCatchUp) HealthChanged(ctx context.Context) {
	c.d.sendCurrentState(ctx)
}

// catchUpError marks the errors that mean an expired session: Discord
// answers 401 to a token that it no longer takes.
func catchUpError(err error) error {
	if err == nil {
		return nil
	}
	var restErr *discordgo.RESTError
	if errors.As(err, &restErr) && restErr.Response != nil && restErr.Response.StatusCode == http.StatusUnauthorized {
		return errors.Join(commsync.ErrSessionExpired, err)
	}
	return err
}

// chatErrorCodes are the Discord answers that concern one conversation
// only: Discord deleted it, or the person can no longer read it. The
// upstream history fetch turns some of them into an empty page already.
var chatErrorCodes = map[int]bool{
	discordgo.ErrCodeUnknownChannel:                                   true,
	discordgo.ErrCodeMissingAccess:                                    true,
	discordgo.ErrCodeMissingPermissions:                               true,
	errCodeMissingAgeGatedAccess:                                      true,
	discordgo.ErrCodeCannotReplyWithoutPermissionToReadMessageHistory: true,
}

// chatError is catchUpError for a request about one chat. A Discord answer
// that concerns that chat only is marked commsync.ErrChat, so one chat that
// keeps failing never stops the catch-up of the others.
func chatError(err error) error {
	if err == nil {
		return nil
	}
	var restErr *discordgo.RESTError
	if errors.As(err, &restErr) && restErr.Message != nil && chatErrorCodes[restErr.Message.Code] {
		return fmt.Errorf("%w: %w", commsync.ErrChat, err)
	}
	return catchUpError(err)
}

// changedDMs is every DM and group DM of chans whose newest message is at
// or after since. Server channels are never listed: CommSync bridges direct
// messages only.
func changedDMs(chans []*discordgo.Channel, since time.Time) []*discordgo.Channel {
	var out []*discordgo.Channel
	seen := map[string]bool{}
	for _, ch := range chans {
		if ch == nil || ch.ID == "" || seen[ch.ID] || ch.LastMessageID == "" {
			continue
		}
		if ch.Type != discordgo.ChannelTypeDM && ch.Type != discordgo.ChannelTypeGroupDM {
			continue
		}
		latest, err := discordgo.SnowflakeTimestamp(ch.LastMessageID)
		if err != nil || latest.Before(since) {
			continue
		}
		seen[ch.ID] = true
		out = append(out, ch)
	}
	return out
}

// ChangedChats lists every DM and group DM with activity since the
// watermark. It reads the DM list from Discord (GET /users/@me/channels),
// not from the gateway state, because the state can be older than the gap.
// It makes sure that each one has a room.
func (c discordCatchUp) ChangedChats(ctx context.Context, since time.Time) ([]commsync.Chat, error) {
	d := c.d
	chans, err := d.Session.UserChannels()
	if err != nil {
		return nil, catchUpError(err)
	}
	var chats []commsync.Chat
	for _, ch := range changedDMs(chans, since) {
		key := d.portalKeyForChannel(ch)
		portal, err := d.connector.Bridge.GetExistingPortalByKey(ctx, key)
		if err != nil {
			return nil, err
		}
		if portal == nil || portal.MXID == "" {
			// The resync makes the room, as the initial sync does.
			d.queueChannelResync(ctx, ch)
		}
		latest, _ := discordgo.SnowflakeTimestamp(ch.LastMessageID)
		chats = append(chats, commsync.Chat{Key: key, LastActivity: latest, Data: ch.ID})
	}
	return commsync.WaitForRooms(ctx, d.connector.Bridge, chats, commsync.RoomWait)
}

// catchUpPageSize is how many messages one page reads (the Discord maximum).
const catchUpPageSize = 100

// MessagesBefore reads one page of a DM, newest first, through the upstream
// history fetch. An empty cursor is the newest page. A chat with no room
// fails with commsync.ErrNoRoom, so the pass keeps it for the next run and
// the watermark does not pass its messages.
func (c discordCatchUp) MessagesBefore(ctx context.Context, chat commsync.Chat, cursor string) (commsync.Page, error) {
	d := c.d
	portal, err := d.connector.Bridge.GetExistingPortalByKey(ctx, chat.Key)
	if err != nil {
		return commsync.Page{}, err
	}
	if portal == nil || portal.MXID == "" {
		return commsync.Page{}, commsync.ErrNoRoom
	}
	resp, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{
		Portal: portal,
		Cursor: networkid.PaginationCursor(cursor),
		Count:  catchUpPageSize,
	})
	if err != nil || resp == nil {
		return commsync.Page{}, chatError(err)
	}
	page := commsync.Page{HasMore: resp.HasMore, Next: string(resp.Cursor)}
	for i := len(resp.Messages) - 1; i >= 0; i-- {
		if bm := resp.Messages[i]; bm != nil {
			page.Messages = append(page.Messages, commsync.Message{ID: bm.ID, Timestamp: bm.Timestamp, Data: bm})
		}
	}
	return page, nil
}

func (c discordCatchUp) Has(ctx context.Context, chat commsync.Chat, id networkid.MessageID) (bool, error) {
	return commsync.HasMessage(ctx, c.d.connector.Bridge, chat.Key, id)
}

func (c discordCatchUp) Queue(_ context.Context, chat commsync.Chat, msgs []commsync.Message, history func(commsync.Message) bool) error {
	converted := make([]*bridgev2.BackfillMessage, 0, len(msgs))
	for _, msg := range msgs {
		if bm, ok := msg.Data.(*bridgev2.BackfillMessage); ok {
			converted = append(converted, bm)
		}
	}
	return commsync.QueueBackfilled(c.d.UserLogin, chat.Key, converted, func(at time.Time) bool {
		return history(commsync.Message{Timestamp: at})
	})
}

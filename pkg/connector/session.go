// mautrix-discord - A Matrix-Discord puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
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
	"context"
	"fmt"
	"strings"

	"net/http"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-discord/pkg/commsync"
)

// NewDiscordSession makes the session of a login. CommSync: every request
// of the session, the gateway included, goes through link (pkg/commsync).
// The program on the person's computer makes the TLS connection, so the
// uTLS client of upstream (pkg/discordtransport) is not used.
func NewDiscordSession(ctx context.Context, link http.RoundTripper, token string) (*discordgo.Session, error) {
	log := zerolog.Ctx(ctx)

	session, err := discordgo.New(token)
	if err != nil {
		return nil, fmt.Errorf("couldn't create discord session: %w", err)
	}

	session.Client = commsync.NewLinkClient(link, 20*time.Second)
	session.GatewayHTTPClient = commsync.NewGatewayClient(link)
	// The token is CommSync Link's marker; the computer puts the real token
	// into each request and message. It reads every gateway message, so no
	// message may be compressed (commsync.NewGatewayClient).
	session.Compress = false
	session.Identify.Compress = false

	// Don't bother tracking things we don't care/support right now. Presences
	// are especially expensive to track as they occur extremely frequently.
	session.State.TrackPresences = false
	session.State.TrackVoice = false

	// Set up logging.
	session.LogLevel = discordgo.LogInformational
	session.Logger = func(msgL, caller int, format string, a ...any) {
		// FIXME(skip): Hook up zerolog properly.
		log.Debug().Str("component", "discordgo").Msgf(strings.TrimSpace(format), a...) // zerolog-allow-msgf
	}

	return session, nil
}

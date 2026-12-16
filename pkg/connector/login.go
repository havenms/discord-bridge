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

	"maunium.net/go/mautrix/bridgev2"
)

const LoginStepIDComplete = "fi.mau.discord.login.complete"

func (d *DiscordConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{
		{
			ID:          LoginFlowIDBrowser,
			Name:        msgFlowBrowserName.Message(),
			Description: msgFlowBrowserDescription.Message(),
		},
		// CommSync: the sign-in window on the person's computer is the only
		// flow. The QR flow, the token paste, and the email and password
		// flow would call Discord from the bridge host, so they are off.
	}
}

func (d *DiscordConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	login := DiscordGenericLogin{
		connector: d,
		User:      user,
	}

	switch flowID {
	case LoginFlowIDBrowser:
		return &DiscordBrowserLogin{DiscordGenericLogin: &login}, nil
	default:
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
}

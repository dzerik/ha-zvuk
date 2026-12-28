"""Configure Zvuk from the Home Assistant UI."""

from __future__ import annotations

from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigEntry, ConfigFlow, ConfigFlowResult, OptionsFlow
from homeassistant.core import Context, callback
from homeassistant.helpers import selector
from zvuk_client import DeviceLimitExceeded, PersonalAuthError

from .access import current_user, target
from .const import DOMAIN
from .music_account import AccountError, get_accounts
from .runtime import runtime


class ZvukConfigFlow(ConfigFlow, domain=DOMAIN):
    """Set up a single installation of Zvuk."""

    VERSION = 1

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Ask for confirmation without collecting music account credentials."""
        if self._async_current_entries():
            return self.async_abort(reason="already_configured")
        if user_input is None:
            return self.async_show_form(step_id="user", data_schema=vol.Schema({}))
        return self.async_create_entry(title="Zvuk", data={})

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlow:
        """Open account controls without storing any credentials in entry options."""
        return ProfileOptions()


class ProfileOptions(OptionsFlow):
    """Require the same logged-in human at every step of the profile flow."""

    _owner: str | None = None
    _revision: str = ""

    async def async_step_init(self, user_input=None):
        """Show only actions that apply to the current HA user's profile."""
        user = current_user()
        if not user:
            return self.async_abort(reason="unauthorized")
        self._owner = user.id
        try:
            status = await get_accounts(self.hass).public_status(self._owner)
        except AccountError:
            return self.async_abort(reason="not_loaded")
        self._revision = status["revision"]
        actions = ["qr", "connect"]
        if status["can_import"]:
            actions.append("import_sboom")
        if status["connected"]:
            if user.is_admin:
                actions.append("automation")
            actions.append("disconnect")
        return self.async_show_menu(step_id="init", menu_options=actions)

    _qr: dict[str, Any] | None = None

    async def async_step_qr(self, user_input=None):
        """Show the owner a one-time link in the standard options flow."""
        user = current_user()
        if not user or user.id != self._owner:
            return self.async_abort(reason="unauthorized")
        login = runtime(self.hass).login
        errors = {}
        try:
            if self._qr is None:
                self._qr = await login.request(
                    user.id, {"action": "start", "revision": self._revision}
                )
            elif user_input is not None:
                status = await login.request(
                    user.id,
                    {"action": "poll", "session": self._qr["session"], "revision": self._revision},
                )
                if status.get("connected"):
                    self._qr = None
                    return self.async_create_entry(title="", data={})
                errors["base"] = "login_pending"
        except Exception:
            self._qr = None
            return self.async_abort(reason="login_failed")
        return self.async_show_form(
            step_id="qr",
            data_schema=vol.Schema({}),
            description_placeholders={"url": self._qr["url"]},
            errors=errors,
        )

    async def async_step_connect(self, user_input=None):
        """Collect the Zvuk token only for the authenticated POST to this flow."""
        return await self._form(
            "connect",
            user_input,
            {
                vol.Required("token"): selector.TextSelector(
                    selector.TextSelectorConfig(type=selector.TextSelectorType.PASSWORD)
                ),
            },
        )

    async def async_step_import_sboom(self, user_input=None):
        """Explicitly import only a profile belonging to this HA user's identifier."""
        return await self._form("import_sboom", user_input, {})

    async def async_step_disconnect(self, user_input=None):
        """Confirm profile removal and revoke active playback tickets."""
        return await self._form("disconnect", user_input, {})

    async def async_step_automation(self, user_input=None):
        """Grant or revoke this administrator's opt-in userless automation output."""
        user = current_user()
        if not user or user.id != self._owner or not user.is_admin:
            return self.async_abort(reason="unauthorized")
        try:
            player = await get_accounts(self.hass).automation_player(user.id)
        except AccountError:
            return self.async_abort(reason="not_loaded")
        return await self._form(
            "automation",
            user_input,
            {
                vol.Optional(
                    "player", description={"suggested_value": player} if player else {}
                ): selector.EntitySelector(selector.EntitySelectorConfig(domain="media_player")),
            },
        )

    async def _form(self, action, user_input, schema):
        user = current_user()
        if not user or user.id != self._owner:
            return self.async_abort(reason="unauthorized")
        errors = {}
        if user_input is not None:
            try:
                accounts = get_accounts(self.hass)
                if action == "connect":
                    await accounts.connect(user.id, user_input["token"], self._revision)
                elif action == "import_sboom":
                    await accounts.import_sboom(user.id, self._revision)
                elif action == "disconnect":
                    await accounts.request(
                        user.id, {"action": "disconnect", "revision": self._revision}
                    )
                elif action == "automation":
                    destination = None
                    if player := user_input.get("player"):
                        destination = await target(self.hass, Context(user_id=user.id), player)
                        if destination.native and not callable(
                            self.hass.data.get("sboom_ha.play_personal")
                        ):
                            raise AccountError("invalid_player")
                    await accounts.authorize(user.id, self._revision, destination)
            except DeviceLimitExceeded:
                errors["base"] = "device_limit"
            except PersonalAuthError:
                errors["base"] = "invalid_token"
            except AccountError as error:
                errors["base"] = (
                    str(error)
                    if str(error)
                    in (
                        "invalid_token",
                        "not_connected",
                        "account_changed",
                        "entry_in_use",
                        "invalid_player",
                    )
                    else "cannot_connect"
                )
            except Exception:
                errors["base"] = "cannot_connect"
            else:
                return self.async_create_entry(title="", data={})
        return self.async_show_form(
            step_id=action,
            data_schema=vol.Schema(schema),
            description_placeholders=(
                {"profile_url": "https://zvuk.com/api/tiny/profile"}
                if action == "connect"
                else None
            ),
            errors=errors,
        )

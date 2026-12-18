"""Translate public SDK conditions to allowlisted HA exception keys."""

from python_zvuk import ZvukError

_ACTIONABLE = frozenset(
    {
        "invalid_wave",
        "invalid_prompt",
        "invalid_section",
        "atlas_unavailable",
        "confirmation_required",
        "invalid_catalogue_page",
        "invalid_search",
        "device_limit",
        "section_unavailable",
        "track_unavailable",
        "playlist_changed",
        "playlist_not_found",
        "playlist_not_owned",
        "playlist_deleted",
        "invalid_title",
        "playlist_too_large",
        "no_tracks",
    }
)


def sdk_error_key(error: ZvukError) -> str:
    """Never include parameters, network messages or unrecognized codes in the UI."""
    if error.code in _ACTIONABLE:
        return error.code
    return {
        "token_expired": "expired",
        "auth_required": "not_connected",
        "connection_failed": "cannot_connect",
        "session_failed": "cannot_connect",
    }.get(error.code, "zvuk_error")

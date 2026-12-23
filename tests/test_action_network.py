"""Tests for the Action Network connector."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
import requests

from ccef_connections.connectors.action_network import (
    ACTION_NETWORK_API_BASE,
    ActionNetworkConnector,
)
from ccef_connections.exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)


# -- helpers ----------------------------------------------------------------

FAKE_API_KEY = "fake-an-api-key-12345"


def _make_response(
    status_code=200, json_data=None, text="", headers=None, content=b"{}"
):
    """Create a mock requests.Response.

    `content` defaults to a non-empty body; pass ``content=b""`` to model the
    empty 200 that AN's /send and /schedule helpers actually return.
    """
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.text = text
    resp.headers = headers or {}
    resp.content = content
    resp.json.return_value = json_data or {}
    return resp


def _page(resource_key, items, next_href=None):
    """Build a HAL+JSON page body."""
    data = {"_embedded": {resource_key: items}, "_links": {}}
    if next_href:
        data["_links"]["next"] = {"href": next_href}
    return data


# -- fixtures ---------------------------------------------------------------


@pytest.fixture
def connector():
    """Create an ActionNetworkConnector with mocked credentials."""
    with patch.object(
        ActionNetworkConnector, "_credential_manager", create=True
    ) as mock_cm:
        mock_cm.get_action_network_key.return_value = FAKE_API_KEY
        c = ActionNetworkConnector()
        c._credential_manager = mock_cm
        yield c


@pytest.fixture
def connected(connector):
    """Return a connector that is already connected."""
    connector._api_key = FAKE_API_KEY
    connector._is_connected = True
    return connector


# ==========================================================================
# Initialization
# ==========================================================================


class TestInit:
    def test_initial_state(self):
        c = ActionNetworkConnector()
        assert c._api_key is None
        assert not c.is_connected()

    def test_repr_disconnected(self):
        c = ActionNetworkConnector()
        assert repr(c) == "<ActionNetworkConnector status=disconnected>"

    def test_repr_connected(self, connected):
        assert repr(connected) == "<ActionNetworkConnector status=connected>"


# ==========================================================================
# Connect / Disconnect
# ==========================================================================


class TestConnect:
    def test_connect_success(self, connector):
        connector.connect()
        assert connector.is_connected()
        assert connector._api_key == FAKE_API_KEY

    def test_connect_missing_credentials(self):
        """CredentialError is re-raised as-is, not wrapped in ConnectionError."""
        c = ActionNetworkConnector()
        c._credential_manager.get_action_network_key = MagicMock(
            side_effect=CredentialError("missing")
        )
        with pytest.raises(CredentialError, match="missing"):
            c.connect()

    def test_connect_still_wraps_unexpected_failures(self):
        c = ActionNetworkConnector()
        c._credential_manager.get_action_network_key = MagicMock(
            side_effect=RuntimeError("something odd")
        )
        with pytest.raises(ConnectionError, match="Failed to connect to Action Network"):
            c.connect()

    def test_connect_uses_named_credential(self):
        """A second group's key is chosen by credential name."""
        c = ActionNetworkConnector(credential_name="ACTION_NETWORK_C3_API_KEY")
        c._credential_manager.get_action_network_key = MagicMock(return_value="c3-key")
        c.connect()
        c._credential_manager.get_action_network_key.assert_called_once_with("ACTION_NETWORK_C3_API_KEY")
        assert c._api_key == "c3-key"

    def test_disconnect(self, connected):
        connected.disconnect()
        assert not connected.is_connected()
        assert connected._api_key is None


# ==========================================================================
# Health Check
# ==========================================================================


class TestHealthCheck:
    def test_not_connected(self, connector):
        assert connector.health_check() is False

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_success(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"motd": "Welcome"})
        assert connected.health_check() is True

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_failure(self, mock_req, connected):
        mock_req.side_effect = requests.ConnectionError("down")
        assert connected.health_check() is False


# ==========================================================================
# _request – HTTP layer
# ==========================================================================


class TestRequest:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_success(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"ok": True})
        result = connected._request("GET", "/people")
        assert result == {"ok": True}
        mock_req.assert_called_once_with(
            "GET",
            f"{ACTION_NETWORK_API_BASE}/people",
            headers={
                "OSDI-API-Token": FAKE_API_KEY,
                # application/json, not hal+json — Cloudflare blocks hal+json
                # PUTs (see 5ad7e1d)
                "Content-Type": "application/json",
            },
            params=None,
            json=None,
            timeout=30,
        )

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_post_with_body(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "abc"})
        body = {"name": "Test"}
        result = connected._request("POST", "/tags", json_body=body)
        assert result == {"id": "abc"}
        call_kwargs = mock_req.call_args
        assert call_kwargs.kwargs["json"] == body

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_empty_200_returns_none(self, mock_req, connected):
        """AN's helper endpoints answer success with an empty 200, not a 204.
        Decoding that body would raise a vendor JSONDecodeError outside the
        documented contract — and a caller retrying it would double-send."""
        mock_req.return_value = _make_response(200, content=b"")
        assert connected._request("POST", "/messages/m1/send") is None

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_non_json_200_raises_connection_error(self, mock_req, connected):
        """A 200 carrying a proxy error page stays inside our exception
        contract rather than surfacing requests' JSONDecodeError."""
        resp = _make_response(200, text="<html>gateway</html>")
        resp.json.side_effect = ValueError("no json")
        mock_req.return_value = resp
        with pytest.raises(ConnectionError, match="non-JSON"):
            connected._request("GET", "/people")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_empty_error_response_still_raises(self, mock_req, connected):
        """An empty body on a 5xx must not be mistaken for an empty success."""
        mock_req.return_value = _make_response(500, content=b"", text="")
        with pytest.raises(ConnectionError, match="500"):
            connected._request("GET", "/people")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_401_raises_auth_error(self, mock_req, connected):
        mock_req.return_value = _make_response(401, text="Unauthorized")
        with pytest.raises(AuthenticationError, match="401"):
            connected._request("GET", "/people")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_429_raises_rate_limit_error(self, mock_req, connected):
        mock_req.return_value = _make_response(
            429, text="Too Many Requests", headers={"Retry-After": "2"}
        )
        with pytest.raises(RateLimitError, match="rate limit"):
            connected._request("GET", "/people")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_404_raises_connection_error(self, mock_req, connected):
        mock_req.return_value = _make_response(404, text="Not Found")
        with pytest.raises(ConnectionError, match="404"):
            connected._request("GET", "/people/nope")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_500_raises_connection_error(self, mock_req, connected):
        mock_req.return_value = _make_response(500, text="Internal Server Error")
        with pytest.raises(ConnectionError, match="500"):
            connected._request("GET", "/people")

    @patch("ccef_connections.connectors.action_network.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_502_on_put_is_retried(self, mock_req, mock_sleep, connected):
        mock_req.side_effect = [
            _make_response(502, text="Bad gateway"),
            _make_response(200, {"id": "p1"}),
        ]
        result = connected._request("PUT", "/people/p1", json_body={"x": 1})
        assert result == {"id": "p1"}
        assert mock_req.call_count == 2
        mock_sleep.assert_called_once_with(2.0)

    @pytest.mark.parametrize("status", [502, 503, 504])
    @pytest.mark.parametrize("method", ["GET", "PUT", "DELETE"])
    @patch("ccef_connections.connectors.action_network.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_gateway_errors_retried_on_replay_safe_methods(
        self, mock_req, mock_sleep, connected, method, status
    ):
        mock_req.side_effect = [
            _make_response(status, text="gateway"),
            _make_response(200, {"ok": True}),
        ]
        assert connected._request(method, "/people/p1") == {"ok": True}
        assert mock_req.call_count == 2

    @patch("ccef_connections.connectors.action_network.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_persistent_502_raises_after_three_attempts(
        self, mock_req, mock_sleep, connected
    ):
        mock_req.return_value = _make_response(502, text="Bad gateway")
        with pytest.raises(ConnectionError, match="502"):
            connected._request("PUT", "/people/p1", json_body={"x": 1})
        assert mock_req.call_count == 3
        assert [c.args[0] for c in mock_sleep.call_args_list] == [2.0, 5.0]

    @patch("ccef_connections.connectors.action_network.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_502_on_post_is_not_retried(self, mock_req, mock_sleep, connected):
        # A POST (create_person, add_tagging, send...) may have been applied
        # before the gateway gave up; replaying it could duplicate the effect.
        mock_req.return_value = _make_response(502, text="Bad gateway")
        with pytest.raises(ConnectionError, match="502"):
            connected._request("POST", "/people", json_body={"x": 1})
        assert mock_req.call_count == 1
        mock_sleep.assert_not_called()

    @patch("ccef_connections.connectors.action_network.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_500_on_put_is_not_retried(self, mock_req, mock_sleep, connected):
        mock_req.return_value = _make_response(500, text="Internal Server Error")
        with pytest.raises(ConnectionError, match="500"):
            connected._request("PUT", "/people/p1", json_body={"x": 1})
        assert mock_req.call_count == 1
        mock_sleep.assert_not_called()

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_204_returns_none(self, mock_req, connected):
        mock_req.return_value = _make_response(204)
        result = connected._request("DELETE", "/tags/x/taggings/y")
        assert result is None

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_network_error(self, mock_req, connected):
        mock_req.side_effect = requests.ConnectionError("DNS failure")
        with pytest.raises(ConnectionError, match="request failed"):
            connected._request("GET", "/people")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_auto_connect_when_not_connected(self, mock_req, connector):
        mock_req.return_value = _make_response(200, {"ok": True})
        result = connector._request("GET", "/people")
        assert result == {"ok": True}
        assert connector.is_connected()


# ==========================================================================
# _paginate
# ==========================================================================


class TestPaginate:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_single_page(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:people", [{"id": "1"}, {"id": "2"}])
        )
        result = connected._paginate("/people", "osdi:people")
        assert len(result) == 2

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_multi_page(self, mock_req, connected):
        page1 = _page(
            "osdi:people",
            [{"id": "1"}],
            next_href=f"{ACTION_NETWORK_API_BASE}/people?page=2",
        )
        page2 = _page("osdi:people", [{"id": "2"}])
        mock_req.side_effect = [
            _make_response(200, page1),
            _make_response(200, page2),
        ]
        result = connected._paginate("/people", "osdi:people")
        assert len(result) == 2
        assert result[0]["id"] == "1"
        assert result[1]["id"] == "2"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_empty_page(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"_embedded": {}, "_links": {}})
        result = connected._paginate("/people", "osdi:people")
        assert result == []

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_none_response(self, mock_req, connected):
        mock_req.return_value = _make_response(204)
        result = connected._paginate("/people", "osdi:people")
        assert result == []


# ==========================================================================
# People
# ==========================================================================


class TestPeople:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_people(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:people", [{"given_name": "Jane"}])
        )
        result = connected.list_people()
        assert len(result) == 1
        assert result[0]["given_name"] == "Jane"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_people_with_filters(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:people", [])
        )
        connected.list_people(filter="email_address eq 'a@b.com'")
        call_kwargs = mock_req.call_args
        assert call_kwargs.kwargs["params"] == {
            "filter": "email_address eq 'a@b.com'"
        }

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_person(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, {"given_name": "Jane", "family_name": "Doe"}
        )
        result = connected.get_person("abc-123")
        assert result["given_name"] == "Jane"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_person_basic(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"identifiers": ["an:1"]})
        result = connected.create_person(email="a@b.com")
        assert result["identifiers"] == ["an:1"]
        body = mock_req.call_args.kwargs["json"]
        assert body["person"]["email_addresses"] == [{"address": "a@b.com"}]
        assert "add_tags" not in body

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_person_with_name_and_tags(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"identifiers": ["an:2"]})
        connected.create_person(
            email="jane@example.com",
            given_name="Jane",
            family_name="Doe",
            tags=["volunteer", "2024"],
        )
        body = mock_req.call_args.kwargs["json"]
        assert body["person"]["given_name"] == "Jane"
        assert body["person"]["family_name"] == "Doe"
        assert body["add_tags"] == ["volunteer", "2024"]

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_person_with_kwargs(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {})
        connected.create_person(
            email="a@b.com",
            postal_addresses=[{"postal_code": "20001"}],
        )
        body = mock_req.call_args.kwargs["json"]
        assert body["person"]["postal_addresses"] == [{"postal_code": "20001"}]

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_person(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"given_name": "Janet"})
        result = connected.update_person("abc-123", {"given_name": "Janet"})
        assert result["given_name"] == "Janet"
        assert mock_req.call_args.args[0] == "PUT"


# ==========================================================================
# Unsubscribe
# ==========================================================================


class TestUnsubscribe:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_unsubscribe_person_by_id(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200,
            {
                "email_addresses": [
                    {"address": "a@b.com", "status": "unsubscribed"}
                ],
            },
        )
        result = connected.unsubscribe_person("abc-123")
        assert result["email_addresses"][0]["status"] == "unsubscribed"
        assert mock_req.call_args.args[0] == "PUT"
        body = mock_req.call_args.kwargs["json"]
        assert body == {"email_addresses": [{"status": "unsubscribed"}]}

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_unsubscribe_person_by_id_sends_correct_url(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {})
        connected.unsubscribe_person("d91b4b2e-ae0e-4cd3-9ed7-deadbeef")
        url = mock_req.call_args.args[1]
        assert url.endswith("/people/d91b4b2e-ae0e-4cd3-9ed7-deadbeef")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_unsubscribe_person_by_email(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200,
            {
                "email_addresses": [
                    {"address": "unsub@example.com", "status": "unsubscribed"}
                ],
            },
        )
        result = connected.unsubscribe_person_by_email("unsub@example.com")
        assert result["email_addresses"][0]["status"] == "unsubscribed"
        assert mock_req.call_args.args[0] == "POST"
        body = mock_req.call_args.kwargs["json"]
        assert body == {
            "person": {
                "email_addresses": [
                    {"address": "unsub@example.com", "status": "unsubscribed"}
                ],
            },
        }

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_unsubscribe_person_by_email_uses_signup_helper(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {})
        connected.unsubscribe_person_by_email("test@example.com")
        url = mock_req.call_args.args[1]
        assert url.endswith("/people")
        assert mock_req.call_args.args[0] == "POST"


# ==========================================================================
# Phone / SMS ops
# ==========================================================================


class TestPhoneOps:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_find_people_by_phone_builds_exact_filter(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:people", [{"given_name": "Jane"}])
        )
        result = connected.find_people_by_phone("13125550123")
        assert len(result) == 1
        params = mock_req.call_args.kwargs["params"]
        assert params == {"filter": "phone_number eq '13125550123'"}

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_find_people_by_phone_no_match(self, mock_req, connected):
        mock_req.return_value = _make_response(200, _page("osdi:people", []))
        assert connected.find_people_by_phone("19995550000") == []

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_person_phone(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200,
            {
                "phone_numbers": [
                    {
                        "primary": True,
                        "number": "13125550123",
                        "status": "subscribed",
                        "number_type": "Mobile",
                    }
                ],
            },
        )
        phone = connected.get_person_phone("abc-123")
        assert phone["number"] == "13125550123"
        assert phone["status"] == "subscribed"
        assert mock_req.call_args.args[1].endswith("/people/abc-123")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_person_phone_none_when_missing(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"phone_numbers": []})
        assert connected.get_person_phone("abc-123") is None

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_set_person_phone_status_is_status_only(self, mock_req, connected):
        """The PUT body must never carry a number — a number in a phone PUT
        REPLACES the person's phone (live-verified 2026-06-10)."""
        mock_req.return_value = _make_response(
            200, {"phone_numbers": [{"status": "unsubscribed"}]}
        )
        result = connected.set_person_phone_status("abc-123", "unsubscribed")
        assert result["phone_numbers"][0]["status"] == "unsubscribed"
        assert mock_req.call_args.args[0] == "PUT"
        assert mock_req.call_args.args[1].endswith("/people/abc-123")
        body = mock_req.call_args.kwargs["json"]
        assert body == {"phone_numbers": [{"status": "unsubscribed"}]}
        assert "number" not in body["phone_numbers"][0]

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_set_person_phone_status_resubscribe(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, {"phone_numbers": [{"status": "subscribed"}]}
        )
        result = connected.set_person_phone_status("abc-123", "subscribed")
        assert result["phone_numbers"][0]["status"] == "subscribed"


# ==========================================================================
# Tags
# ==========================================================================


class TestTags:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_tags(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:tags", [{"name": "volunteer"}])
        )
        result = connected.list_tags()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_tag(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"name": "volunteer"})
        result = connected.get_tag("tag-1")
        assert result["name"] == "volunteer"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_tag(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"name": "new-tag"})
        result = connected.create_tag("new-tag")
        assert result["name"] == "new-tag"
        body = mock_req.call_args.kwargs["json"]
        assert body == {"name": "new-tag"}


# ==========================================================================
# Taggings
# ==========================================================================


class TestTaggings:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_taggings(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:taggings", [{"id": "t1"}])
        )
        result = connected.list_taggings("tag-1")
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_add_tagging_single(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "tagging-1"})
        result = connected.add_tagging(
            "tag-1",
            ["https://actionnetwork.org/api/v2/people/abc-123"],
        )
        assert result["id"] == "tagging-1"
        body = mock_req.call_args.kwargs["json"]
        assert body["_links"]["osdi:person"]["href"] == (
            "https://actionnetwork.org/api/v2/people/abc-123"
        )

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_add_tagging_multiple(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {})
        connected.add_tagging(
            "tag-1",
            [
                "https://actionnetwork.org/api/v2/people/abc",
                "https://actionnetwork.org/api/v2/people/def",
            ],
        )
        body = mock_req.call_args.kwargs["json"]
        assert isinstance(body["_links"]["osdi:person"], list)
        assert len(body["_links"]["osdi:person"]) == 2

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_delete_tagging(self, mock_req, connected):
        mock_req.return_value = _make_response(204)
        connected.delete_tagging("tag-1", "tagging-1")
        assert mock_req.call_args.args[0] == "DELETE"


# ==========================================================================
# Events
# ==========================================================================


class TestEvents:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_events(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:events", [{"title": "Rally"}])
        )
        result = connected.list_events()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_event(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Rally"})
        result = connected.get_event("ev-1")
        assert result["title"] == "Rally"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_event(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Rally"})
        connected.create_event("Rally", start_date="2026-03-01T10:00:00Z")
        body = mock_req.call_args.kwargs["json"]
        assert body["title"] == "Rally"
        assert body["start_date"] == "2026-03-01T10:00:00Z"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_event(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Updated"})
        result = connected.update_event("ev-1", {"title": "Updated"})
        assert result["title"] == "Updated"
        assert mock_req.call_args.args[0] == "PUT"


# ==========================================================================
# Attendances
# ==========================================================================


class TestAttendances:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_attendances(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:attendances", [{"id": "a1"}])
        )
        result = connected.list_attendances("ev-1")
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_attendance(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "a1"})
        result = connected.get_attendance("ev-1", "a1")
        assert result["id"] == "a1"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_attendance(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "a2"})
        person = {"person": {"email_addresses": [{"address": "a@b.com"}]}}
        result = connected.create_attendance("ev-1", person)
        assert result["id"] == "a2"


# ==========================================================================
# Petitions
# ==========================================================================


class TestPetitions:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_petitions(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:petitions", [{"title": "Save the Park"}])
        )
        result = connected.list_petitions()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_petition(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Save the Park"})
        result = connected.get_petition("pet-1")
        assert result["title"] == "Save the Park"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_petition(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "New Petition"})
        connected.create_petition("New Petition", description="Test")
        body = mock_req.call_args.kwargs["json"]
        assert body["title"] == "New Petition"
        assert body["description"] == "Test"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_petition(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Updated"})
        result = connected.update_petition("pet-1", {"title": "Updated"})
        assert result["title"] == "Updated"


# ==========================================================================
# Signatures
# ==========================================================================


class TestSignatures:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_signatures(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:signatures", [{"id": "s1"}])
        )
        result = connected.list_signatures("pet-1")
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_signature(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "s1"})
        result = connected.get_signature("pet-1", "s1")
        assert result["id"] == "s1"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_signature(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "s2"})
        person = {"person": {"email_addresses": [{"address": "a@b.com"}]}}
        result = connected.create_signature("pet-1", person)
        assert result["id"] == "s2"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_signature(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "s1"})
        connected.update_signature("pet-1", "s1", {"comments": "updated"})
        assert mock_req.call_args.args[0] == "PUT"


# ==========================================================================
# Forms
# ==========================================================================


class TestForms:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_forms(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:forms", [{"title": "Signup"}])
        )
        result = connected.list_forms()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_form(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Signup"})
        result = connected.get_form("form-1")
        assert result["title"] == "Signup"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_form(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "New Form"})
        result = connected.create_form("New Form")
        assert result["title"] == "New Form"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_form(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Updated"})
        result = connected.update_form("form-1", {"title": "Updated"})
        assert result["title"] == "Updated"


# ==========================================================================
# Submissions
# ==========================================================================


class TestSubmissions:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_submissions(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:submissions", [{"id": "sub1"}])
        )
        result = connected.list_submissions("form-1")
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_submission(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "sub1"})
        result = connected.get_submission("form-1", "sub1")
        assert result["id"] == "sub1"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_submission(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "sub2"})
        person = {"person": {"email_addresses": [{"address": "a@b.com"}]}}
        result = connected.create_submission("form-1", person)
        assert result["id"] == "sub2"


# ==========================================================================
# Fundraising Pages
# ==========================================================================


class TestFundraisingPages:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_fundraising_pages(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:fundraising_pages", [{"title": "Donate"}])
        )
        result = connected.list_fundraising_pages()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_fundraising_page(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Donate"})
        result = connected.get_fundraising_page("fp-1")
        assert result["title"] == "Donate"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_fundraising_page(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "New Page"})
        result = connected.create_fundraising_page("New Page")
        assert result["title"] == "New Page"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_fundraising_page(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Updated"})
        result = connected.update_fundraising_page("fp-1", {"title": "Updated"})
        assert result["title"] == "Updated"


# ==========================================================================
# Donations
# ==========================================================================


class TestDonations:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_donations(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:donations", [{"id": "d1"}])
        )
        result = connected.list_donations("fp-1")
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_donation(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "d1"})
        result = connected.get_donation("fp-1", "d1")
        assert result["id"] == "d1"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_donation(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "d2"})
        data = {
            "person": {"email_addresses": [{"address": "a@b.com"}]},
            "recipients": [{"amount": "10.00"}],
        }
        result = connected.create_donation("fp-1", data)
        assert result["id"] == "d2"


# ==========================================================================
# Lists
# ==========================================================================


class TestLists:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_lists(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:lists", [{"name": "Active Volunteers"}])
        )
        result = connected.list_lists()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_list(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"name": "Active Volunteers"})
        result = connected.get_list("list-1")
        assert result["name"] == "Active Volunteers"


# ==========================================================================
# Messages
# ==========================================================================


class TestMessages:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_messages(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:messages", [{"subject": "Hello"}])
        )
        result = connected.list_messages()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_message(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"subject": "Hello"})
        result = connected.get_message("msg-1")
        assert result["subject"] == "Hello"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_message(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"subject": "Hello"})
        targets = [{"href": f"{ACTION_NETWORK_API_BASE}/queries/query-1"}]
        connected.create_message(
            subject="Hello",
            body="<p>World</p>",
            targets=targets,
        )
        body = mock_req.call_args.kwargs["json"]
        assert body["subject"] == "Hello"
        assert body["body"] == "<p>World</p>"
        assert body["targets"] == targets

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_message_empty_targets_raises(self, mock_req, connected):
        """An empty target list must never reach AN: omitting `targets`
        makes AN send to the full list, so [] silently becoming a full-list
        blast is the failure mode this guards."""
        with pytest.raises(ValueError, match="send to everyone"):
            connected.create_message(subject="Hello", targets=[])
        mock_req.assert_not_called()

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_message_keeps_empty_strings(self, mock_req, connected):
        """Empty strings are sent through, not dropped — a subject-only
        draft from a template that rendered "" is a silent failure."""
        mock_req.return_value = _make_response(200, {})
        connected.create_message(
            subject="Hello", body="", from_email="", reply_to=""
        )
        body = mock_req.call_args.kwargs["json"]
        assert body["body"] == ""
        assert body["from"] == ""
        assert body["reply_to"] == ""

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_message_does_not_mutate_caller_links(self, mock_req, connected):
        """`_links` arriving via **kwargs belongs to the caller; a reused
        template must not accumulate wrappers across calls."""
        mock_req.return_value = _make_response(200, {})
        shared = {"osdi:other": {"href": "https://example.org/other"}}
        connected.create_message(
            subject="Hello", wrapper_id="wrap-1", _links=shared
        )
        assert shared == {"osdi:other": {"href": "https://example.org/other"}}
        sent = mock_req.call_args.kwargs["json"]
        assert sent["_links"]["osdi:wrapper"]["href"].endswith("/wrappers/wrap-1")
        assert sent["_links"]["osdi:other"]["href"] == "https://example.org/other"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_message_with_from_reply_to_and_wrapper(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"subject": "Hello"})
        connected.create_message(
            subject="Hello",
            body="<p>World</p>",
            from_email="Org <org@example.org>",
            reply_to="reply@example.org",
            wrapper_id="wrap-1",
        )
        body = mock_req.call_args.kwargs["json"]
        assert body["from"] == "Org <org@example.org>"
        assert body["reply_to"] == "reply@example.org"
        assert body["_links"]["osdi:wrapper"]["href"] == (
            f"{ACTION_NETWORK_API_BASE}/wrappers/wrap-1"
        )

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_message_without_wrapper_omits_links(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {})
        connected.create_message(subject="Hello")
        body = mock_req.call_args.kwargs["json"]
        assert "_links" not in body

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_message(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"subject": "Updated"})
        result = connected.update_message("msg-1", {"subject": "Updated"})
        assert result["subject"] == "Updated"
        assert mock_req.call_args.args[0] == "PUT"
        assert mock_req.call_args.args[1].endswith("/messages/msg-1")

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_send_message(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"message": "Your message has been sent"})
        result = connected.send_message("msg-1")
        assert result == {"message": "Your message has been sent"}
        assert mock_req.call_args.args[0] == "POST"
        assert mock_req.call_args.args[1].endswith("/messages/msg-1/send")
        assert mock_req.call_args.kwargs["json"] is None

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_schedule_message(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, {"message": "Your message has been scheduled"}
        )
        result = connected.schedule_message("msg-1", "2026-10-01T12:00:00Z")
        assert result == {"message": "Your message has been scheduled"}
        assert mock_req.call_args.args[0] == "POST"
        assert mock_req.call_args.args[1].endswith("/messages/msg-1/schedule")
        assert mock_req.call_args.kwargs["json"] == {
            "scheduled_start_date": "2026-10-01T12:00:00Z"
        }

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_send_message_handles_empty_200(self, mock_req, connected):
        """The real /send response body — a success that carries nothing."""
        mock_req.return_value = _make_response(200, content=b"")
        assert connected.send_message("msg-1") == {}

    @pytest.mark.parametrize(
        "method_name", ["update_message", "send_message", "schedule_message"]
    )
    def test_write_methods_are_retry_decorated(self, method_name):
        """House convention: assert the decorator is attached, so dropping it
        can't ship silently (a 429 on a send would then fail hard)."""
        method = getattr(ActionNetworkConnector, method_name)
        assert hasattr(method, "retry")


class TestScheduleTimestamp:
    """AN reads the time as UTC, so a time with no zone must never reach it."""

    EASTERN = timezone(timedelta(hours=-4))

    @pytest.mark.parametrize(
        "value",
        [
            "2026-10-01T12:00:00Z",
            "2026-10-01T12:00:00.250Z",
            "2026-10-01T12:00Z",
            "2026-10-01T08:00:00-04:00",
            "2026-10-01T08:00:00-0400",
            "2026-10-01 12:00:00+00:00",
            datetime(2026, 10, 1, 8, 0, tzinfo=EASTERN),
            datetime(2026, 10, 1, 12, 0, 0, 999, tzinfo=timezone.utc),
        ],
    )
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_normalized_to_utc(self, mock_req, connected, value):
        mock_req.return_value = _make_response(200, content=b"")
        connected.schedule_message("msg-1", value)
        assert mock_req.call_args.kwargs["json"] == {
            "scheduled_start_date": "2026-10-01T12:00:00Z"
        }

    @pytest.mark.parametrize(
        "value",
        [
            "2026-10-01T12:00:00",
            "2026-10-01",
            "tomorrow",
            "",
            None,
            datetime(2026, 10, 1, 12, 0),
        ],
    )
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_no_time_zone_is_refused(self, mock_req, connected, value):
        with pytest.raises(ValueError, match="time zone"):
            connected.schedule_message("msg-1", value)
        mock_req.assert_not_called()


class TestWaitForTargeting:
    @pytest.fixture
    def clock(self):
        """A fake clock that only sleep() advances."""
        with patch("ccef_connections.connectors.action_network.time") as fake:
            fake.now = 0.0
            fake.monotonic.side_effect = lambda: fake.now

            def sleep(seconds):
                fake.now += seconds

            fake.sleep.side_effect = sleep
            yield fake

    @staticmethod
    def _message(status, total=None):
        return _make_response(200, {"status": status, "total_targeted": total})

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_polls_until_draft(self, mock_req, connected, clock):
        mock_req.side_effect = [
            self._message("calculating", 0),
            self._message("calculating", 0),
            self._message("draft", 42),
        ]
        result = connected.wait_for_targeting("msg-1", poll_interval=5)
        assert result["total_targeted"] == 42
        assert clock.now == 10
        # Reads only: nothing here may POST to /send.
        assert {c.args[0] for c in mock_req.call_args_list} == {"GET"}

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_ready_message_returns_without_sleeping(self, mock_req, connected, clock):
        mock_req.return_value = self._message("draft", 1)
        connected.wait_for_targeting("msg-1")
        clock.sleep.assert_not_called()

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_times_out_after_a_last_poll(self, mock_req, connected, clock):
        mock_req.return_value = self._message("calculating")
        with pytest.raises(TimeoutError, match="msg-1 after 12s"):
            connected.wait_for_targeting("msg-1", timeout=12, poll_interval=5)
        assert clock.now == 12
        assert mock_req.call_count == 4

    @pytest.mark.parametrize("total", [0, None])
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_empty_audience_raises(self, mock_req, connected, clock, total):
        mock_req.return_value = self._message("draft", total)
        with pytest.raises(ValueError, match="targets nobody"):
            connected.wait_for_targeting("msg-1")

    @pytest.mark.parametrize("status", ["scheduled", "sending", "sent", None])
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_non_draft_raises_at_once(self, mock_req, connected, clock, status):
        """Returning would invite a second send of a message already going out."""
        mock_req.return_value = self._message(status, 42)
        with pytest.raises(ValueError, match="not a draft"):
            connected.wait_for_targeting("msg-1")
        clock.sleep.assert_not_called()


class TestRetryAfter:
    @staticmethod
    def _limited(retry_after=None):
        headers = {} if retry_after is None else {"Retry-After": retry_after}
        return _make_response(429, text="slow down", headers=headers)

    @pytest.mark.parametrize(
        "header, expected",
        [
            ("30", 32.0),  # AN's create/retarget window, plus the buffer
            ("600", 60.0),  # capped
            (None, 3.0),  # absent reads as 1s
            ("Wed, 21 Oct 2026 07:28:00 GMT", 3.0),  # unparseable, same as absent
        ],
    )
    @patch("tenacity.nap.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_first_wait(self, mock_req, mock_sleep, connected, header, expected):
        mock_req.side_effect = [self._limited(header), _make_response(200, {"id": "m"})]
        assert connected.create_message("Hello") == {"id": "m"}
        mock_sleep.assert_called_once_with(expected)

    @patch("tenacity.nap.time.sleep")
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_backoff_still_grows_without_the_header(self, mock_req, mock_sleep, connected):
        mock_req.return_value = self._limited()
        with pytest.raises(RateLimitError):
            connected.create_message("Hello")
        assert [c.args[0] for c in mock_sleep.call_args_list] == [3.0, 4.0, 8.0, 16.0]


# ==========================================================================
# Wrappers
# ==========================================================================


class TestWrappers:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_wrappers(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:wrappers", [{"id": "w1"}])
        )
        result = connected.list_wrappers()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_wrapper(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "w1"})
        result = connected.get_wrapper("w1")
        assert result["id"] == "w1"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_wrapper(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "w2"})
        connected.create_wrapper(header="<h1>Hi</h1>", footer="<p>Bye</p>")
        body = mock_req.call_args.kwargs["json"]
        assert body["header"] == "<h1>Hi</h1>"
        assert body["footer"] == "<p>Bye</p>"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_wrapper(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"id": "w1"})
        connected.update_wrapper("w1", {"header": "<h1>Updated</h1>"})
        assert mock_req.call_args.args[0] == "PUT"


# ==========================================================================
# Custom Fields (metadata)
# ==========================================================================


class TestCustomFields:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_custom_fields(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:metadata", [{"name": "district"}])
        )
        result = connected.list_custom_fields()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_custom_field(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"name": "district"})
        result = connected.get_custom_field("cf-1")
        assert result["name"] == "district"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_custom_field(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"name": "district"})
        connected.create_custom_field("district", "text")
        body = mock_req.call_args.kwargs["json"]
        assert body == {"name": "district", "format": "text"}

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_custom_field(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"name": "district"})
        connected.update_custom_field("cf-1", {"name": "district_v2"})
        assert mock_req.call_args.args[0] == "PUT"


# ==========================================================================
# Event Campaigns
# ==========================================================================


class TestEventCampaigns:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_event_campaigns(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200,
            _page("action_network:event_campaigns", [{"title": "Campaign 1"}]),
        )
        result = connected.list_event_campaigns()
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_get_event_campaign(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Campaign 1"})
        result = connected.get_event_campaign("ec-1")
        assert result["title"] == "Campaign 1"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_event_campaign(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "New Campaign"})
        connected.create_event_campaign("New Campaign")
        body = mock_req.call_args.kwargs["json"]
        assert body["title"] == "New Campaign"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_update_event_campaign(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "Updated"})
        connected.update_event_campaign("ec-1", {"title": "Updated"})
        assert mock_req.call_args.args[0] == "PUT"

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_list_campaign_events(self, mock_req, connected):
        mock_req.return_value = _make_response(
            200, _page("osdi:events", [{"title": "Event in Campaign"}])
        )
        result = connected.list_campaign_events("ec-1")
        assert len(result) == 1

    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_create_campaign_event(self, mock_req, connected):
        mock_req.return_value = _make_response(200, {"title": "New Event"})
        result = connected.create_campaign_event(
            "ec-1", {"title": "New Event", "start_date": "2026-04-01T10:00:00Z"}
        )
        assert result["title"] == "New Event"


# ==========================================================================
# Context Manager
# ==========================================================================


class TestContextManager:
    @patch("ccef_connections.connectors.action_network.requests.request")
    def test_context_manager(self, mock_req, connector):
        mock_req.return_value = _make_response(200, {"motd": "Welcome"})
        with connector as c:
            assert c.is_connected()
        assert not c.is_connected()


# ==========================================================================
# Credential Validation
# ==========================================================================


class TestCredentials:
    def test_credential_manager_singleton_bypass(self):
        """Verify test isolation with object.__new__() bypass."""
        from ccef_connections.core.credentials import CredentialManager

        cm = object.__new__(CredentialManager)
        cm._credentials_cache = {}
        cm._env_loaded = True
        assert isinstance(cm, CredentialManager)
        assert cm._credentials_cache == {}

    def test_get_action_network_key(self):
        """Test that CredentialManager can retrieve the AN key."""
        from ccef_connections.core.credentials import CredentialManager

        cm = object.__new__(CredentialManager)
        cm._credentials_cache = {}
        cm._env_loaded = True
        with patch.dict("os.environ", {"ACTION_NETWORK_API_KEY_PASSWORD": "test-key"}):
            key = cm.get_action_network_key()
            assert key == "test-key"

    def test_get_action_network_key_named(self):
        """A named credential reads that credential, not the default key."""
        from ccef_connections.core.credentials import CredentialManager

        cm = object.__new__(CredentialManager)
        cm._credentials_cache = {}
        cm._env_loaded = True
        with patch.dict("os.environ", {"ACTION_NETWORK_API_KEY_PASSWORD": "c4-key",
                                       "ACTION_NETWORK_C3_API_KEY_PASSWORD": "c3-key"}):
            assert cm.get_action_network_key("ACTION_NETWORK_C3_API_KEY") == "c3-key"
            assert cm.get_action_network_key() == "c4-key"

    def test_get_action_network_key_missing(self):
        """Test error when AN key is missing."""
        from ccef_connections.core.credentials import CredentialManager

        cm = object.__new__(CredentialManager)
        cm._credentials_cache = {}
        cm._env_loaded = True
        with patch.dict("os.environ", {}, clear=True):
            with pytest.raises(CredentialError, match="ACTION_NETWORK_API_KEY_PASSWORD"):
                cm.get_action_network_key()

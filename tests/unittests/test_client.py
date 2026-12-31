"""Client: authentication, timeouts, retries, error mapping, credential redaction and access probing."""
import datetime
import unittest
from unittest.mock import MagicMock, patch

import requests

import tap_hubspot
from tap_hubspot import client as client_module
from tap_hubspot.client import Client, DEFAULT_CHUNK_SIZE, default_config, format_forbidden_reason, get_url, sanitize_error_message
from tap_hubspot.exceptions import InvalidAuthException, SourceUnavailableException, UriTooLongException
from helpers import make_config, make_response

MISSING_SCOPES_BODY = (
    b'{"status":"error","category":"MISSING_SCOPES",'
    b'"message":"This app hasn\'t been granted all required scopes to make this call."}'
)
URL = "https://api.hubapi.com/crm/objects/2026-09/contacts"


class TestRequestTimeoutValue(unittest.TestCase):
    """`request_timeout` from the config: numbers and numeric strings are used, anything falsy means 300s."""

    def test_timeout_values(self):
        for configured, expected in [(100, 100.0), (100.5, 100.5), ("100", 100.0), ("", 300), (0, 300), ("0", 300)]:
            with self.subTest(configured=configured):
                client = Client(make_config(request_timeout=configured))
                self.assertEqual(client.get_request_timeout(), expected)

    def test_no_timeout_in_config_uses_default(self):
        self.assertEqual(Client(make_config()).get_request_timeout(), 300)

    def test_timeout_is_passed_to_the_http_calls(self):
        client = Client(make_config(request_timeout=7))
        with patch.object(requests.Session, "send", return_value=make_response(200)) as send:
            client.request(URL)
        self.assertEqual(send.call_args.kwargs["timeout"], 7.0)
        with patch("requests.Session.post", return_value=make_response(200)) as post:
            client.post_search_endpoint(URL, {})
        self.assertEqual(post.call_args.kwargs["timeout"], 7.0)


@patch("time.sleep")
class TestRetries(unittest.TestCase):
    """Every request error is retried: 5 attempts, a constant 10 seconds apart."""

    def setUp(self):
        self.client = Client(make_config())

    @patch.object(requests.Session, "send", side_effect=requests.exceptions.Timeout)
    def test_get_is_retried_five_times_on_timeout(self, mock_send, mock_sleep):
        with self.assertRaises(Exception) as ctx:
            self.client.request("https://api.hubapi.com/x", {})
        self.assertEqual(mock_send.call_count, 5)
        self.assertEqual([c.args[0] for c in mock_sleep.call_args_list], [10, 10, 10, 10])
        self.assertIn("Giving up on request after 5 tries", str(ctx.exception))

    @patch("requests.Session.post", side_effect=requests.exceptions.Timeout)
    def test_post_is_retried_five_times_on_timeout(self, mock_post, mock_sleep):
        with self.assertRaises(Exception):
            self.client.post_search_endpoint("https://api.hubapi.com/x", {})
        self.assertEqual(mock_post.call_count, 5)
        self.assertEqual(mock_sleep.call_count, 4)

    @patch("requests.Session.post", side_effect=requests.exceptions.Timeout)
    def test_token_refresh_failures_are_retried_five_times_not_twenty_five(self, mock_post, mock_sleep):
        """The token refresh happens inside the retried request, which must not multiply the attempts."""
        client = Client(make_config(api_key=None, redirect_uri="https://example.com", refresh_token="r",
                                    client_id="c", client_secret="s"))
        with self.assertRaises(Exception):
            client.post_search_endpoint("https://api.hubapi.com/x", {})
        self.assertEqual(mock_post.call_count, 5)

    @patch.object(requests.Session, "send", side_effect=[make_response(500), make_response(502), make_response(200)])
    def test_server_errors_are_retried_until_success(self, mock_send, mock_sleep):
        self.assertEqual(self.client.request(URL).status_code, 200)
        self.assertEqual(mock_send.call_count, 3)
        self.assertEqual(mock_sleep.call_count, 2)

    @patch.object(requests.Session, "send", return_value=make_response(404))
    def test_client_errors_other_than_401_403_414_are_retried_too(self, mock_send, mock_sleep):
        with self.assertRaises(Exception):
            self.client.request(URL)
        self.assertEqual(mock_send.call_count, 5)

    @patch.object(requests.Session, "send", return_value=make_response(500))
    def test_give_up_message_names_the_url_and_params(self, mock_send, mock_sleep):
        with self.assertRaises(Exception) as ctx:
            self.client.request(URL, {"limit": 1})
        self.assertIn(f"Giving up on request after 5 tries with url {URL} and params {{'limit': 1}}", str(ctx.exception))


@patch("time.sleep")
class TestGiveUpDoesNotLogRequestBodies(unittest.TestCase):
    """A POST body holds CRM object ids and payloads: retry exhaustion may name the endpoint, never the body."""

    BODY = {"inputs": [{"id": "9876543"}], "properties": ["email"], "filters": [{"value": "jane.doe@example.com"}]}
    SENSITIVE = ("9876543", "jane.doe@example.com", "filters", "inputs")

    def setUp(self):
        self.client = Client(make_config())

    def assert_safe(self, logs, ctx):
        text = "\n".join(logs.output) + str(ctx.exception)
        for sensitive in self.SENSITIVE:
            self.assertNotIn(sensitive, text)
        self.assertNotIn("test-api-key", text)
        self.assertIn(f"Giving up on request after 5 tries with url {URL}", str(ctx.exception))

    @patch("requests.Session.post", return_value=make_response(500, b"{}", "Server Error"))
    def test_post_body_is_not_in_the_exception_or_the_logs(self, mock_post, mock_sleep):
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            self.client.post_search_endpoint(URL, self.BODY)
        self.assertEqual(mock_post.call_count, 5)
        self.assert_safe(logs, ctx)
        self.assertEqual(str(ctx.exception), f"Giving up on request after 5 tries with url {URL}")

    @patch("requests.Session.post", return_value=make_response(500, b"{}", "Server Error"))
    def test_post_body_given_as_a_keyword_and_query_params_are_not_logged_either(self, mock_post, mock_sleep):
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            self.client.post_search_endpoint(url=URL, data=self.BODY, params={"archived": "false"})
        self.assert_safe(logs, ctx)

    @patch("requests.Session.post", side_effect=requests.exceptions.Timeout("timed out"))
    def test_timeouts_of_a_post_do_not_log_the_body(self, mock_post, mock_sleep):
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            self.client.post_search_endpoint(URL, self.BODY)
        self.assert_safe(logs, ctx)
        self.assertIn("timed out", "\n".join(logs.output))          # the failure reason is still logged

    @patch("requests.Session.post", return_value=make_response(500, b"{}", "Server Error"))
    def test_token_values_in_a_post_body_are_not_logged(self, mock_post, mock_sleep):
        body = {"access_token": "tok-abc-123", "refresh_token": "ref-xyz-789", "client_secret": "s3cr3t-value"}
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            self.client.post_search_endpoint(URL, body)
        text = "\n".join(logs.output) + str(ctx.exception)
        for secret in ("tok-abc-123", "ref-xyz-789", "s3cr3t-value"):
            self.assertNotIn(secret, text)

    @patch.object(requests.Session, "send", return_value=make_response(500))
    def test_get_requests_still_name_the_url_and_the_query_parameters(self, mock_send, mock_sleep):
        for call, expected in [(lambda: self.client.request(URL), f"url {URL} and params {{}}"),
                               (lambda: self.client.request(url=URL), f"url {URL} and params {{}}"),
                               (lambda: self.client.request(URL, params={"after": "7"}), f"url {URL} and params {{'after': '7'}}")]:
            with self.subTest(expected=expected), self.assertRaises(Exception) as ctx:
                call()
            self.assertIn(expected, str(ctx.exception))

    @patch.object(requests.Session, "send", return_value=make_response(500))
    def test_credential_parameters_of_a_get_are_masked(self, mock_send, mock_sleep):
        with self.assertRaises(Exception) as ctx:
            self.client.request(URL, {"access_token": "tok-abc-123", "limit": 1})
        self.assertNotIn("tok-abc-123", str(ctx.exception))
        self.assertIn("'access_token': '**********'", str(ctx.exception))


@patch("time.sleep")
class TestErrorMapping(unittest.TestCase):

    def setUp(self):
        self.client = Client(make_config())

    @patch.object(requests.Session, "send", return_value=make_response(401, b"bad token test-api-key"))
    def test_401_is_invalid_auth_and_not_retried(self, mock_send, mock_sleep):
        with self.assertRaises(InvalidAuthException) as ctx:
            self.client.request(URL)
        self.assertEqual(mock_send.call_count, 1)
        mock_sleep.assert_not_called()
        self.assertNotIn("test-api-key", str(ctx.exception))

    @patch.object(requests.Session, "send", return_value=make_response(403, MISSING_SCOPES_BODY))
    def test_403_is_source_unavailable_and_not_retried(self, mock_send, mock_sleep):
        with self.assertRaises(SourceUnavailableException) as ctx:
            self.client.request(URL)
        self.assertIn(b"MISSING_SCOPES", ctx.exception.args[0])
        self.assertEqual(mock_send.call_count, 1)
        mock_sleep.assert_not_called()

    @patch.object(requests.Session, "send", return_value=make_response(414))
    def test_414_is_uri_too_long_and_not_retried(self, mock_send, mock_sleep):
        with self.assertRaises(UriTooLongException):
            self.client.request(URL)
        self.assertEqual(mock_send.call_count, 1)

    @patch("requests.Session.post", return_value=make_response(401, b"nope"))
    def test_post_401_is_invalid_auth(self, mock_post, mock_sleep):
        with self.assertRaises(InvalidAuthException):
            self.client.post_search_endpoint(URL, {})
        self.assertEqual(mock_post.call_count, 1)

    @patch("requests.Session.post", return_value=make_response(403, MISSING_SCOPES_BODY, "Forbidden"))
    def test_post_403_is_retried_unless_the_caller_opts_in(self, mock_post, mock_sleep):
        """Only the discovery probe opts in to `SourceUnavailableException`; during sync a 403 stays a retried HTTPError."""
        with self.assertRaises(SourceUnavailableException):
            self.client.post_search_endpoint(URL, {}, forbidden_as_unavailable=True)
        self.assertEqual(mock_post.call_count, 1)

        mock_post.reset_mock()
        with self.assertRaises(Exception) as ctx:
            self.client.post_search_endpoint(URL, {})
        self.assertIn("Giving up on request after 5 tries", str(ctx.exception))
        self.assertEqual(mock_post.call_count, 5)

    @patch("requests.Session.post", return_value=make_response(500, b"{}", "Server Error"))
    def test_forbidden_flag_does_not_cover_server_errors(self, mock_post, mock_sleep):
        with self.assertRaises(Exception) as ctx:
            self.client.post_search_endpoint(URL, {}, forbidden_as_unavailable=True)
        self.assertIn("Giving up on request after 5 tries", str(ctx.exception))
        self.assertEqual(mock_post.call_count, 5)


class TestAuthentication(unittest.TestCase):

    def test_api_key_is_sent_as_a_bearer_header(self):
        params, headers = Client(make_config(api_key="KEY")).get_params_and_headers({"limit": 1})
        self.assertEqual(headers, {"Authorization": "Bearer KEY"})
        self.assertEqual(params, {"limit": 1})

    def test_api_key_wins_over_hapikey(self):
        params, headers = Client(make_config(api_key="KEY", hapikey="HAPI")).get_params_and_headers(None)
        self.assertEqual(headers, {"Authorization": "Bearer KEY"})
        self.assertNotIn("hapikey", params)

    def test_hapikey_goes_into_the_query_params_without_an_authorization_header(self):
        params, headers = Client(make_config(api_key=None, hapikey="HAPI")).get_params_and_headers({})
        self.assertEqual(params, {"hapikey": "HAPI"})
        self.assertEqual(headers, {})

    def test_user_agent_is_added_when_configured(self):
        _, headers = Client(make_config(user_agent="my-agent")).get_params_and_headers({})
        self.assertEqual(headers["User-Agent"], "my-agent")

    def oauth_config(self, **overrides):
        return make_config(api_key=None, redirect_uri="https://example.com/cb", client_id="cid",
                           client_secret="secret", refresh_token="refresh-0", **overrides)

    @patch("requests.Session.post", return_value=make_response(
        200, b'{"access_token": "access-1", "refresh_token": "refresh-1", "expires_in": 3600}'))
    def test_oauth_refreshes_the_token_once_and_reuses_it(self, mock_post):
        client = Client(self.oauth_config())
        _, first = client.get_params_and_headers({})
        _, second = client.get_params_and_headers({})

        self.assertEqual(first, {"Authorization": "Bearer access-1"})
        self.assertEqual(second, first)
        self.assertEqual(mock_post.call_count, 1)
        self.assertEqual(mock_post.call_args.args[0], "https://api.hubapi.com/oauth/2026-03/token")
        payload = mock_post.call_args.kwargs["data"]
        self.assertEqual(payload,
                         {"grant_type": "refresh_token",
                          "redirect_uri": "https://example.com/cb",
                          "refresh_token": "refresh-0",
                          "client_id": "cid",
                          "client_secret": "secret"})
        self.assertEqual(client.config["refresh_token"], "refresh-1") # the rotated refresh token is kept
        self.assertGreater(
            client.config["token_expires"],
            datetime.datetime.now(datetime.timezone.utc)
        )

    @patch("requests.Session.post", return_value=make_response(
        200, b'{"access_token": "access-2", "refresh_token": "refresh-2", "expires_in": 3600}'))
    def test_oauth_refreshes_an_expired_token(self, mock_post):
        config = self.oauth_config(
            access_token="stale",
            token_expires=(
                datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=1)
                )
            )
        _, headers = Client(config).get_params_and_headers({})
        self.assertEqual(headers, {"Authorization": "Bearer access-2"})
        self.assertEqual(mock_post.call_count, 1)

    @patch("requests.Session.post", return_value=make_response(403, b"revoked"))
    def test_oauth_403_is_invalid_auth(self, mock_post):
        with self.assertRaises(InvalidAuthException):
            Client(self.oauth_config()).get_params_and_headers({})


@patch("time.sleep")
class TestCredentialsAreNotExposed(unittest.TestCase):
    """
    Security regression: `requests` puts the full URL, query string included, into its exception
    messages. With `hapikey` authentication that used to write the key into the retry/give-up logs.
    """
    HAPIKEY = "hapi-secret-12345"

    def oauth_with_hapikey(self):
        # `hapikey` is only used when no api_key is set and the OAuth settings are complete
        return make_config(api_key=None, hapikey=self.HAPIKEY, redirect_uri="https://example.com",
                           client_id="c", client_secret="s", refresh_token="r")

    @patch.object(requests.Session, "send")
    def test_retry_logs_and_give_up_error_do_not_contain_the_hapikey(self, mock_send, mock_sleep):
        # like a real response, the failed one knows the URL it was requested from (query string included)
        failed = make_response(500, b"{}", "Server Error")
        failed.url = f"{URL}?limit=1&hapikey={self.HAPIKEY}"
        mock_send.return_value = failed
        client = Client(self.oauth_with_hapikey())
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            client.request(URL, {"limit": 1})

        # the request really carried the key ...
        self.assertIn(self.HAPIKEY, mock_send.call_args.args[0].url)
        # ... but it is redacted everywhere it could be reported
        output = "\n".join(logs.output) + str(ctx.exception)
        self.assertNotIn(self.HAPIKEY, output)
        self.assertEqual(len([l for l in logs.output if "Backing off request(...) for 10.0s" in l]), 4)
        self.assertEqual(len([l for l in logs.output if "Giving up request(...) after 5 tries" in l]), 1)
        self.assertIn("hapikey=**********", output)

    @patch("requests.Session.post", return_value=make_response(500, b"{}", "Server Error"))
    def test_post_retry_logs_do_not_contain_the_hapikey(self, mock_post, mock_sleep):
        client = Client(self.oauth_with_hapikey())
        # the session call is mocked, so build the error text the way requests does
        mock_post.return_value.url = f"{URL}?hapikey={self.HAPIKEY}"
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            client.post_search_endpoint(URL, {"count": 1}, params={"x": 1})
        self.assertNotIn(self.HAPIKEY, "\n".join(logs.output) + str(ctx.exception))

    @patch.object(requests.Session, "send", side_effect=requests.exceptions.ConnectionError(
        f"HTTPSConnectionPool(host='api.hubapi.com'): Max retries exceeded with url: /x?hapikey=hapi-secret-12345 (Caused by X)"))
    def test_connection_errors_are_redacted(self, mock_send, mock_sleep):
        client = Client(self.oauth_with_hapikey())
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            client.request(URL)
        self.assertNotIn(self.HAPIKEY, "\n".join(logs.output) + str(ctx.exception))

    @patch.object(requests.Session, "send", return_value=make_response(500, b"{}", "Server Error"))
    def test_give_up_error_redacts_params_that_hold_the_hapikey(self, mock_send, mock_sleep):
        """The auth code adds the key to the caller's params dict, which the give-up message then prints."""
        client = Client(self.oauth_with_hapikey())
        params = {"limit": 1}
        with self.assertRaises(Exception) as ctx:
            client.request(URL, params)
        self.assertEqual(params["hapikey"], self.HAPIKEY)      # the key really is in the params
        self.assertNotIn(self.HAPIKEY, str(ctx.exception))
        self.assertIn("'hapikey': '**********'", str(ctx.exception))

    @patch.object(requests.Session, "send", return_value=make_response(500, b"{}", "Server Error"))
    def test_bearer_credentials_never_reach_the_logs(self, mock_send, mock_sleep):
        client = Client(make_config(api_key="the-api-key"))
        with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception) as ctx:
            client.request(URL)
        self.assertNotIn("the-api-key", "\n".join(logs.output) + str(ctx.exception))

    def test_retry_log_format_is_unchanged_for_other_requests(self, mock_sleep):
        response = make_response(500, b"{}", "Server Error")
        response.url = URL
        with patch.object(requests.Session, "send", return_value=response):
            with self.assertLogs("backoff", level="INFO") as logs, self.assertRaises(Exception):
                Client(make_config()).request(URL)
        self.assertEqual(logs.output[0],
                         f"INFO:backoff:Backing off request(...) for 10.0s "
                         f"(requests.exceptions.HTTPError: 500 Server Error: Server Error for url: {URL})")


class TestSanitizeErrorMessage(unittest.TestCase):

    def test_every_configured_credential_is_redacted(self):
        config = make_config(access_token="tok-1", api_key="key-2", hapikey="hapi-3")
        message = sanitize_error_message("tok-1 key-2 hapi-3 and more", config)
        self.assertEqual(message, "********** ********** ********** and more")

    def test_bearer_tokens_are_redacted_even_when_unknown(self):
        self.assertEqual(sanitize_error_message("Authorization: Bearer abc.DEF-123==", make_config()),
                         "Authorization: Bearer **********")

    def test_hapikey_query_parameters_are_redacted_even_when_unknown(self):
        message = sanitize_error_message("for url: https://a/b?x=1&hapikey=zzz&y=2 (x)", make_config())
        self.assertEqual(message, "for url: https://a/b?x=1&hapikey=**********&y=2 (x)")

    def test_messages_without_credentials_are_unchanged(self):
        self.assertEqual(sanitize_error_message("plain 500 Server Error", make_config()), "plain 500 Server Error")

    def test_empty_credentials_do_not_blank_the_message(self):
        self.assertEqual(sanitize_error_message("hello", make_config(api_key="", hapikey=None)), "hello")


class TestFormatForbiddenReason(unittest.TestCase):

    def test_json_message_is_used(self):
        reason = format_forbidden_reason(SourceUnavailableException('{"message": "Missing scope crm.lists.read"}'),
                                         make_config())
        self.assertEqual(reason, "Missing scope crm.lists.read")

    def test_bytes_body_is_decoded(self):
        self.assertIn("required scopes",
                      format_forbidden_reason(SourceUnavailableException(MISSING_SCOPES_BODY), make_config()))

    def test_non_json_body_is_returned_sanitized(self):
        reason = format_forbidden_reason(SourceUnavailableException("Forbidden for test-api-key"), make_config())
        self.assertEqual(reason, "Forbidden for **********")

    def test_empty_reason_falls_back(self):
        self.assertEqual(format_forbidden_reason(SourceUnavailableException(""), make_config()), "HTTP 403 Forbidden")

    def test_http_error_with_a_response(self):
        error = requests.exceptions.HTTPError(response=make_response(403, b"no access", "Forbidden"))
        self.assertEqual(format_forbidden_reason(error, make_config()), "HTTP 403 Forbidden: no access")


class TestCheckStreamAccess(unittest.TestCase):
    """Discovery probes each parent stream with a minimal request."""

    def setUp(self):
        self.client = Client(make_config())

    def test_accessible_stream(self):
        with patch.object(Client, "request", return_value=MagicMock()) as mock_request:
            self.assertTrue(self.client.check_stream_access("contacts"))
        mock_request.assert_called_once_with(get_url("contacts"), params={"limit": 1})

    def test_403_means_inaccessible(self):
        with patch.object(Client, "request", side_effect=SourceUnavailableException("Forbidden")):
            self.assertFalse(self.client.check_stream_access("contacts"))

    def test_403_reason_is_returned_on_request(self):
        error = SourceUnavailableException('{"message": "Missing scope crm.lists.read"}')
        with patch.object(Client, "request", side_effect=error):
            accessible, reason = self.client.check_stream_access("contacts", return_reason=True)
        self.assertFalse(accessible)
        self.assertIn("Missing scope", reason)

    def test_http_error_with_a_403_response_means_inaccessible(self):
        error = requests.exceptions.HTTPError(response=make_response(403, reason="Forbidden"))
        with patch.object(Client, "request", side_effect=error):
            self.assertFalse(self.client.check_stream_access("contacts"))

    def test_other_errors_are_raised(self):
        for error in (InvalidAuthException("HTTP 401"), requests.exceptions.HTTPError(response=make_response(500))):
            with self.subTest(error=type(error).__name__), patch.object(Client, "request", side_effect=error):
                with self.assertRaises(type(error)):
                    self.client.check_stream_access("contacts")

    def test_unknown_and_child_streams_are_accessible_without_a_request(self):
        with patch.object(Client, "request") as mock_request:
            for stream in ("unknown_stream_xyz", "form_submissions", "list_memberships", "contacts_by_company"):
                self.assertTrue(self.client.check_stream_access(stream))
        mock_request.assert_not_called()

    def test_contact_lists_is_probed_with_a_post(self):
        with patch.object(Client, "post_search_endpoint", return_value=MagicMock()) as mock_post:
            self.assertTrue(self.client.check_stream_access("contact_lists"))
        mock_post.assert_called_once_with(get_url("contact_lists"), {"count": 1}, params=None,
                                          forbidden_as_unavailable=True)

    @patch("time.sleep")
    @patch("requests.Session.post", return_value=make_response(403, MISSING_SCOPES_BODY, "Forbidden"))
    def test_forbidden_contact_lists_probe_is_not_retried_and_reports_the_reason(self, mock_post, mock_sleep):
        accessible, reason = self.client.check_stream_access("contact_lists", return_reason=True)
        self.assertFalse(accessible)
        self.assertIn("required scopes", reason)
        self.assertEqual(mock_post.call_count, 1)
        mock_sleep.assert_not_called()


class TestClientOwnsItsState(unittest.TestCase):
    """The client owns its configuration and its HTTP session; nothing is shared through module globals."""

    def test_config_is_a_copy_with_defaults_filled_in(self):
        settings = {"api_key": "KEY"}
        client = Client(settings)
        self.assertIsNot(client.config, settings)
        self.assertEqual(client.config["api_key"], "KEY")
        self.assertIsNone(client.config["hapikey"])
        self.assertEqual(client.config["email_chunk_size"], DEFAULT_CHUNK_SIZE)

    def test_clients_do_not_share_config_or_session(self):
        first, second = Client({"api_key": "A"}), Client({"api_key": "B"})
        first.config["start_date"] = "2020-01-01T00:00:00Z"
        self.assertIsNone(second.config["start_date"])
        self.assertIsNone(Client().config["start_date"])
        self.assertIsNot(first.session, second.session)

    def test_default_config_is_a_fresh_copy_every_time(self):
        first = default_config()
        first["api_key"] = "changed"
        self.assertIsNone(default_config()["api_key"])
        self.assertIsNot(default_config(), default_config())

    def test_a_session_can_be_injected(self):
        session = requests.Session()
        self.assertIs(Client({}, session).session, session)

    def test_get_post_and_token_refresh_use_the_client_session(self):
        session = MagicMock()
        session.send.return_value = make_response(200, b'{}')
        session.post.return_value = make_response(
            200, b'{"access_token": "a", "refresh_token": "r2", "expires_in": 3600}')
        client = Client(make_config(api_key=None, redirect_uri="u", client_id="c", client_secret="s",
                                    refresh_token="r1"), session)
        with patch("requests.post") as module_post, patch.object(requests.Session, "send") as class_send:
            client.request(URL)
            client.post_search_endpoint(URL, {})
        self.assertEqual(session.send.call_count, 1)
        self.assertEqual(session.post.call_count, 2)        # one token refresh, one POST
        self.assertEqual(session.post.call_args_list[0].args[0], "https://api.hubapi.com/oauth/2026-03/token")
        module_post.assert_not_called()
        class_send.assert_not_called()

    def test_no_module_level_config_session_or_request_helpers(self):
        for name in ("CONFIG", "SESSION", "request", "post_search_endpoint", "get_params_and_headers",
                     "acquire_access_token_from_refresh_token", "check_stream_access", "get_request_timeout"):
            self.assertFalse(hasattr(client_module, name), name)
            self.assertFalse(hasattr(tap_hubspot, name), name)


class TestPackageEntryPoints(unittest.TestCase):
    """The package root only exposes the entry points; everything else is imported from its own module."""

    def test_entry_points(self):
        for name in ("main", "main_impl"):
            self.assertTrue(callable(getattr(tap_hubspot, name)), name)

    def test_the_function_based_exports_are_gone(self):
        for name in ("ENDPOINTS", "STREAM_ACCESS_ENDPOINTS", "STREAMS", "get_url", "get_start", "discover_schemas",
                     "merge_responses", "process_v3_deals_records", "default_company_params", "default_contact_params",
                     "generate_custom_streams", "deselect_unselected_fields", "get_streams_to_sync"):
            self.assertFalse(hasattr(tap_hubspot, name), name)


class TestEndpointRegistry(unittest.TestCase):

    def test_unknown_endpoint(self):
        with self.assertRaises(ValueError):
            get_url("nope")

    def test_url_formatting(self):
        self.assertEqual(get_url("list_memberships", list_id=5),
                         "https://api.hubapi.com/crm/lists/2026-09/5/memberships")
        self.assertEqual(get_url("custom_objects", object_name="cars"),
                         "https://api.hubapi.com/crm/objects/2026-09/p_cars")


if __name__ == "__main__":
    unittest.main()

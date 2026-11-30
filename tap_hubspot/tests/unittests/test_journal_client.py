"""The journal HTTP client: token, paths, versions, downloads and redaction."""

import datetime
import gzip
import io
import json
import unittest
from unittest.mock import MagicMock, patch

import requests
import singer

from tap_hubspot import webhooks_journal
from tap_hubspot.webhooks_journal import JournalStream
from tap_hubspot.tests.unittests.journal_fakes import (
    FakeClient, PENDING, baseline_polled_streams, entry, event, fake_stream, journal_state, off, real_client,
    response)


def write_object_subscription(client, object_type_id):
    return webhooks_journal.OBJECT_SUBSCRIPTIONS.write(
        client, JournalStream("stream", object_type_id, None, None, None))


def write_association_subscription(client, object_type_id, associated_object_type_ids):
    return webhooks_journal.ASSOCIATION_SUBSCRIPTIONS.write(
        client, JournalStream("stream", object_type_id, None, None, None, (), associated_object_type_ids))


@patch("time.sleep")
class TestWebhooksJournalClient(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_journal_not_found_raises_offset_not_found(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(
            404, {"status": "error", "category": "OBJECT_NOT_FOUND",
                  "subCategory": "WebhooksJournalErrorType.JOURNAL_NOT_FOUND"})
        with self.assertRaises(webhooks_journal.JournalOffsetNotFoundException):
            client.entries_after(off("o1"))
        self.assertEqual(client.session.request.call_count, 1)
        args, kwargs = client.session.request.call_args
        self.assertEqual(args[1], webhooks_journal.JOURNAL_URL + "/batch/{}/next/100".format(off("o1")))
        self.assertEqual(kwargs["params"], {"installPortalId": 123})
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_any_not_found_reading_after_an_offset_means_the_offset_aged_out(self, _sleep):
        client = self.client()
        for body in ({"category": "OBJECT_NOT_FOUND"}, {"subCategory": "SOMETHING_ELSE"}, None):
            client.session.request.return_value = response(404, body)
            with self.assertRaises(webhooks_journal.JournalOffsetNotFoundException):
                client.entries_after(off("o1"))

    def test_not_found_reading_from_earliest_is_an_error_not_an_aged_out_offset(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.entries_after(None)
        self.assertNotIsInstance(raised.exception, webhooks_journal.JournalOffsetNotFoundException)

    def test_reading_from_earliest_when_no_offset(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"results": [entry(off("o1"), "u1")]})
        self.assertEqual(client.entries_after(None), [entry(off("o1"), "u1")])
        self.assertEqual(client.session.request.call_args.args[1],
                         webhooks_journal.JOURNAL_URL + "/batch/earliest/100")

    def test_page_with_failed_entries_is_retried_not_skipped(self, _sleep):
        client = self.client()
        failed = response(200, {"results": [entry(off("o2"), "u2")], "errors": [{"context": {"offset": [off("o1")]}}]})
        client.session.request.side_effect = [failed, response(200, {"results": [entry(off("o1"), "u1")]})]
        self.assertEqual(client.entries_after(off("o0")), [entry(off("o1"), "u1")])

    def test_latest_offset_of_an_empty_journal_is_none(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        self.assertIsNone(client.latest_offset())

    def test_subscription_is_written_for_the_portal(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 1, "status": "ACTIVE"})
        self.assertEqual(write_object_subscription(client, "2-999"), {"id": 1, "status": "ACTIVE"})
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("POST", webhooks_journal.SUBSCRIPTIONS_URL))
        self.assertEqual(kwargs["json"], {"subscriptionType": "OBJECT", "objectTypeId": "2-999",
                                          "portalId": 123, "actions": webhooks_journal.OBJECT_ACTIONS,
                                          "includeSensitivePropertiesChanged": True})

    def test_written_subscription_without_an_id_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {})
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_object_subscription(client, "0-1")

    def test_subscription_is_read_by_id(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 7, "status": "ACTIVE"})
        self.assertEqual(client.get_subscription(7), {"id": 7, "status": "ACTIVE"})
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("GET", webhooks_journal.SUBSCRIPTIONS_URL + "/7"))
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_missing_subscription_reads_as_none_without_retrying(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        self.assertIsNone(client.get_subscription(7))
        self.assertEqual(client.session.request.call_count, 1)

    def test_failed_subscription_read_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text="MISSING_SCOPES")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            client.get_subscription(7)

    def test_failed_download_is_retried_and_never_logs_the_presigned_query_string(self, _sleep):
        client = self.client()
        url = "https://journal-bucket.s3.us-east-1.amazonaws.com/prod/123/o1.json?X-Amz-Signature=s3cr3t"
        client.session.get.side_effect = requests.exceptions.SSLError(
            "Max retries exceeded with url: /prod/123/o1.json?X-Amz-Signature=s3cr3t (Caused by SSLError)")
        with self.assertLogs("backoff", level="INFO") as logs, \
             self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.download_entry(url)
        self.assertEqual(client.session.get.call_count, 5)
        self.assertIsNone(raised.exception.__context__)
        self.assertIsNone(raised.exception.__cause__)
        self.assertIn("https://journal-bucket.s3.us-east-1.amazonaws.com/prod/123/o1.json", str(raised.exception))
        for message in logs.output + [str(raised.exception)]:
            self.assertNotIn("s3cr3t", message)

    def test_token_auth_error_makes_the_journal_unavailable_without_retrying(self, _sleep):
        client = self.client()
        client.session.post.return_value = response(401, {"status": "BAD_CLIENT_ID"}, text="BAD_CLIENT_ID")
        with self.assertRaises(webhooks_journal.JournalUnavailableException):
            client.check_available()
        self.assertEqual(client.session.post.call_count, 1)

    def test_token_network_failure_makes_the_journal_unavailable(self, _sleep):
        client = self.client()
        client.session.post.side_effect = requests.exceptions.ConnectionError("down")
        with self.assertRaises(webhooks_journal.JournalUnavailableException):
            client.check_available()

    def test_token_is_requested_with_client_credentials(self, _sleep):
        client = self.client()
        client.check_available()
        client.check_available()
        self.assertEqual(client.session.post.call_count, 1)
        data = client.session.post.call_args.kwargs["data"]
        self.assertEqual(data["grant_type"], "client_credentials")
        self.assertEqual(data["scope"], webhooks_journal.SCOPES)

    def test_token_requests_the_scope_to_read_subscriptions_by_id(self, _sleep):
        client = self.client()
        client.check_available()
        self.assertEqual(set(client.session.post.call_args.kwargs["data"]["scope"].split()),
                         {"developer.webhooks_journal.read",
                          "developer.webhooks_journal.subscriptions.read",
                          "developer.webhooks_journal.subscriptions.write"})

    def test_token_request_does_not_follow_redirects(self, _sleep):
        client = real_client()
        client.session.post.return_value = response(302, text="Location: https://example.com/?client_secret=secret")
        with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
            client.check_available()
        self.assertFalse(client.session.post.call_args.kwargs["allow_redirects"])
        self.assertIn("HTTP 302", str(raised.exception))
        self.assertNotIn("secret", str(raised.exception))

    def test_api_calls_do_not_follow_redirects_and_a_redirect_is_an_error(self, _sleep):
        client = real_client()
        client.session.request.return_value = response(301, text="cc-token")
        for call in (lambda: client.get_subscription(7), lambda: client.delete_subscription(7),
                     client.latest_offset, lambda: client.entries_after(off("o1")),
                     lambda: client.write_subscription({"objectTypeId": "0-1"}, "Writing")):
            with self.subTest(call=call):
                client.session.request.reset_mock()
                with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                    call()
                self.assertNotIsInstance(raised.exception, webhooks_journal.RetryableJournalException)
                self.assertIn("redirected (HTTP 301)", str(raised.exception))
                self.assertEqual(client.session.request.call_count, 1)
                self.assertFalse(client.session.request.call_args.kwargs["allow_redirects"])


S3_URL = "https://journal-bucket.s3.us-east-1.amazonaws.com/prod/123/o1.json?X-Amz-Signature=s3cr3t"


def file_response(data, status_code=200, headers=None, gzipped=False):
    """A streamed download as requests returns it, reading from `data` (bytes or a JSON body)."""
    if not isinstance(data, bytes):
        data = json.dumps(data).encode("utf-8")
    resp = requests.Response()
    resp.status_code = status_code
    if gzipped:
        import urllib3  # pylint: disable=import-outside-toplevel
        resp.raw = urllib3.HTTPResponse(body=io.BytesIO(gzip.compress(data)), preload_content=False,
                                        headers={"Content-Encoding": "gzip"}, decode_content=True)
    else:
        resp.raw = io.BytesIO(data)
    resp.headers.update(headers or {})
    return resp


def exception_chain(exc):
    while exc is not None:
        yield exc
        exc = exc.__cause__ or exc.__context__


@patch("time.sleep")
class TestJournalFileDownload(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_journal_file_is_downloaded_without_the_apps_token(self, _sleep):
        client = self.client()
        client.check_available()
        client.session.get.return_value = file_response({"journalEvents": [event("UPDATE", 1)]})

        self.assertEqual(client.download_entry(S3_URL), {"journalEvents": [event("UPDATE", 1)]})

        args, kwargs = client.session.get.call_args
        self.assertEqual(args, (S3_URL,))
        self.assertNotIn("headers", kwargs)
        self.assertNotIn("auth", kwargs)
        self.assertFalse(kwargs["allow_redirects"])
        self.assertTrue(kwargs["stream"])
        client.session.request.assert_not_called()

    def test_presigned_s3_hosts_are_accepted(self, _sleep):
        client = self.client()
        for url in ("https://s3.amazonaws.com/bucket/f.json", "https://bucket.s3.amazonaws.com/f.json",
                    "https://bucket.s3.eu-central-1.amazonaws.com/f.json",
                    "https://s3.us-west-2.amazonaws.com/bucket/f.json",
                    "https://bucket.s3-us-west-2.amazonaws.com/f.json",
                    "https://bucket.s3.dualstack.ap-southeast-2.amazonaws.com/f.json",
                    "https://my.bucket.s3.us-gov-west-1.amazonaws.com:443/f.json?X-Amz-Signature=x"):
            with self.subTest(url=url):
                client.session.get.return_value = file_response({"journalEvents": []})
                self.assertEqual(client.download_entry(url), {"journalEvents": []})

    def test_url_that_is_not_https_on_the_journal_file_host_is_refused(self, _sleep):
        client = self.client()
        for url in ("http://bucket.s3.amazonaws.com/f.json", "https://example.com/f.json",
                    "https://s3.amazonaws.com.example.com/f.json", "https://bucket.s3.amazonaws.com:8443/f.json",
                    "https://user@bucket.s3.amazonaws.com/f.json", "https://bucket.s3.amazonaws.com:x/f.json",
                    "https://evil.example/?h=bucket.s3.amazonaws.com", "file:///etc/passwd", None, 42):
            with self.subTest(url=url):
                with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                    client.download_entry(url)
                self.assertNotIsInstance(raised.exception, webhooks_journal.RetryableJournalException)
        client.session.get.assert_not_called()

    def test_redirect_is_an_error_and_is_not_followed(self, _sleep):
        client = self.client()
        client.session.get.return_value = file_response(b"", 302, {"Location": "https://example.com/x"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("redirected", str(raised.exception))
        self.assertEqual(client.session.get.call_count, 1)

    def test_file_declared_larger_than_the_cap_is_not_read(self, _sleep):
        client = self.client()
        body = file_response({"journalEvents": []},
                             headers={"Content-Length": str(webhooks_journal.MAX_JOURNAL_FILE_BYTES + 1)})
        body.iter_content = MagicMock()
        client.session.get.return_value = body
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("larger than", str(raised.exception))
        body.iter_content.assert_not_called()

    def test_streamed_file_over_the_wire_cap_is_an_error(self, _sleep):
        client = self.client()
        client.session.get.return_value = file_response({"journalEvents": [event("UPDATE", i) for i in range(50)]})
        with patch.object(webhooks_journal, "MAX_JOURNAL_FILE_BYTES", 1000), \
             patch.object(webhooks_journal, "JOURNAL_FILE_CHUNK_BYTES", 256), \
             self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("larger than", str(raised.exception))

    def test_file_over_the_cap_once_decompressed_is_an_error(self, _sleep):
        client = self.client()
        payload = {"journalEvents": [event("UPDATE", 1)] * 200}
        client.session.get.return_value = file_response(payload, gzipped=True)
        with patch.object(webhooks_journal, "MAX_JOURNAL_FILE_BYTES", 2000), \
             patch.object(webhooks_journal, "JOURNAL_FILE_CHUNK_BYTES", 256), \
             self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("larger than", str(raised.exception))

        client.session.get.return_value = file_response(payload, gzipped=True)
        self.assertEqual(client.download_entry(S3_URL), payload)

    def test_file_that_is_not_a_json_object_is_an_error(self, _sleep):
        client = self.client()
        for data in (b"not json", b"[]"):
            with self.subTest(data=data):
                client.session.get.return_value = file_response(data)
                with self.assertRaises(webhooks_journal.WebhooksJournalException):
                    client.download_entry(S3_URL)

    def test_connection_failure_mid_file_is_retried_without_the_presigned_query(self, _sleep):
        client = self.client()

        def broken_chunks(**_kwargs):
            yield b'{"journalEvents": '
            raise requests.exceptions.ChunkedEncodingError("Connection broken for " + S3_URL)

        def broken():
            body = file_response({"journalEvents": []})
            body.iter_content = broken_chunks
            return body

        client.session.get.side_effect = lambda *args, **kwargs: broken()
        with self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertEqual(client.session.get.call_count, 5)
        for exc in exception_chain(raised.exception):
            self.assertNotIn("s3cr3t", str(exc))
        self.assertIsNone(raised.exception.__context__)

    def test_journal_file_nested_too_deeply_to_parse_is_an_error(self, _sleep):
        client = real_client()
        depth = 200000
        client.session.get.return_value = file_response(
            b'{"journalEvents": ' + b"[" * depth + b"]" * depth + b"}")
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("not a JSON object", str(raised.exception))


@patch("time.sleep")
class TestJournalErrorRedaction(unittest.TestCase):

    CLIENT_SECRET = "client/secret+value"
    SECRETS = (CLIENT_SECRET, "client%2Fsecret%2Bvalue", "cc-token-value", "crm-access-value",
               "crm-refresh-value", "s3cr3t")

    def client(self):
        client = webhooks_journal.WebhooksJournalClient(
            "client-id", self.CLIENT_SECRET, "123", 30,
            other_secrets=lambda: ["crm-access-value", "crm-refresh-value"])
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token-value", "expires_in": 1800})
        return client

    def leaky_text(self):
        return ("client_secret={} encoded client_secret=client%2Fsecret%2Bvalue token cc-token-value "
                "Bearer cc-token-value crm crm-access-value refresh crm-refresh-value url {}".format(
                    self.CLIENT_SECRET, S3_URL))

    def assert_redacted(self, exc):
        for chained in exception_chain(exc):
            for secret in self.SECRETS:
                self.assertNotIn(secret, str(chained))
        self.assertIsNone(exc.__context__)
        self.assertIsNone(exc.__cause__)

    def test_server_error_body_never_carries_secrets_into_the_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text=self.leaky_text())
        for call in (lambda: client.get_subscription(7), lambda: write_object_subscription(client, "0-1"),
                     lambda: client.delete_subscription(7), client.latest_offset,
                     lambda: client.entries_after(off("o1"))):
            with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                call()
            self.assert_redacted(raised.exception)
            self.assertIn("HTTP 403", str(raised.exception))

    def test_journal_page_errors_never_carry_secrets_into_the_error_or_logs(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"results": [], "errors": [
            {"message": self.leaky_text(), "context": {"offset": [off("o1")]}}]})
        with self.assertLogs("backoff", level="INFO") as logs, \
             self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.entries_after(off("o0"))
        self.assert_redacted(raised.exception)
        for message in logs.output:
            for secret in self.SECRETS:
                self.assertNotIn(secret, message)

    def expire_token(self, client):
        client.check_available()
        client._token_expires = singer.utils.now() - datetime.timedelta(seconds=1)  # pylint: disable=protected-access

    def test_token_error_never_carries_secrets_into_the_error(self, _sleep):
        client = self.client()
        self.expire_token(client)
        client.session.post.return_value = response(400, text=self.leaky_text())
        with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
            client.check_available()
        self.assert_redacted(raised.exception)

    def test_network_error_never_chains_the_original_exception(self, _sleep):
        client = self.client()
        client.check_available()
        client.session.request.side_effect = requests.exceptions.ConnectionError(self.leaky_text())
        with self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.get_subscription(7)
        self.assert_redacted(raised.exception)

        self.expire_token(client)
        client.session.post.side_effect = requests.exceptions.ConnectionError(self.leaky_text())
        with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
            client.check_available()
        self.assert_redacted(raised.exception)

    def test_logged_subscription_errors_are_redacted(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text=self.leaky_text())
        with patch("singer.write_state"), \
             self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            webhooks_journal.sync(journal_state(), client, [fake_stream([], "contacts", "0-1")])
        output = "\n".join(logs.output)
        self.assertIn("HTTP 403", output)
        for secret in self.SECRETS:
            self.assertNotIn(secret, output)


@patch("time.sleep")
class TestMalformedResponses(unittest.TestCase):

    def client(self, token_response):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = token_response
        return client

    def test_unusable_token_response_makes_the_journal_unavailable(self, _sleep):
        not_json = response(200)
        not_json.json.side_effect = ValueError("not JSON")
        for token_response in (not_json, response(200, ["cc-token"]), response(200, {"expires_in": 1800}),
                               response(200, {"access_token": "cc-token"}),
                               response(200, {"access_token": "cc-token", "expires_in": "soon"}),
                               response(200, {"access_token": "cc-token", "expires_in": True}),
                               response(200, {"access_token": None, "expires_in": 1800})):
            with self.subTest(body=token_response.json.return_value):
                with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
                    self.client(token_response).check_available()
                self.assertIsNone(raised.exception.__context__)

    def test_journal_page_that_is_not_a_json_object_is_an_error(self, _sleep):
        not_json = response(200)
        not_json.json.side_effect = ValueError("not JSON")
        for page in (not_json, response(200, [entry(off("o1"), "u1")]), response(200, None),
                     response(200, {"results": "nope"}), response(200, {"results": [{"url": "u1"}]})):
            with self.subTest(body=page.json.return_value):
                client = self.client(response(200, {"access_token": "cc-token", "expires_in": 1800}))
                client.session.request.return_value = page
                with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                    client.entries_after(off("o0"))
                self.assertNotIsInstance(raised.exception, webhooks_journal.RetryableJournalException)

    def test_subscription_responses_that_are_not_json_objects_are_errors(self, _sleep):
        client = self.client(response(200, {"access_token": "cc-token", "expires_in": 1800}))
        client.session.request.return_value = response(200, ["not", "an", "object"])
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            client.get_subscription(7)
        client.session.request.return_value = response(200, {"id": "../7"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_object_subscription(client, "0-1")


@patch("time.sleep")
class TestJournalClientPaths(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_subscription_is_deleted_by_id(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        client.delete_subscription(7)
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("DELETE", webhooks_journal.SUBSCRIPTIONS_URL + "/7"))
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_subscription_already_gone_counts_as_deleted(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        client.delete_subscription(7)
        self.assertEqual(client.session.request.call_count, 1)

    def test_failed_delete_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text="MISSING_SCOPES")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            client.delete_subscription(7)

    def test_values_in_url_paths_are_percent_encoded(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        client.delete_subscription("1/../2")
        self.assertEqual(client.session.request.call_args.args[1],
                         webhooks_journal.SUBSCRIPTIONS_URL + "/1%2F..%2F2")
        client.session.request.return_value = response(404)
        client.get_subscription("7?x=1")
        self.assertEqual(client.session.request.call_args.args[1], webhooks_journal.SUBSCRIPTIONS_URL + "/7%3Fx%3D1")
        client.session.request.side_effect = [response(200, {"results": []}), response(204)]
        client.entries_after("a/b#c")
        self.assertEqual([call.args[1] for call in client.session.request.call_args_list[-2:]],
                         [webhooks_journal.JOURNAL_URL + "/batch/a%2Fb%23c/next/100",
                          webhooks_journal.JOURNAL_URL + "/offset/a%2Fb%23c/next"])

    def test_journal_reads_use_the_ga_version(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"currentOffset": off("o1")})
        client.latest_offset()
        client.session.request.return_value = response(200, {"results": []})
        client.entries_after(None)
        client.session.request.side_effect = [response(200, {"results": []}), response(204)]
        client.entries_after(off("o0"))
        self.assertEqual([call.args for call in client.session.request.call_args_list], [
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/latest"),
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/batch/earliest/100"),
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/batch/{}/next/100".format(off("o0"))),
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/offset/{}/next".format(off("o0"))),
        ])

    def test_subscription_calls_use_the_beta_version(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 7, "status": "ACTIVE"})
        write_object_subscription(client, "0-1")
        client.get_subscription(7)
        client.session.request.return_value = response(204)
        client.delete_subscription(7)
        self.assertEqual([call.args for call in client.session.request.call_args_list], [
            ("POST", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta"),
            ("GET", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta/7"),
            ("DELETE", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta/7"),
        ])


@patch("singer.write_state")
@patch("time.sleep")
class TestEmptyBatchAfterAnOffset(unittest.TestCase):
    """On the GA version, batch next answers an aged-out offset with an empty page."""

    BATCH_URL = webhooks_journal.JOURNAL_URL + "/batch/{}/next/100".format(off("o0"))
    NEXT_URL = webhooks_journal.JOURNAL_URL + "/offset/{}/next".format(off("o0"))

    def client(self, batch, next_entry):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        subscription = FakeClient([], synced=["0-1"]).get_subscription(101)
        routes = {
            ("GET", webhooks_journal.SUBSCRIPTIONS_URL + "/101"): lambda: response(200, subscription),
            ("GET", self.BATCH_URL): batch,
            ("GET", self.NEXT_URL): next_entry,
            ("GET", webhooks_journal.JOURNAL_URL + "/latest"):
                lambda: response(200, {"currentOffset": off("latest")}),
        }
        client.session.request.side_effect = lambda method, url, **kwargs: routes[(method, url)]()
        return client

    def requested(self, client):
        return [call.args[1] for call in client.session.request.call_args_list]

    def sync(self, client, log):
        state = journal_state(baseline_polled=["contacts"], subscriptions={"0-1": 101})
        return webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

    def test_offset_the_single_next_endpoint_cannot_find_is_treated_as_aged_out(self, _sleep, _write_state):
        log = []
        client = self.client(lambda: response(200, {"results": []}),
                             lambda: response(404, {"category": "OBJECT_NOT_FOUND"}))

        state = self.sync(client, log)

        self.assertEqual(log, [("poll", "contacts")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("latest"))
        self.assertEqual(baseline_polled_streams(state), ["contacts"])
        self.assertEqual(self.requested(client)[1:], [self.BATCH_URL, self.NEXT_URL,
                                                      webhooks_journal.JOURNAL_URL + "/latest"])

    def test_nothing_after_the_offset_keeps_it_without_polling(self, _sleep, _write_state):
        log = []
        client = self.client(lambda: response(200, {"results": []}), lambda: response(204))

        state = self.sync(client, log)

        self.assertEqual(log, [])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o0"))
        self.assertEqual(baseline_polled_streams(state), ["contacts"])
        self.assertEqual(self.requested(client)[1:], [self.BATCH_URL, self.NEXT_URL])

    def test_entry_after_an_empty_page_retries_the_read_instead_of_trusting_it(self, _sleep, _write_state):
        pages = [response(200, {"results": []}), response(200, {"results": [entry(off("o1"), "u1")]})]
        client = self.client(lambda: pages.pop(0),
                             lambda: response(200, entry(off("o1"), "u1")))

        self.assertEqual(client.entries_after(off("o0")), [entry(off("o1"), "u1")])
        self.assertEqual(self.requested(client), [self.BATCH_URL, self.NEXT_URL, self.BATCH_URL])

    def test_entry_after_an_empty_page_every_time_fails_the_read(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": []}),
                             lambda: response(200, entry(off("o1"), "u1")))

        with self.assertRaises(webhooks_journal.RetryableJournalException):
            client.entries_after(off("o0"))
        self.assertEqual(self.requested(client), [self.BATCH_URL, self.NEXT_URL] * 5)

    def test_unexpected_single_next_response_is_an_error_not_an_aged_out_offset(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": []}),
                             lambda: response(403, text="MISSING_SCOPES"))

        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.entries_after(off("o0"))
        self.assertNotIsInstance(raised.exception, webhooks_journal.JournalOffsetNotFoundException)
        self.assertIn("HTTP 403", str(raised.exception))

    def test_page_with_entries_makes_no_single_next_request(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": [entry(off("o1"), "u1")]}),
                             lambda: response(204))

        self.assertEqual(client.entries_after(off("o0")), [entry(off("o1"), "u1")])
        self.assertEqual(self.requested(client), [self.BATCH_URL])

    def test_empty_read_from_the_earliest_entry_makes_no_single_next_request(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": []}), lambda: response(204))
        client.session.request.side_effect = None
        client.session.request.return_value = response(200, {"results": []})

        self.assertEqual(client.entries_after(None), [])
        self.assertEqual(self.requested(client), [webhooks_journal.JOURNAL_URL + "/batch/earliest/100"])


@patch("time.sleep")
class TestAssociationSubscriptionClient(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        client.session.request.return_value = response(200, {"id": 9, "status": PENDING})
        return client

    def test_association_subscription_is_written_for_the_associated_types(self, _sleep):
        client = self.client()
        self.assertEqual(write_association_subscription(client, "0-5", ("0-1", "0-2")), {"id": 9, "status": PENDING})
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("POST", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta"))
        self.assertEqual(kwargs["json"], {"subscriptionType": "ASSOCIATION", "objectTypeId": "0-5", "portalId": 123,
                                          "actions": ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"],
                                          "associatedObjectTypeIds": ["0-1", "0-2"]})

    def test_every_associated_type_leaves_the_list_out(self, _sleep):
        client = self.client()
        write_association_subscription(client, "2-555", None)
        self.assertNotIn("associatedObjectTypeIds", client.session.request.call_args.kwargs["json"])

    def test_types_the_app_cant_read_make_it_subscribe_to_every_type(self, _sleep):
        client = self.client()
        missing_scope = response(400, {"status": "error", "category": "VALIDATION_ERROR",
                                       "subCategory": "WebhooksJournalSnapshotErrorType.MISSING_SCOPE"},
                                 text="Missing scope 'crm.objects.emails.read'")
        client.session.request.side_effect = [missing_scope, response(200, {"id": 9, "status": PENDING})]
        with self.assertLogs(webhooks_journal.LOGGER, level="INFO"):
            self.assertEqual(write_association_subscription(client, "2-555", ("0-1", "0-49")),
                             {"id": 9, "status": PENDING})
        bodies = [call.kwargs["json"] for call in client.session.request.call_args_list]
        self.assertEqual(bodies[0]["associatedObjectTypeIds"], ["0-1", "0-49"])
        self.assertNotIn("associatedObjectTypeIds", bodies[1])

    def test_missing_scope_for_every_type_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(
            400, {"subCategory": "WebhooksJournalSnapshotErrorType.MISSING_SCOPE"}, text="Missing scope")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_association_subscription(client, "2-555", None)
        self.assertEqual(client.session.request.call_count, 1)

    def test_other_rejected_lists_are_not_retried_for_every_type(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(400, {"category": "VALIDATION_ERROR"}, text="bad")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_association_subscription(client, "0-5", ("0-1",))
        self.assertEqual(client.session.request.call_count, 1)

    def test_written_association_subscription_without_an_id_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"status": "ACTIVE"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_association_subscription(client, "0-5", ("0-1",))


if __name__ == "__main__":
    unittest.main()

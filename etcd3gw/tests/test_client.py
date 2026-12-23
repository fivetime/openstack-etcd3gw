# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

import base64
import json
import os
import queue
import requests.exceptions
import tempfile
from unittest import mock

from etcd3gw.client import Etcd3Client
from etcd3gw import exceptions as exc
from etcd3gw.tests import base
from etcd3gw.types import Event
from etcd3gw.utils import _TokenAuth
from etcd3gw.watch import _token_needed
from etcd3gw.watch import _token_rejected
from etcd3gw.watch import Watcher


class TestEtcd3Gateway(base.TestCase):
    def test_client_version_discovery(self):
        client = Etcd3Client()
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.json.return_value = {
                "etcdserver": "3.4.0",
                "etcdcluster": "3.0.0",
            }
            mock_session.get.return_value = mock_response
            self.assertEqual("http://localhost:2379", client.base_url)
            self.assertEqual(
                "http://localhost:2379/v3/lease/grant",
                client.get_url("/lease/grant"),
            )

    def test_client_version_discovery_v3beta(self):
        client = Etcd3Client()
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.json.return_value = {
                "etcdserver": "3.3.0",
                "etcdcluster": "3.0.0",
            }
            mock_session.get.return_value = mock_response
            self.assertEqual("http://localhost:2379", client.base_url)
            self.assertEqual(
                "http://localhost:2379/v3beta/lease/grant",
                client.get_url("/lease/grant"),
            )

    def test_client_version_discovery_v3alpha(self):
        client = Etcd3Client()
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.json.return_value = {
                "etcdserver": "3.2.0",
                "etcdcluster": "3.0.0",
            }
            mock_session.get.return_value = mock_response
            self.assertEqual("http://localhost:2379", client.base_url)
            self.assertEqual(
                "http://localhost:2379/v3alpha/lease/grant",
                client.get_url("/lease/grant"),
            )

    def test_client_version_discovery_fail(self):
        client = Etcd3Client()
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 500
            mock_response.reason = "Internal Server Error"
            mock_session.get.return_value = mock_response
            self.assertRaises(
                exc.Etcd3Exception, client.get_url, "/lease/grant"
            )

    def test_client_version_discovery_version_absent(self):
        client = Etcd3Client()
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.json.return_value = {}
            mock_session.get.return_value = mock_response
            self.assertRaises(
                exc.ApiVersionDiscoveryFailedError,
                client.get_url,
                "/lease/grant",
            )

    def test_client_version_discovery_version_malformed(self):
        client = Etcd3Client()
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.json.return_value = {
                "etcdserver": "3.2.a",
                "etcdcluster": "3.0.0",
            }
            mock_session.get.return_value = mock_response
            self.assertRaises(
                exc.ApiVersionDiscoveryFailedError,
                client.get_url,
                "/lease/grant",
            )

    def test_client_api_path(self):
        client = Etcd3Client(api_path='/v3/')
        self.assertEqual("http://localhost:2379", client.base_url)
        self.assertEqual(
            "http://localhost:2379/v3/lease/grant",
            client.get_url("/lease/grant"),
        )

    def test_client_ipv4(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        self.assertEqual("http://127.0.0.1:2379", client.base_url)
        self.assertEqual(
            "http://127.0.0.1:2379/v3/lease/grant",
            client.get_url("/lease/grant"),
        )

    def test_client_ipv6(self):
        client = Etcd3Client(host="::1", api_path='/v3/')
        self.assertEqual("http://[::1]:2379", client.base_url)
        self.assertEqual(
            "http://[::1]:2379/v3/lease/grant", client.get_url("/lease/grant")
        )

    def test_client_post(self):
        client = Etcd3Client(api_path='/v3/')
        with mock.patch.object(client.session, 'post') as mock_post:
            mock_post.return_value.status_code = 200
            mock_post.return_value.json.return_value = {'ID': '123'}
            result = client.post(
                client.get_url('/lease/grant'), json={'TTL': 5}
            )

        self.assertEqual({'ID': '123'}, result)
        mock_post.assert_called_once_with(
            client.get_url('/lease/grant'),
            data=None,
            json={'TTL': 5},
            timeout=None,
            auth=None,
            stream=False,
        )

    def test_client_post_deprecated_args(self):
        client = Etcd3Client(api_path='/v3/')
        url = client.get_url('/maintenance/status')
        with mock.patch.object(client.session, 'post') as mock_post:
            mock_post.return_value.status_code = 200
            mock_post.return_value.json.return_value = {}
            with self.assertWarns(DeprecationWarning) as warning:
                client.post(url, 'ignored', json={})  # type: ignore[arg-type]
            self.assertEqual(__file__, warning.filename)

            with self.assertWarns(DeprecationWarning):
                client.post(url, ignored=True, json={})  # type: ignore[arg-type]

        self.assertEqual(
            [
                mock.call(
                    url,
                    data=None,
                    json={},
                    timeout=None,
                    auth=None,
                    stream=False,
                )
            ]
            * 2,
            mock_post.call_args_list,
        )

    def test_client_status(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.text = "{}"
            mock_session.post.return_value = mock_response
            client.status()
            mock_session.post.assert_has_calls(
                [
                    mock.call(
                        'http://127.0.0.1:2379/v3/maintenance/status',
                        data=None,
                        json={},
                        timeout=None,
                        auth=None,
                        stream=False,
                    )
                ]
            )

    def test_client_with_timeout(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/', timeout=60)
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.reason = "OK"
            mock_response.text = "{}"
            mock_session.post.return_value = mock_response
            client.status()
            mock_session.post.assert_has_calls(
                [
                    mock.call(
                        'http://127.0.0.1:2379/v3/maintenance/status',
                        data=None,
                        json={},
                        timeout=60,
                        auth=None,
                        stream=False,
                    )
                ]
            )

    def test_client_timed_out(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/', timeout=60)
        with mock.patch.object(client, "session") as mock_session:
            mock_session.post.side_effect = requests.exceptions.Timeout()
            self.assertRaises(exc.ConnectionTimeoutError, client.status)
            mock_session.post.assert_has_calls(
                [
                    mock.call(
                        'http://127.0.0.1:2379/v3/maintenance/status',
                        data=None,
                        json={},
                        timeout=60,
                        auth=None,
                        stream=False,
                    )
                ]
            )

    def test_client_connection_error(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        with mock.patch.object(client, "session") as mock_session:
            mock_session.post.side_effect = (
                requests.exceptions.ConnectionError()
            )
            self.assertRaises(exc.ConnectionFailedError, client.status)
            mock_session.post.assert_has_calls(
                [
                    mock.call(
                        'http://127.0.0.1:2379/v3/maintenance/status',
                        data=None,
                        json={},
                        timeout=None,
                        auth=None,
                        stream=False,
                    )
                ]
            )

    def test_client_bad_request(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 400
            mock_response.reason = "Bad Request"
            mock_response.text = '''{
"error": "etcdserver: mvcc: required revision has been compacted",
"code": 11
}'''
            mock_session.post.return_value = mock_response
            try:
                client.status()
                self.assertFalse(True)
            except exc.Etcd3Exception as e:
                self.assertEqual(str(e), "Bad Request")
                self.assertEqual(
                    e.detail_text,
                    '''{
"error": "etcdserver: mvcc: required revision has been compacted",
"code": 11
}''',
                )

    def test_client_exceptions_by_code(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        with mock.patch.object(client, "session") as mock_session:
            mock_response = mock.Mock()
            mock_response.status_code = 500
            mock_response.reason = "Internal Server Error"
            mock_response.text = '''{
"error": "etcdserver: unable to reach quorum"
}'''
            mock_session.post.return_value = mock_response
            try:
                client.status()
                self.assertFalse(True)
            except exc.InternalServerError as e:
                self.assertEqual(str(e), "Internal Server Error")
                self.assertEqual(
                    e.detail_text,
                    '''{
"error": "etcdserver: unable to reach quorum"
}''',
                )

    def test_client_custom_session_with_pool_configuration(self):
        from requests.adapters import HTTPAdapter

        custom_session = requests.Session()
        adapter = HTTPAdapter(pool_connections=20, pool_maxsize=20)

        custom_session.mount('http://', adapter)
        custom_session.mount('https://', adapter)

        client = Etcd3Client(api_path='/v3/', session=custom_session)

        self.assertIs(client.session, custom_session)

        with mock.patch.object(custom_session, "post") as mock_post:
            mock_response = mock.Mock()
            mock_response.status_code = 200
            mock_response.json.return_value = {}
            mock_post.return_value = mock_response
            client.status()

        http_adapter = client.session.get_adapter('http://localhost:2379')
        self.assertEqual(
            http_adapter.poolmanager.connection_pool_kw['maxsize'],  # type: ignore[attr-defined]
            20,
        )


def _response(status_code=200, body=None, reason="OK"):
    response = mock.Mock()
    response.status_code = status_code
    response.reason = reason
    response.json.return_value = body if body is not None else {}
    response.text = json.dumps(body if body is not None else {})
    return response


class TestWatch(base.TestCase):
    def test_watch_http_error(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        with mock.patch.object(client, "session") as mock_session:
            mock_session.post.return_value = _response(
                500, reason='Internal Server Error'
            )
            self.assertRaises(
                exc.InternalServerError,
                Watcher,
                client,
                'foo',
                lambda e: None,
            )

    def test_watch_connection_error(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        with mock.patch.object(client, "session") as mock_session:
            mock_session.post.side_effect = (
                requests.exceptions.ConnectionError()
            )
            self.assertRaises(
                exc.ConnectionFailedError,
                Watcher,
                client,
                'foo',
                lambda e: None,
            )
        mock_session.post.assert_called_once_with(
            'http://127.0.0.1:2379/v3/watch',
            data=None,
            json={'create_request': {'key': 'Zm9v'}},
            timeout=None,
            auth=None,
            stream=True,
        )


_AUTH_FAILED = 'etcdserver: authentication failed, invalid user ID or password'
_AUTH_NOT_ENABLED = 'etcdserver: authentication is not enabled'
_NO_PASSWORD_USER = (
    'auth: authentication failed, password was given for no password user'
)


_USER_EMPTY = 'etcdserver: user name is empty'
_OLD_REVISION = 'etcdserver: revision of auth store is old'


def _grpc_error(code, message, gateway_v1=False):
    """An error body as etcd's gRPC gateway sends it"""
    body = {'code': code, 'message': message}
    if gateway_v1:
        body['error'] = message
    return body


def _auth_token(call):
    auth = call.kwargs.get("auth")
    return auth.token if auth is not None else None


class _AuthTestCase(base.TestCase):
    AUTH_URL = 'http://127.0.0.1:2379/v3/auth/authenticate'
    STATUS_URL = 'http://127.0.0.1:2379/v3/maintenance/status'

    def _client(self):
        return Etcd3Client(
            host="127.0.0.1",
            api_path='/v3/',
            username='alice',
            password='secret',
        )

    def _session(self, client, responses):
        """Mock the session, answering each URL from its own queue."""
        mock_session = mock.patch.object(client, "session").start()
        self.addCleanup(mock.patch.stopall)
        queues = {url: list(items) for url, items in responses.items()}

        def post(url, *args, **kwargs):
            return queues[url].pop(0)

        mock_session.post.side_effect = post
        return mock_session

    def _calls(self, mock_session, url):
        return [
            c for c in mock_session.post.call_args_list if c.args[0] == url
        ]


class TestEtcd3GatewayAuth(_AuthTestCase):
    def test_username_without_password(self):
        self.assertRaises(ValueError, Etcd3Client, username='alice')
        self.assertRaises(ValueError, Etcd3Client, password='secret')

    def _password_file(self, content):
        fd, path = tempfile.mkstemp()
        self.addCleanup(os.unlink, path)
        with os.fdopen(fd, 'wb') as f:
            f.write(content)
        return path

    def _file_client(self, path):
        return Etcd3Client(
            host="127.0.0.1",
            api_path='/v3/',
            username='alice',
            password_file=path,
        )

    def test_password_and_password_file(self):
        self.assertRaises(
            ValueError,
            Etcd3Client,
            username='alice',
            password='secret',
            password_file='/nonexistent',
        )
        self.assertRaises(ValueError, Etcd3Client, password_file='/x')

    def test_password_file_is_read_for_each_token(self):
        path = self._password_file(b'first\n')
        client = self._file_client(path)
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.STATUS_URL: [
                    _response(),
                    _response(401, {'code': 16}, 'Unauthorized'),
                    _response(),
                ],
            },
        )
        client.status()
        with open(path, 'wb') as f:
            # Only one line end is dropped; the spaces belong to it
            f.write(' s\u00e9cond \r\n'.encode())
        client.status()
        self.assertEqual(
            [
                {'name': 'alice', 'password': 'first'},
                {'name': 'alice', 'password': ' s\u00e9cond '},
            ],
            [
                c.kwargs['json']
                for c in self._calls(mock_session, self.AUTH_URL)
            ],
        )

    def test_password_file_cannot_be_read(self):
        missing = self._password_file(b'')
        os.unlink(missing)
        self.addCleanup(lambda: open(missing, 'wb').close())
        not_text = self._password_file(b'\xff\xfe')
        for path in (missing, not_text):
            with self.subTest(path=path):
                client = self._file_client(path)
                mock_session = self._session(client, {})
                e = self.assertRaises(
                    exc.AuthenticationFailedError, client.status
                )
                self.assertIn(path, e.detail_text)
                mock_session.post.assert_not_called()
                mock.patch.stopall()

    def test_reauthenticate(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': f'tok{i}'}) for i in (1, 2, 3)
                ],
                self.STATUS_URL: [_response(), _response()],
            },
        )
        self.assertIsNone(client.auth_token)
        client.status()
        used = client.auth_token
        self.assertEqual('tok1', used)
        client.reauthenticate(used)
        self.assertEqual('tok2', client.auth_token)
        # Another caller that used the same token: already replaced
        client.reauthenticate(used)
        self.assertEqual('tok2', client.auth_token)
        client.reauthenticate()
        self.assertEqual('tok3', client.auth_token)
        client.status()
        self.assertEqual(3, len(self._calls(mock_session, self.AUTH_URL)))
        self.assertEqual(
            ['tok1', 'tok3'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.STATUS_URL)
            ],
        )

    def test_reauthenticate_without_credentials(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        mock_session = self._session(client, {})
        client.reauthenticate()
        self.assertIsNone(client.auth_token)
        mock_session.post.assert_not_called()

    def test_reauthenticate_auth_not_enabled(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [self._not_enabled(), self._not_enabled()],
                self.STATUS_URL: [_response(), _response()],
            },
        )
        client.status()
        client.reauthenticate()
        self.assertIsNone(client.auth_token)
        client.status()
        self.assertEqual(2, len(self._calls(mock_session, self.AUTH_URL)))

    def test_token_auth_sets_header(self):
        request = mock.Mock()
        request.headers = {}
        _TokenAuth('tok')(request)
        self.assertEqual({'Authorization': 'tok'}, request.headers)

    def test_no_credentials_sends_no_token(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        mock_session = self._session(client, {self.STATUS_URL: [_response()]})
        client.status()
        self.assertEqual([], self._calls(mock_session, self.AUTH_URL))
        self.assertIsNone(
            self._calls(mock_session, self.STATUS_URL)[0].kwargs['auth']
        )

    def test_authenticates_once_and_sends_token(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [_response(body={'token': 'tok1'})],
                self.STATUS_URL: [_response(), _response()],
            },
        )
        client.status()
        client.status()

        auth_calls = self._calls(mock_session, self.AUTH_URL)
        self.assertEqual(1, len(auth_calls))
        self.assertEqual(
            {'name': 'alice', 'password': 'secret'},
            auth_calls[0].kwargs['json'],
        )
        self.assertIsNone(_auth_token(auth_calls[0]))
        self.assertEqual(
            ['tok1', 'tok1'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.STATUS_URL)
            ],
        )

    def test_rejected_token_is_replaced(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.STATUS_URL: [
                    _response(
                        401,
                        {'code': 16, 'message': 'invalid auth token'},
                        'Unauthorized',
                    ),
                    _response(body={'version': '3.6.5'}),
                ],
            },
        )
        self.assertEqual({'version': '3.6.5'}, client.status())
        self.assertEqual(2, len(self._calls(mock_session, self.AUTH_URL)))
        self.assertEqual(
            ['tok1', 'tok2'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.STATUS_URL)
            ],
        )

    def test_rejected_token_is_retried_only_once(self):
        client = self._client()
        unauthorized = _response(
            401, {'code': 16, 'message': 'invalid auth token'}, 'Unauthorized'
        )
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.STATUS_URL: [unauthorized, unauthorized],
            },
        )
        self.assertRaises(exc.InvalidAuthTokenError, client.status)
        self.assertEqual(2, len(self._calls(mock_session, self.STATUS_URL)))

    def test_permission_denied_is_not_retried(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [_response(body={'token': 'tok1'})],
                self.STATUS_URL: [
                    _response(
                        403,
                        {'code': 7, 'message': 'permission denied'},
                        'Forbidden',
                    )
                ],
            },
        )
        self.assertRaises(exc.Etcd3Exception, client.status)
        self.assertEqual(1, len(self._calls(mock_session, self.AUTH_URL)))
        self.assertEqual(1, len(self._calls(mock_session, self.STATUS_URL)))

    def _authenticate(self, response):
        client = self._client()
        self._session(client, {self.AUTH_URL: [response]})
        return client

    def test_bad_credentials(self):
        # etcd 3.6 and later, then etcd 3.5 with its older gateway
        for body in (
            _grpc_error(3, _AUTH_FAILED),
            _grpc_error(3, _AUTH_FAILED, gateway_v1=True),
        ):
            with self.subTest(body=body):
                client = self._authenticate(
                    _response(400, body, 'Bad Request')
                )
                e = self.assertRaises(
                    exc.AuthenticationFailedError, client.status
                )
                self.assertEqual(json.dumps(body), e.detail_text)
                self.assertEqual('Bad Request', str(e))

    def _not_enabled(self):
        return _response(400, _grpc_error(9, _AUTH_NOT_ENABLED), 'Bad Request')

    def _refused(self, message, streamed=False):
        body = _grpc_error(3, message)
        if streamed:
            # As /lease/keepalive and the other streaming calls send it
            body = {'error': body}
        return _response(400, body, 'Bad Request')

    def test_auth_not_enabled_sends_no_token(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [self._not_enabled()],
                self.STATUS_URL: [_response(), _response()],
            },
        )
        with self.assertLogs('etcd3gw.client', 'WARNING') as logs:
            client.status()
            # Neither asked for a token nor warned about it again
            client.status()
        self.assertEqual(1, len(logs.records))
        self.assertIn('not enabled', logs.output[0])
        self.assertEqual(1, len(self._calls(mock_session, self.AUTH_URL)))
        self.assertEqual(
            [None, None],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.STATUS_URL)
            ],
        )

    def test_auth_enabled_after_the_first_request(self):
        for streamed in (False, True):
            with self.subTest(streamed=streamed):
                client = self._client()
                mock_session = self._session(
                    client,
                    {
                        self.AUTH_URL: [
                            self._not_enabled(),
                            _response(body={'token': 'tok1'}),
                        ],
                        self.STATUS_URL: [
                            _response(),
                            self._refused(_USER_EMPTY, streamed),
                            _response(body={'version': '3.6.5'}),
                            _response(),
                        ],
                    },
                )
                client.status()
                self.assertEqual({'version': '3.6.5'}, client.status())
                client.status()
                self.assertEqual(
                    2, len(self._calls(mock_session, self.AUTH_URL))
                )
                self.assertEqual(
                    [None, None, 'tok1', 'tok1'],
                    [
                        _auth_token(c)
                        for c in self._calls(mock_session, self.STATUS_URL)
                    ],
                )
                mock.patch.stopall()

    def test_auth_still_not_enabled_after_a_refusal(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [self._not_enabled(), self._not_enabled()],
                self.STATUS_URL: [self._refused(_USER_EMPTY)],
            },
        )
        e = self.assertRaises(exc.Etcd3Exception, client.status)
        self.assertNotIsInstance(e, exc.AuthenticationFailedError)
        self.assertEqual(1, len(self._calls(mock_session, self.STATUS_URL)))

    def test_missing_token_without_credentials_is_not_retried(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        mock_session = self._session(
            client, {self.STATUS_URL: [self._refused(_USER_EMPTY)]}
        )
        self.assertRaises(exc.Etcd3Exception, client.status)
        self.assertEqual([], self._calls(mock_session, self.AUTH_URL))

    def test_bad_credentials_once_auth_is_enabled(self):
        client = self._client()
        self._session(
            client,
            {
                self.AUTH_URL: [
                    self._not_enabled(),
                    _response(
                        400, _grpc_error(3, _AUTH_FAILED), 'Bad Request'
                    ),
                ],
                self.STATUS_URL: [_response(), self._refused(_USER_EMPTY)],
            },
        )
        client.status()
        self.assertRaises(exc.AuthenticationFailedError, client.status)

    def test_token_of_an_old_auth_revision_is_replaced(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.STATUS_URL: [
                    self._refused(_OLD_REVISION),
                    _response(body={'version': '3.6.5'}),
                ],
            },
        )
        self.assertEqual({'version': '3.6.5'}, client.status())
        self.assertEqual(
            ['tok1', 'tok2'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.STATUS_URL)
            ],
        )

    def test_other_bad_request_is_not_retried(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [_response(body={'token': 'tok1'})],
                self.STATUS_URL: [
                    self._refused('etcdserver: key is not provided'),
                    self._refused(_USER_EMPTY),
                ],
            },
        )
        self.assertRaises(exc.Etcd3Exception, client.status)
        # Sent with a token, so the lack of one cannot be the reason
        self.assertRaises(exc.Etcd3Exception, client.status)
        self.assertEqual(1, len(self._calls(mock_session, self.AUTH_URL)))
        self.assertEqual(2, len(self._calls(mock_session, self.STATUS_URL)))

    def test_password_for_no_password_user(self):
        body = _grpc_error(2, _NO_PASSWORD_USER)
        client = self._authenticate(
            _response(500, body, 'Internal Server Error')
        )
        e = self.assertRaises(exc.AuthenticationFailedError, client.status)
        self.assertEqual(json.dumps(body), e.detail_text)
        self.assertEqual('Internal Server Error', str(e))

    def test_malformed_authenticate_request(self):
        # Same gRPC code and HTTP status as bad credentials
        body = _grpc_error(
            3, 'proto: (line 1:9): invalid value for string field name: ['
        )
        client = self._authenticate(_response(400, body, 'Bad Request'))
        e = self.assertRaises(exc.Etcd3Exception, client.status)
        self.assertIs(exc.Etcd3Exception, type(e))
        self.assertEqual(json.dumps(body), e.detail_text)

    def test_authenticate_error_not_from_etcd(self):
        for text in (
            'not json',
            '"etcdserver: authentication is not enabled"',
            '{"message": ["etcdserver: authentication is not enabled"]}',
            '{"error": "etcdserver: authentication is not enabled"}',
        ):
            with self.subTest(text=text):
                response = _response(400, reason='Bad Request')
                response.text = text
                client = self._authenticate(response)
                e = self.assertRaises(exc.Etcd3Exception, client.status)
                self.assertIs(exc.Etcd3Exception, type(e))

    def test_authenticate_server_error(self):
        body = _grpc_error(2, 'etcdserver: request timed out')
        client = self._authenticate(
            _response(500, body, 'Internal Server Error')
        )
        self.assertRaises(exc.InternalServerError, client.status)

    def test_authentication_connection_error(self):
        client = self._client()
        with mock.patch.object(client, "session") as mock_session:
            mock_session.post.side_effect = (
                requests.exceptions.ConnectionError()
            )
            self.assertRaises(exc.ConnectionFailedError, client.status)

    def test_failed_authentication_is_tried_again(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(503, {}, 'Service Unavailable'),
                    _response(body={'token': 'tok1'}),
                ],
                self.STATUS_URL: [_response()],
            },
        )
        self.assertRaises(exc.ConnectionFailedError, client.status)
        client.status()
        self.assertEqual(
            ['tok1'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.STATUS_URL)
            ],
        )

    def test_token_replaced_by_another_thread(self):
        client = self._client()
        mock_session = self._session(
            client, {self.AUTH_URL: [_response(body={'token': 'tok1'})]}
        )
        self.assertEqual('tok1', client._get_token())
        client._token = 'tok2'
        # tok1 was rejected, but tok2 has already replaced it.
        self.assertEqual('tok2', client._get_token(rejected_token='tok1'))
        self.assertEqual(1, len(self._calls(mock_session, self.AUTH_URL)))


def _stream(*results):
    response = mock.Mock()
    response.status_code = 200
    response.iter_content.return_value = iter(
        [json.dumps({'result': r}).encode('utf-8') + b'\n' for r in results]
    )
    return response


_CREATED = {'created': True}
_REJECTED = {
    'created': True,
    'canceled': True,
    'cancel_reason': 'rpc error: code = Unauthenticated desc = '
    'etcdserver: invalid auth token',
}
_EVENT = {
    'events': [
        {
            'kv': {
                'key': base64.b64encode(b'foo').decode('utf-8'),
                'value': base64.b64encode(b'bar').decode('utf-8'),
            }
        }
    ]
}


class TestWatchAuth(_AuthTestCase):
    WATCH_URL = 'http://127.0.0.1:2379/v3/watch'

    def _watch(self, client):
        events: queue.Queue[Event] = queue.Queue()
        watcher = Watcher(client, 'foo', events.put)
        self.addCleanup(watcher.stop)
        event = events.get(timeout=5)
        return watcher, event

    def test_watch_without_credentials(self):
        client = Etcd3Client(host="127.0.0.1", api_path='/v3/')
        mock_session = self._session(
            client, {self.WATCH_URL: [_stream(_CREATED, _EVENT)]}
        )
        _, event = self._watch(client)
        self.assertEqual(b'bar', event['kv']['value'])
        watch_calls = self._calls(mock_session, self.WATCH_URL)
        self.assertEqual(1, len(watch_calls))
        self.assertIsNone(watch_calls[0].kwargs['auth'])

    def test_watch_sends_token(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [_response(body={'token': 'tok1'})],
                self.WATCH_URL: [_stream(_CREATED, _EVENT)],
            },
        )
        _, event = self._watch(client)
        self.assertEqual(b'bar', event['kv']['value'])
        self.assertEqual(
            ['tok1'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.WATCH_URL)
            ],
        )

    def test_watch_rejected_token_is_replaced(self):
        client = self._client()
        rejected = _stream(_REJECTED)
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.WATCH_URL: [rejected, _stream(_CREATED, _EVENT)],
            },
        )
        _, event = self._watch(client)
        self.assertEqual(b'bar', event['kv']['value'])
        rejected.close.assert_called_once_with()
        self.assertEqual(
            ['tok1', 'tok2'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.WATCH_URL)
            ],
        )

    def _canceled(self, message):
        return _stream(
            {
                'created': True,
                'canceled': True,
                'cancel_reason': 'rpc error: code = InvalidArgument desc = '
                + message,
            }
        )

    def test_watch_auth_not_enabled(self):
        client = self._client()
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(
                        400, _grpc_error(9, _AUTH_NOT_ENABLED), 'Bad Request'
                    )
                ],
                self.WATCH_URL: [_stream(_CREATED, _EVENT)],
            },
        )
        _, event = self._watch(client)
        self.assertEqual(b'bar', event['kv']['value'])
        self.assertEqual(
            [None],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.WATCH_URL)
            ],
        )

    def test_watch_auth_enabled_since(self):
        client = self._client()
        canceled = self._canceled(_USER_EMPTY)
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(
                        400, _grpc_error(9, _AUTH_NOT_ENABLED), 'Bad Request'
                    ),
                    _response(body={'token': 'tok1'}),
                ],
                self.WATCH_URL: [canceled, _stream(_CREATED, _EVENT)],
            },
        )
        _, event = self._watch(client)
        self.assertEqual(b'bar', event['kv']['value'])
        canceled.close.assert_called_once_with()
        self.assertEqual(
            [None, 'tok1'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.WATCH_URL)
            ],
        )

    def test_watch_token_of_an_old_auth_revision_is_replaced(self):
        client = self._client()
        canceled = self._canceled(_OLD_REVISION)
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.WATCH_URL: [canceled, _stream(_CREATED, _EVENT)],
            },
        )
        _, event = self._watch(client)
        self.assertEqual(b'bar', event['kv']['value'])
        canceled.close.assert_called_once_with()
        self.assertEqual(
            ['tok1', 'tok2'],
            [
                _auth_token(c)
                for c in self._calls(mock_session, self.WATCH_URL)
            ],
        )

    def test_token_needed(self):
        for message in (_USER_EMPTY, _OLD_REVISION):
            chunk = json.dumps(
                {
                    'result': {
                        'canceled': True,
                        'cancel_reason': 'rpc error: code = InvalidArgument '
                        'desc = ' + message,
                    }
                }
            ).encode()
            self.assertEqual(message, _token_needed(chunk))
        for chunk in (
            b'not json',
            b'{"result": null}',
            json.dumps({'result': _CREATED}).encode(),
            json.dumps({'result': _REJECTED}).encode(),
            b'{"result": {"canceled": true, "cancel_reason": 7}}',
        ):
            self.assertIsNone(_token_needed(chunk), repr(chunk))

    def test_watch_rejected_token_is_retried_only_once(self):
        client = self._client()
        first, second = _stream(_REJECTED), _stream(_REJECTED)
        mock_session = self._session(
            client,
            {
                self.AUTH_URL: [
                    _response(body={'token': 'tok1'}),
                    _response(body={'token': 'tok2'}),
                ],
                self.WATCH_URL: [first, second],
            },
        )
        self.assertRaises(
            exc.InvalidAuthTokenError, Watcher, client, 'foo', lambda e: None
        )
        first.close.assert_called_once_with()
        second.close.assert_called_once_with()
        self.assertEqual(2, len(self._calls(mock_session, self.WATCH_URL)))

    def test_token_rejected_unexpected_message(self):
        for chunk in (
            b'not json',
            b'null',
            b'"not a dict"',
            b'true',
            b'{"error": {"message": "not a watch response"}}',
            b'{"result": null}',
            b'{"result": "not a dict"}',
        ):
            self.assertFalse(_token_rejected(chunk), chunk)
        self.assertTrue(
            _token_rejected(json.dumps({'result': _REJECTED}).encode())
        )

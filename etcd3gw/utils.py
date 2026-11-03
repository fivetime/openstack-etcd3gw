#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

import base64
from collections.abc import Callable, Mapping
import functools
import sys
import types
from typing import Any, cast, TYPE_CHECKING, TypeAlias, TypeVar

import futurist
import requests
import requests.auth

from etcd3gw import exceptions
from etcd3gw.types import JSONValue

if TYPE_CHECKING:
    from etcd3gw.client import Etcd3Client

_T = TypeVar('_T')

bytes_types = (bytes, bytearray)

_EXCEPTIONS_BY_CODE: dict[int | None, type[exceptions.Etcd3Exception]] = {
    requests.codes['internal_server_error']: exceptions.InternalServerError,
    requests.codes['service_unavailable']: exceptions.ConnectionFailedError,
    requests.codes['request_timeout']: exceptions.ConnectionTimeoutError,
    requests.codes['gateway_timeout']: exceptions.ConnectionTimeoutError,
    requests.codes['precondition_failed']: exceptions.PreconditionFailedError,
    requests.codes['unauthorized']: exceptions.InvalidAuthTokenError,
}


def _encode(data: str | bytes | bytearray) -> str:
    """Encode the given data using base-64

    :param data:
    :return: base-64 encoded string
    """
    if not isinstance(data, (bytes, bytearray)):
        data = str(data).encode("latin-1")
    return base64.b64encode(data).decode("utf-8")


def _decode(data: str | bytes | bytearray) -> bytes:
    """Decode the base-64 encoded string

    :param data:
    :return: decoded data
    """
    if not isinstance(data, (bytes, bytearray)):
        data = str(data).encode("latin-1")
    return base64.b64decode(data.decode("utf-8"))


def _increment_last_byte(data: str | bytes | bytearray) -> str:
    """Get the last byte in the array and increment it

    :param bytes_string:
    :return:
    """
    if not isinstance(data, (bytes, bytearray)):
        if isinstance(data, str):
            data = data.encode('utf-8')
        else:
            data = str(data).encode("latin-1")
    s = bytearray(data)
    s[-1] = s[-1] + 1
    return bytes(s).decode()


DEFAULT_TIMEOUT: int = 30
LOCK_PREFIX: str = '/locks/'


def _import_module(import_str: str) -> types.ModuleType:
    """Import a module."""
    __import__(import_str)
    return sys.modules[import_str]


def _try_import(
    import_str: str, default: types.ModuleType | None = None
) -> types.ModuleType | None:
    """Try to import a module and if it fails return default."""
    try:
        return _import_module(import_str)
    except ImportError:
        return default


# These may or may not exist; so carefully import them if we can...
_eventlet: types.ModuleType | None = _try_import('eventlet')
_patcher: types.ModuleType | None = _try_import('eventlet.patcher')

Executor: TypeAlias = (
    futurist.ThreadPoolExecutor | futurist.GreenThreadPoolExecutor
)


def _get_threadpool_executor() -> type[Executor]:
    if (
        _eventlet is not None
        and _patcher is not None
        and _patcher.is_monkey_patched('thread')
    ):
        return futurist.GreenThreadPoolExecutor

    return futurist.ThreadPoolExecutor


def _post(
    session: requests.Session,
    url: str,
    *,
    json: Mapping[str, object] | None = None,
    data: str | bytes | None = None,
    auth: requests.auth.AuthBase | None = None,
    timeout: float | None = None,
    stream: bool = False,
) -> requests.Response:
    """HTTP POST, raising etcd3gw exceptions for failed requests

    :return: the response, which has a 200 status
    """
    try:
        resp = session.post(
            url,
            data=data,
            json=cast(JSONValue, json),
            timeout=timeout,
            auth=auth,
            stream=stream,
        )
    except requests.exceptions.Timeout as ex:
        raise exceptions.ConnectionTimeoutError(str(ex))
    except requests.exceptions.ConnectionError as ex:
        raise exceptions.ConnectionFailedError(str(ex))

    if resp.status_code in _EXCEPTIONS_BY_CODE:
        raise _EXCEPTIONS_BY_CODE[resp.status_code](resp.text, resp.reason)

    if resp.status_code != requests.codes['ok']:
        raise exceptions.Etcd3Exception(resp.text, resp.reason)

    return resp


class _TokenAuth(requests.auth.AuthBase):
    """Attach an etcd auth token to a request."""

    def __init__(self, token: str) -> None:
        self.token = token

    def __call__(
        self, r: requests.PreparedRequest
    ) -> requests.PreparedRequest:
        r.headers['Authorization'] = self.token
        return r


def _retry_on_auth_failure(func: Callable[..., _T]) -> Callable[..., _T]:
    """Send the client's auth token, replacing it once if etcd rejects it

    The decorated function takes the client as its first argument and
    passes the ``auth`` keyword argument it is given on to requests (None
    if the client has no credentials). If it raises InvalidAuthTokenError
    for a token, a new token is requested and it is called once more.
    """

    @functools.wraps(func)
    def wrapper(client: 'Etcd3Client', *args: Any, **kwargs: Any) -> _T:
        token = client._get_token()
        auth = _TokenAuth(token) if token is not None else None
        try:
            return func(client, *args, auth=auth, **kwargs)
        except exceptions.InvalidAuthTokenError:
            if token is None:
                raise
            token = client._get_token(rejected_token=token)
            assert token is not None
            return func(client, *args, auth=_TokenAuth(token), **kwargs)

    return wrapper

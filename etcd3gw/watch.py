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

from __future__ import annotations

from collections.abc import Callable, Iterator
import itertools
import json
import socket
from typing import Any, Literal, TYPE_CHECKING, TypedDict, cast
import warnings

import requests
import requests.auth

from etcd3gw import exceptions
from etcd3gw.types import Event
from etcd3gw.types import WatchCreateRequest
from etcd3gw.types import WatchRequest
from etcd3gw.types import WatchResponse
from etcd3gw.utils import _AUTH_OLD_REVISION
from etcd3gw.utils import _decode
from etcd3gw.utils import _encode
from etcd3gw.utils import _get_threadpool_executor
from etcd3gw.utils import _post
from etcd3gw.utils import _retry_on_auth_failure
from etcd3gw.utils import _USER_EMPTY

if TYPE_CHECKING:
    from etcd3gw import client as _client_module


class _WatchStreamChunk(TypedDict):
    """Outer envelope for a single chunk in the gRPC-gateway watch stream."""

    result: WatchResponse


def _watch(
    chunks: Iterator[bytes],
    callback: Callable[[Event], None],
) -> None:
    for line in chunks:
        decoded_line = line.decode('utf-8')
        # Skip a possible empty line (only "\n")
        # https://bugs.launchpad.net/python-etcd3gw/+bug/2072492
        if not decoded_line.strip():
            continue
        chunk = cast(_WatchStreamChunk, json.loads(decoded_line))
        result = chunk['result']
        if 'created' in result:
            if result['created']:
                continue
            else:
                raise Exception('Unable to create watch')
        if 'events' in result:
            for event in result['events']:
                event['kv']['key'] = _decode(event['kv']['key'])
                if 'value' in event['kv']:
                    event['kv']['value'] = _decode(event['kv']['value'])
                callback(event)


def _cancel_reason(chunk: bytes) -> str | None:
    """Why a watch stream chunk cancels the watch, None if it does not"""
    try:
        result = json.loads(chunk.decode('utf-8'))['result']
    except (ValueError, KeyError, TypeError):
        return None
    if not isinstance(result, dict) or not result.get('canceled'):
        return None
    reason = result.get('cancel_reason', '')
    return reason if isinstance(reason, str) else ''


def _token_rejected(chunk: bytes) -> bool:
    """Whether a watch stream chunk reports a rejected auth token.

    etcd answers a watch created with an invalid or expired token with a
    successful response whose first message cancels the watch.
    """
    return 'Unauthenticated' in (_cancel_reason(chunk) or '')


def _token_needed(chunk: bytes) -> str | None:
    """The error of a watch stream chunk that asks for a new auth token

    As for a rejected token, etcd cancels the watch in its first message
    when the request had no token and authentication is enabled, or had
    one issued before a user or role was changed. The cancel reason ends
    with the message such a request gets from the other calls.
    """
    reason = _cancel_reason(chunk) or ''
    for message in (_USER_EMPTY, _AUTH_OLD_REVISION):
        if reason.endswith(message):
            return message
    return None


@_retry_on_auth_failure
def _create(
    client: _client_module.Etcd3Client,
    create_request: WatchRequest,
    *,
    auth: requests.auth.AuthBase | None = None,
) -> tuple[requests.Response, Iterator[bytes]]:
    """Create a watch: the response and its stream of chunks

    If the client has credentials, the stream's first message is read
    here: etcd accepts a watch whose token it refuses, or that lacks the
    token it needs, and cancels it in that message. The exception raised
    for it lets the token be replaced rather than leaving a watch that
    never sees events.
    """
    response = _post(
        client.session,
        client.get_url('/watch'),
        json=create_request,
        auth=auth,
        stream=True,
    )
    chunks = response.iter_content(chunk_size=None, decode_unicode=False)
    if client._username is None:
        return response, chunks

    first = next((c for c in chunks if c.strip()), b'')
    if _token_rejected(first):
        response.close()
        raise exceptions.InvalidAuthTokenError(
            first.decode('utf-8', 'replace'), 'watch canceled'
        )
    message = _token_needed(first)
    if message is not None:
        response.close()
        # The body etcd answers the other calls with for this error
        raise exceptions.Etcd3Exception(
            json.dumps({'code': 3, 'message': message}), 'watch canceled'
        )
    return response, itertools.chain([first], chunks)


class Watcher:
    def __init__(
        self,
        client: _client_module.Etcd3Client,
        key: str | bytes,
        callback: Callable[[Event], None],
        *,
        start_revision: int | None = None,
        progress_notify: bool | None = None,
        filters: list[Literal['NOPUT', 'NODELETE']] | None = None,
        prev_kv: bool | None = None,
        range_end: str | None = None,
        watch_id: int | None = None,
        fragment: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Create a watcher for the given key or range.

        See ``WatchCreateRequest`` in
        https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
        for the full field definitions.

        :param client: etcd client
        :param key: key to watch
        :param callback: callable invoked for each watch event
        :param start_revision: revision to watch from
        :param progress_notify: get periodic progress notifications if no
            events are received
        :param filters: filter types (``"NOPUT"`` or ``"NODELETE"``);
            requires etcd >= 3.1
        :param prev_kv: return the previous key-value on event;
            requires etcd >= 3.1
        :param range_end: end of the range to watch (key is the start)
        :param watch_id: ID to assign to this watcher; 0 means auto-assign
            (etcd >= 3.4)
        :param fragment: split large watch responses into multiple smaller
            responses (etcd >= 3.4)
        """
        create_watch: WatchCreateRequest = {'key': _encode(key)}

        if start_revision is not None:
            create_watch['start_revision'] = start_revision
        if progress_notify is not None:
            create_watch['progress_notify'] = progress_notify
        if filters is not None:
            create_watch['filters'] = filters
        if prev_kv is not None:
            create_watch['prev_kv'] = prev_kv
        if range_end is not None:
            create_watch['range_end'] = _encode(range_end)
        if watch_id is not None:
            create_watch['watch_id'] = watch_id
        if fragment is not None:
            create_watch['fragment'] = fragment

        if kwargs:
            # TODO(stephenfin): Remove this warning and the kwargs argument
            # from here and all callers in a future version
            warnings.warn(
                "Found unknown argument. This is either a bug in the caller "
                "or a bug/missing feature in etcd3gw.",
                DeprecationWarning,
            )

        create_request: WatchRequest = {"create_request": create_watch}
        self._response, chunks = _create(client, create_request)

        clazz = _get_threadpool_executor()
        self._executor = clazz(max_workers=2)
        self._executor.submit(_watch, chunks, callback)

    def stop(self) -> None:
        try:
            s = socket.fromfd(
                self._response.raw._fp.fileno(),
                socket.AF_INET,
                socket.SOCK_STREAM,
            )
            s.shutdown(socket.SHUT_RDWR)
            s.close()
        except Exception:  # noqa: S110
            pass
        self._response.connection.close()
        self._executor.shutdown(wait=False)

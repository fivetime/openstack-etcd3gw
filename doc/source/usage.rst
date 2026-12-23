========
Usage
========

You can find examples in ``etcd3gw/examples`` and look at ``etcd3gw/client.py``.

Basic usage example::

    from etcd3gw.client import Etcd3Client

    client = Etcd3Client(host='localhost', port=2379)

    # Put key
    client.put(key='foo', value='bar')

    # Get key
    client.get(key='foo')

    # Get all keys
    client.get_all()


    # Create lease and use it
    lease = client.lease(ttl=100)

    client.put(key='foo', value='bar', lease=lease)

    # Get lease keys
    lease.keys()

    # Refresh lease
    lease.refresh()


    # Use watch
    watcher, watch_cancel = client.watch(key='KEY')

    for event in watcher: # blocks until event comes, cancel via watch_cancel()
        print(event)
        # modify event: {'kv': {'mod_revision': '8', 'version': '3', 'value': 'NEW_VAL', 'create_revision': '2', 'key': 'KEY', 'lease': '7587847878767953426'}}


Authentication
--------------

If etcd has authentication enabled, pass a user name and password::

    client = Etcd3Client(host='localhost', port=2379,
                         username='alice', password='secret')

The password can be kept in a file instead, which is read each time the
client requests a token::

    client = Etcd3Client(host='localhost', port=2379,
                         username='alice',
                         password_file='/etc/myapp/etcd-password')

The client requests an auth token before its first request and requests a
new one when etcd rejects the token as invalid or expired. A watch that is
already running keeps working after its token expires.

``etcd3gw.exceptions.AuthenticationFailedError`` is raised when etcd does not
accept the credentials.

If authentication is not enabled on the server, the client logs a warning and
sends its requests without a token, as etcd's own client does. Credentials can
therefore be given to the clients first and authentication enabled on the
server afterwards: the client requests a token when etcd first refuses a
request for the lack of one. Until then nothing checks the credentials.

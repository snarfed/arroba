arroba
------

Python implementation of `Bluesky <https://blueskyweb.xyz/>`__
`PDS <https://atproto.com/guides/data-repos>`__ and `AT
Protocol <https://atproto.com/specs/atp>`__, including data repository,
Merkle search tree, and `XRPC
methods <https://atproto.com/lexicons/com-atproto-sync>`__.

You can build your own PDS on top of arroba with just a few lines of
Python and run it in any WSGI server. You can build a more involved PDS
with custom logic and behavior. Or you can build a different ATProto
service, eg an `AppView, relay (née
BGS) <https://blueskyweb.xyz/blog/5-5-2023-federation-architecture>`__,
or something entirely new!

Install `from PyPI <https://pypi.org/project/arroba/>`__ with
``pip install arroba``.

*Arroba* is the Spanish word for the `@
character <https://en.wikipedia.org/wiki/At_sign>`__ (“at sign”).

License: This project is placed in the public domain. You may also use
it under the `CC0
License <https://creativecommons.org/publicdomain/zero/1.0/>`__.

- `Usage <#usage>`__
- `Overview <#overview>`__
- `Configuration <#configuration>`__
- `Docs <https://arroba.readthedocs.io/>`__
- `Changelog <#changelog>`__
- `Release instructions <#release-instructions>`__

Usage
-----

Here’s minimal example code for a multi-repo PDS on top of arroba and
`Flask <https://flask.palletsprojects.com/>`__:

.. code:: py

   from flask import Flask
   from google.cloud import ndb
   from lexrpc.flask_server import init_flask

   from arroba import server
   from arroba.datastore_storage import DatastoreStorage
   from arroba.firehose import send_events

   # for Google Cloud Datastore
   ndb_client = ndb.Client()

   server.storage = DatastoreStorage(ndb_client=ndb_client)
   server.repo.callback = lambda _: send_events()  # to subscribeRepos

   app = Flask('my-pds')
   init_flask(server.server, app)

   def ndb_context_middleware(wsgi_app):
       def wrapper(environ, start_response):
           with ndb_client.context():
               return wsgi_app(environ, start_response)
       return wrapper

   app.wsgi_app = ndb_context_middleware(app.wsgi_app)

See `app.py <https://github.com/snarfed/arroba/blob/main/app.py>`__
for a more comprehensive example, including a CORS handler for
``OPTIONS`` preflight requests and a catch-all ``app.bsky.*`` XRPC
handler that proxies requests to the AppView.

Overview
--------

Arroba consists of these parts:

- **Data structures**:

  - `Repo <https://arroba.readthedocs.io/en/stable/source/arroba.html#arroba.repo.Repo>`__
  - `MST <https://arroba.readthedocs.io/en/stable/source/arroba.html#arroba.mst.MST>`__
    (Merkle search tree)

- **Storage**:

  - `Storage <https://arroba.readthedocs.io/en/stable/source/arroba.html#arroba.storage.Storage>`__
    abstract base class
  - `DatastoreStorage <https://arroba.readthedocs.io/en/stable/source/arroba.html#arroba.datastore_storage.DatastoreStorage>`__
    (uses `Google Cloud
    Datastore <https://cloud.google.com/datastore/docs/>`__)
  - `TODO: filesystem
    storage <https://github.com/snarfed/arroba/issues/5>`__

- **XRPC handlers**:

  - `com.atproto.repo <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.xrpc_repo>`__
  - `com.atproto.server <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.xrpc_server>`__
  - `com.atproto.sync <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.xrpc_sync>`__

- **Utilities**:

  - `did <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.did>`__:
    create and resolve
    `did:plc <https://atproto.com/specs/did-plc>`__\ s,
    `did:web <https://w3c-ccg.github.io/did-method-web/>`__\ s, and
    `domain handles <https://atproto.com/specs/handle>`__
  - `diff <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.diff>`__:
    find the deterministic minimal difference between two
    `MST <https://arroba.readthedocs.io/en/stable/source/arroba.html#arroba.mst.MST>`__\ s
  - `util <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.util>`__:
    miscellaneous utilities for
    `TIDs <https://atproto.com/specs/record-key#record-key-type-tid>`__,
    `AT URIs <https://atproto.com/specs/at-uri-scheme>`__, `signing and
    verifying
    signatures <https://atproto.com/specs/repository#commit-objects>`__,
    `generating
    JWTs <https://atproto.com/specs/xrpc#inter-service-authentication-temporary-specification>`__,
    encoding/decoding, and more

Configuration
-------------

Configure arroba with these environment variables:

- ``APPVIEW_HOST``, default ``api.bsky-sandbox.dev``
- ``RELAY_HOST``, default ``bgs.bsky-sandbox.dev``
- ``PLC_HOST``, default ``plc.bsky-sandbox.dev``
- ``PDS_HOST``, where you’re running your PDS

Optional, only used in
`com.atproto.repo <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.xrpc_repo>`__,
`.server <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.xrpc_server>`__,
and
`.sync <https://arroba.readthedocs.io/en/stable/source/arroba.html#module-arroba.xrpc_sync>`__
XRPC handlers:

- ``ENCRYPTED_PROPERTY_KEY``, base64-encoded AES-256-GCM key for
  encrypting signing and recovery keys in the datastore. Generate with:
  \`py import base64 from cryptography.hazmat.primitives.ciphers.aead
  import AESGCM

  key_bytes = AESGCM.generate_key(bit_length=256)
  print(base64.b64encode(key_bytes)) \``\`

- ``REPO_TOKEN``, static token to use as both ``accessJwt`` and
  ``refreshJwt``, defaults to contents of ``repo_token`` file. Not
  required to be an actual JWT. If not set, XRPC methods that require
  auth will return HTTP 501 Not Implemented.

- ``ROLLBACK_WINDOW``, number of events to serve in the
  `subscribeRepos`` rollback
  window <https://atproto.com/specs/event-stream#sequence-numbers>`__,
  as an integer. Defaults to 50k.

- ``PRELOAD_WINDOW``, number of events to preload into the
  `subscribeRepos`` rollback
  window <https://atproto.com/specs/event-stream#sequence-numbers>`__ at
  startup, as an integer. Defaults to 4k.

- ``SUBSCRIBE_REPOS_BATCH_DELAY``, minimum time to wait between
  datastore queries in ``com.atproto.sync.subscribeRepos``, in seconds,
  as a float. Defaults to 0 if unset.

- ``SUBSCRIBE_REPOS_SKIPPED_SEQ_WINDOW``, number of sequence numbers to
  wait before skipping emitting a missing one over the firehose.
  Defaults to 300, ie 5 minutes at 1qps emitted events.

- ``SUBSCRIBE_REPOS_SKIPPED_SEQ_DELAY``, seconds to wait before skipping
  emitting a missing sequence number over the firehose. Defaults to 120,
  ie 2 minutes.

- ``BLOB_MAX_BYTES``, maximum allowed size of blobs, in bytes. Defaults
  to 100MB.

- ``BLOB_REFETCH_DAYS``, how often in days to refetch remote URL-based
  blobs datastore to check that they’re still serving. May be integer or
  float. Defaults to 7. These re-fetches happen on demand, during
  ``com.atproto.sync.getBlob`` requests.

- ``BLOB_REFETCH_TYPES``, comma-separated list of MIME types (without
  subtypes, ie the part after ``/``) to refetch blobs for. Defaults to
  ``image``.

- ``MEMCACHE_SEQUENCE_BATCH``, integer, size of batch of sequence
  numbers to allocate from ``AtpSequence`` into memcache. Defaults to
  1000.

- ``MEMCACHE_SEQUENCE_BUFFER``, integer, how close we should let
  memcache get to the current max allocated sequence number in
  ``AtpSequence`` before we allocate a new batch. Defaults to 100.

- ``SUPPORTED_COLLECTIONS``, comma-separated list of AT Protocol
  collection NSIDs. If set, ``com.atproto.repo.listRecords`` returns an
  empty response for collections not in this list, and
  ``com.atproto.repo.describeRepo`` includes this list in its response.
  If unset, no filtering is applied.

- ``DISABLE_GETREPO``, boolean (true if set to any value), whether to
  disable the ``getRepo`` XRPC call entirely for repos older than 12h.

- ``GETREPO_TOKEN``, string, allows ``getRepo`` calls if the bearer
  token in the ``Authorization`` header matches. Requires Flask.

.. raw:: html

   <!-- Only used in app.py:
   * `REPO_DID`, repo user's DID, defaults to contents of `repo_did` file
   * `REPO_HANDLE`, repo user's domain handle, defaults to `did:plc:*.json` file
   * `REPO_PASSWORD`, repo user's password, defaults to contents of `repo_password` file
   * `REPO_PRIVKEY`, repo user's private key in PEM format, defaults to contents of `privkey.pem` file
   -->

Changelog
---------

3.2 - 2026-12-26
~~~~~~~~~~~~~~~~

*Breaking changes:*

- ``server``:

  - ``authorize``: change ``writes`` arg to ``perms``, a sequence of
    ``permissions.Repo``/``Rpc``/``Blob``. Allow ``did=None`` for
    requests that don’t target a specific repo, eg ``uploadBlob``.

*Non-breaking changes:*

- ``permissions``:

  - Add `blob <https://atproto.com/specs/permission#blob>`__
    support.
  - Fix parsing scopes without query parameters, eg ``repo:*``, in
    Python 3.9 and 3.10.
  - ``allows``: ``transition:generic`` no longer includes Bluesky chat,
    ie ``chat.bsky.*`` methods.

- ``xrpc_repo``:

  - ``getRecord``, ``listRecords``: optimize, don’t re-encode records to
    compute their CIDs.
  - ``uploadBlob``: enforce ``blob`` OAuth scopes.
  - ``importRepo``: return HTTP 400 on truncated or empty CAR input
    instead of crashing.

- ``storage``:

  - ``Storage.commit``: if all writes are no-op updates, don’t commit.
    Instead, return the repo’s existing head commit, and pass the
    allocated sequence number to the callback as ``lost_seq``.

- ``firehose``:

  - ``subscribeRepos``: populate ``since`` in ``#commit`` events with
    the previous commit’s rev.
  - ``Collector``: if preloading the rollback window fails at startup,
    eg because memcache is down or was flushed, retry instead of dying.

- ``datastore_storage``:

  - ``AtpRemoteBlob.get_or_create``: store ``mime_type`` lower case,
    without parameters, eg ``image/png`` for
    ``Image/PNG; charset=binary``.
  - ``AtpRemoteBlob.get_or_create``: if the connection drops while we’re
    reading the blob’s body, refetch it next time instead of never
    trying again.

- ``xrpc_proxy``:

  - Fix crash when the upstream response has no ``Content-Type``.
  - Use webutil’s user agent, configurable with
    ``webutil.util.set_user_agent``.

- ``util``:

  - ``sign``: if the object already has a ``sig`` field, drop it before
    signing. Previously, the resulting signature was invalid.

.. _section-1:

3.1 - 2026-10-18
~~~~~~~~~~~~~~~~

- Add `service
  proxying <https://atproto.com/specs/xrpc#service-proxying>`__ in new
  ``xrpc_proxy`` module. Pass ``xrpc_proxy.handler`` to lexrpc’s new
  ``flask_server.init_flask`` ``fallback`` kwarg to proxy methods you
  don’t implement using `service
  auth <https://atproto.com/specs/xrpc#inter-service-authentication-temporary-specification>`__.
  Includes
  `read-after-write <https://atproto.com/guides/writing-data#read-after-write>`__
  for the user’s own new posts, profile, likes, and reposts in a number
  of ``app.bsky.*`` methods.
- Add ``com.atproto.identity.resolveHandle`` in new ``xrpc_identity``
  module.
- Add ``app.bsky.actor.getPreferences`` and ``putPreferences`` stubs in
  new ``xrpc_actor`` module.
- Add new ``permissions`` module for parsing, checking, and describing
  `OAuth permission scopes <https://atproto.com/specs/permission>`__.
  Supports ``repo`` and ``rpc`` resources and ``atproto`` and
  ``transition:generic`` scopes.
- ``server``:

  - Allow records with missing or unknown lexicons, ie pass lexrpc’s new
    ``require_lexicons=False``.
  - Add new ``authenticate`` global function which clients can override
    to authenticate requests. It returns a ``(DID, OAuth scopes)``
    tuple. The default implementation, ``global_token_auth``, checks
    ``$REPO_TOKEN`` and returns ``(ALL_REPOS, ALL_SCOPES)``.
  - Add new ``authorize`` function, which checks whether the current
    request is allowed to do one or more writes.

- ``xrpc_repo``:

  - Implement ``applyWrites``. All writes are committed atomically, in a
    single commit.
  - ``createRecord``, ``putRecord``, ``deleteRecord``, ``applyWrites``:
    enforce ``repo`` OAuth scopes. ``importRepo``: require the
    ``$REPO_TOKEN`` global token, since we don’t support the
    ``account:repo`` scope yet.
  - ``describeRepo``: return the collections actually in the repo, even
    if ``SUPPORTED_COLLECTIONS`` is set.
    (`#87 <https://github.com/snarfed/arroba/issues/87>`__)
  - ``createRecord``, ``getRecord``, ``deleteRecord``, ``putRecord``:
    enforce ``SUPPORTED_COLLECTIONS`` env var if set.
  - ``getRecord``: remove fallback to AppView for records not found
    locally.
  - ``getRecord``: raise named ``RecordNotFound`` error..
  - ``getRecord``, ``listRecords``: return native ``CID``\ s and
    ``bytes`` instead of ATProto-flavored JSON. lexrpc’s
    ``flask_server`` now encodes them.

- ``xrpc_sync``:

  - ``subscribeRepos``: add missing required ``tooBig`` field to emitted
    events.
  - ``getRecord``: raise named ``RecordNotFound`` error..

- ``storage``:

  - ``Storage``: add ``read_writes_since``.

- ``util``:

  - Move ``Action`` here from ``storage`` and ``Write`` here from
    ``repo``. ``storage.Action`` and ``repo.Write`` are kept as aliases.

- ``datastore_storage``:

  - ``DatastoreStorage.read_blocks_by_seq``: fix bug where an abandoned
    generator, eg from a disconnected ``subscribeRepos`` client, could
    clobber an unrelated thread’s ndb context.
  - ``AtpRemoteBlob``:

    - Bump video limits up to `300MB and 10
      minutes <https://bsky.app/profile/bsky.app/post/3mtwf7gxkwc2r>`__.
    - ``get_or_create``: add ``content`` and ``mime_type`` kwargs, for
      creating blobs from contents we already have, without fetching
      them.
    - Add ``set_content``.
    - Add ``remote_id`` property.

- ``did``

  - ``plc_operation_to_did_doc``: return ``type: Multikey``.

- ``diff``:

  - ``Diff.add_diff``: don’t assume all keys are shared between the two
    diffs.

- ``mst``:

  - ``deserialize_node_data``: fix bug where layer 0 child pointers got
    ``layer=None`` instead of ``layer=-1``.

- ``util``:

  - Add ``media_metadata``, extracted from
    ``AtpRemoteBlob.generate_metadata``.
  - ``service_jwt``: enforce `low-S
    signatures <https://atproto.com/specs/cryptography#ecdsa-signature-malleability>`__.
  - ``datetime_to_tid``, ``tid_to_datetime``: fix bug where they could
    be off by a microsecond, due to floating point error in the UNIX
    timestamp conversion.

.. _section-2:

3.0 - 2026-07-01
~~~~~~~~~~~~~~~~

*Breaking changes:*

Encrypt signing and rotation keys in the datastore, in ``AtpRepo``
entities. The old non-encrypted properties have been removed. `See this
GitHub issue <https://github.com/snarfed/bridgy-fed/issues/794>`__ for
migration details.

*Non-breaking changes:*

- Add optional new ``SUPPORTED_COLLECTIONS`` environment variable, a
  comma-separated set of NSIDs.
- Add optional new ``GETREPO_TOKEN`` environment variable, allows
  authenticated requests when ``getRepo`` is disabled.
- Add SSRF protection to all outgoing HTTP requests via
  `requests-hardened <https://github.com/saleor/requests-hardened>`__.
- ``datastore_storage``:

  - ``read_blocks_by_seq``: set explicit 30s timeout on datastore query.
    Evidently, maybe, in rare cases, datastore queries can hang
    indefinitely if they don’t have an explicit timeout
    (`snarfed/bridgy-fed#2367 <https://github.com/snarfed/bridgy-fed/issues/2367>`__).
  - New ``read_many_raw`` method: bypasses ndb model instantiation and
    uses the raw Datastore gRPC stub directly for significantly faster
    bulk block reads in ``com.atproto.sync.getRepo``.
  - Change ``AtpBlock.decoded`` from DAG-JSON to decoded CBOR object.

- ``storage``: new ``read_many_raw`` base method with default fallback
  implementation.
- ``did``:

  - ``write_plc`` etc: add new optional ``new_rotation_key`` kwarg.
    Accept ``EllipticCurvePublicKey`` for ``signing_key`` as well as
    ``EllipticCurvePrivateKey``.
  - ``resolve_*``: thread safety bug fix for caches.

- ``com.atproto.sync.getRecord``: add the repo’s head commit block, use
  its CID as the CAR root.
- ``com.atproto.sync.getRepo``: drastically optimize, it’s 15-20x faster
  or more for large repos, and uses much less memory.

.. _section-3:

2.0 - 2026-02-07
~~~~~~~~~~~~~~~~

*Breaking changes:*

- When creating a new repo, the first commit is now always empty.
  ``Repo.create_from_commit`` has been removed; all repos should now be
  created with ``Repo.create``.
- Removed ``Repo.apply_writes``, ``format_commit``, ``apply_commit``,
  and ``writes_to_commit_ops``. Use the new ``Storage.commit`` method
  instead.
- If no sequence number has ever been allocated for a given NSID,
  ``Storage.last_seq`` now returns ``None``, and *does not* initialize
  the sequence.

*Non-breaking changes:*

- Add new feature to allocate sequence numbers from memcache,
  atomically, backed by the datastore in batches. Reduces datastore
  contention when writing commits at 5-10qps and higher. Enable by
  passing a ``MemcacheSequences`` to the ``DatastoreStorage``
  constructor; configure with the ``MEMCACHE_SEQUENCE_BUFFER`` and
  ``MEMCACHE_SEQUENCE_BATCH`` environment variables.
- Add new ``SUBSCRIBE_REPOS_SKIPPED_SEQ_WINDOW`` and
  ``SUBSCRIBE_REPOS_SKIPPED_SEQ_DELAY`` environment variables for
  ``subscribeRepos`` (firehose) serving.
- ``AtpRemoteBlob``:

  - Add ``repos`` property to track which repos have which blobs.
  - Switch image handling to pymediainfo, drop Pillow dependency.

- ``did``:

  - Add new ``rollback_plc`` function.
  - ``resolve_handle``: raise ``ValueError`` if the handle has an ``_``
    (underscore), since `Bluesky handles don’t allow
    them <https://atproto.com/specs/handle#handle-identifier-syntax>`__.

- ``firehose``:

  - Omit ``prevData`` in initial commits instead of setting it to
    ``null``. (It’s not a nullable field in ``subscribeRepos#commit``.)

- ``repo``:

  - Add ``lost_seq`` kwarg to repo callback for marking sequence numbers
    lost.

- ``storage``:

  - Add new abstract ``Sequences`` class and concrete subclasses
    ``MemorySequences``, ``DatastoreSequences``, and
    ``MemcacheSequences``.
  - Add new optional ``sequences`` kwarg to ``Storage`` and subclasses’
    constructors.

- ``xrpc_repo``:

  - ``describe_repo``: add ``app.bsky.graph.listblock``.

- ``xrpc_sync``:

  - ``get_blob``: periodically check remote blobs with HTTP GET requests
    to see if they’re still serving.
  - ``get_record``: include MST covering proof blocks for record.
  - Implement ``listBlobs``.
  - ``subscribeRepos``/``firehose``: handle uncaught exceptions and
    continue serving
    (`snarfed/bridgy-fed#2150 <https://github.com/snarfed/bridgy-fed/issues/2150>`__).

.. _section-4:

1.0 - 2025-09-13
~~~~~~~~~~~~~~~~

- Add server side support for `sync v1.1 aka inductive
  firehose <https://github.com/bluesky-social/proposals/tree/main/0006-sync-iteration>`__.
  ``xrpc_sync.subscribe_repos`` now includes covering proof blocks and
  new ``prev`` and ``prevData`` fields.
- ``MST``:

  - Add new ``cids_for_path``, ``add_covering_proofs`` methods.

- ``Repo``:

  - ``apply_writes``: skip no-op update operations where the new record
    value is the same as the existing stored record. (No-op updates are
    evidently illegal in ATProto.)
  - Emit `new ``#sync``
    event <https://github.com/bluesky-social/proposals/tree/main/0006-sync-iteration#staying-synchronized-sync-event-auto-repair-and-account-status>`__
    when a new repo is created.

- ``Storage``:

  - ``read_events_by_seq``: always include the MST root block in every
    commit event.

- ``DatastoreStorage``:

  - ``AtpRemoteBlob.get_or_create``: truncate URLs to 1500 characters.
  - Extract out new ``AtpRemoteBlob.generate_private_key`` method.
  - Optimize ``write_blocks`` to batch get and put.

- ``did``:

  - ``resolve_handle``: support ``did:web``\ s in the HTTPS
    ``/.well-known/atproto-did`` method.

- ``xrpc_sync``:

  - Drastically redesign ``subscribeRepos`` to unify event stream
    generation across all subscribers. This significantly improves
    scalability and reduces CPU and I/O to near constant, with minimal
    additional overhead per subscriber
    (`#52 <https://github.com/snarfed/arroba/issues/52>`__).

.. _section-5:

0.8 - 2025-03-13
~~~~~~~~~~~~~~~~

*Breaking changes:*

- ``repo``:

  - ``apply_commit``, ``apply_writes``: raise an exception if the repo
    is inactive.

- ``storage``:

  - ``create_repo``: remove ``signing_key`` and ``rotation_key`` kwargs,
    read them from input repo instead.
  - ``load_repo``: don’t raise an exception if the repo is tombstoned.

- ``datastore_storage``:

  - Stop storing ``AtpBlock.decoded`` in the datastore, it’s now just an
    in memory ``@property``.

- ``util``:

  - Rename ``TombstonedRepo`` to ``InactiveRepo``.

*Non-breaking changes:* \* ``datastore_storage``: \*
``DatastoreStorage``: \* Add new ``ndb_context_kwargs`` constructor
kwarg. \* ``apply_commit``: handle deactivated repos. \*
``create_repo``: propagate ``Repo.status`` into ``AtpRepo``. \*
``AtpRemoteBlob``: \* ``get_or_create``: drop datastore transaction. \*
Add ``width`` and ``height`` properties, populated for images and
videos, to be used in image/video embed ``aspectRatio``
(`snarfed/bridgy-fed#1571 <https://github.com/snarfed/bridgy-fed/issues/1571>`__).
\* Check video length, raise ``ValidationError`` on `videos over 3
minutes <https://bsky.app/profile/bsky.app/post/3lk26lxn6sk2u>`__. \*
``did``: \* Add new ``get_signing_key``, ``get_handle`` functions. \*
``create_plc``: remove trailing slash from
``services.atproto_pds.endpoint``. \* ``firehose``: \* Minimize lock
contention in subscriber threads, especially during merge and handoff
from pre-rollback to rollback
(`#75 <https://github.com/snarfed/arroba/issues/75>`__). \* ``storage``:
\* ``Storage``: add new ``write_blocks`` method, implement in
``MemoryStorage`` and ``DatastoreStorage``. \* ``xrpc_repo``: \*
``describe_server``: include all ``app.bsky`` collections and others
like ``chat.bsky.actor.declaration``; fetch and include DID doc. \*
Implement ``com.atproto.repo.importRepo``. \* ``xrpc_sync``: \*
``get_blob``: \* If we have more than one blob URL for the same CID,
serve the latest one
(`bridgy-fed#1650 <https://github.com/snarfed/bridgy-fed/issues/1650>`__.
\* Add HTTP ``Cache-Control`` to cache for 1h. \* ``list_repos``: \* Bug
fix: Use string TID for ``rev``, not integer sequence number. \* Bug
fix: don’t set status to ``null`` if the account is active.

.. _section-6:

0.7 - 2024-11-08
~~~~~~~~~~~~~~~~

*Breaking changes:*

- Add much more lexicon schema validation for records and XRPC method
  input, output, and parameters.
- ``storage``:

  - Switch ``Storage.write`` to return ``Block`` instead of ``CID``.

*Non-breaking changes:*

- ``did``:

  - Add new ``update_plc`` method.
  - ``create_plc``: add new ``also_known_as`` kwarg.
  - ``resolve_handle``: drop ``Content-Type: text/plain`` requirement
    for HTTPS method.

- ``mst``:

  - Add new optional ``start`` kwarg to ``load_all``.

- ``repo``:

  - `Emit new #identity and #account
    events <https://github.com/snarfed/bridgy-fed/issues/1119>`__ to
    ``subscribeRepos`` when creating new repos.

- ``storage``:

  - Add new ``deactivate_repo``, ``activate_repo``, and ``write_event``
    methods.
  - Add new optional ``repo`` kwarg to ``read_blocks_by_seq`` and
    ``read_events_by_seq`` to limit returned results to a single repo.

- ``datastore_storage``:

  - Add new ``max_size`` and ``accept_types`` kwarg to
    ``AtpRemoteBlob.get_or_create`` for the blob’s ``maxSize`` and
    ``accept`` parameters in its lexicon. If the fetched file doesn’t
    satisfy those constraints, raises ``lexrpc.ValidationError.``
  - ``DatastoreStorage.read_blocks_by_seq``: use strong consistency for
    datastore query. May fix occasional ``AssertionError`` when serving
    ``subscribeRepos``.

- ``xrpc_sync``:

  - Switch ``getBlob`` from returning HTTP 302 to 301.
  - Implement ``since`` param in ``getRepo``.
  - ``subscribeRepos``: wait up to 60s on a skipped sequence number
    before giving up and emitting it as a gap.

- ``util``:

  - ``service_jwt``: add new ``**claims`` parameter for additional JWT
    claims, eg
    `lxm <https://github.com/bluesky-social/atproto/discussions/2687>`__.

.. _section-7:

0.6 - 2024-06-24
~~~~~~~~~~~~~~~~

*Breaking changes:*

- ``datastore_storage``:

  - ``DatastoreStorage``: add new required ``ndb_client`` kwarg to
    constructor, used to get new context in lexrpc websocket
    subscription handlers that run server methods like
    ``subscribeRepos`` in separate threads
    (`snarfed/lexrpc#8 <https://github.com/snarfed/lexrpc/issues/8>`__).
  - ``DatastoreStorage.read_blocks_by_seq``: if the ndb context gets
    closed while we’re still running, log a warning and return. (This
    can happen in eg ``flask_server`` if the websocket client
    disconnects early.)
  - ``AtpRemoteBlob``: if the blob URL doesn’t return the
    ``Content-Type`` header, infer type from the URL, or fall back to
    ``application/octet-stream``
    (`bridgy-fed#1073 <https://github.com/snarfed/bridgy-fed/issues/1073>`__).

- ``did``:

  - Cache ``resolve_plc``, ``resolve_web``, and ``resolve_handle`` for
    6h, up to 5000 total results per call.

- ``storage``: rename ``Storage.read_commits_by_seq`` to
  ``read_events_by_seq`` for new account tombstone support.
- ``xrpc_sync``: rename ``send_new_commits`` to ``send_events``, ditto.
- ``xrpc_repo``: stop requiring auth for read methods: ``getRecord``,
  ``listRecords``, ``describeRepo``.

*Non-breaking changes:*

- ``did``:

  - Add ``HANDLE_RE`` regexp for handle validation.

- ``storage``:

  - Add new ``Storage.tombstone_repo`` method, implemented in
    ``MemoryStorage`` and ``DatastoreStorage``. `Used to delete
    accounts. <https://github.com/bluesky-social/atproto/discussions/2503#discussioncomment-9502339>`__
    (`bridgy-fed#783 <https://github.com/snarfed/bridgy-fed/issues/783>`__)
  - Add new ``Storage.load_repos`` method, implemented in
    ``MemoryStorage`` and ``DatastoreStorage``. Used for
    ``com.atproto.sync.listRepos``.

- ``util``:

  - ``service_jwt``: add optional ``aud`` kwarg.

- ``xrpc_sync``:

  - ``subscribeRepos``:

    - Add support for non-commit events, starting with account
      tombstones.
    - Add ``ROLLBACK_WINDOW`` environment variable to limit size of
      `rollback
      window <https://atproto.com/specs/event-stream#sequence-numbers>`__.
      Defaults to no limit.
    - For commits with create or update operations, always include the
      record block, even if it already existed in the repo beforehand
      (`snarfed/bridgy-fed#1016 <https://github.com/snarfed/bridgy-fed/issues/1016>`__).
    - Bug fix, populate the time each commit was created in ``time``
      instead of the current time
      (`snarfed/bridgy-fed#1015 <https://github.com/snarfed/bridgy-fed/issues/1015>`__).

  - Start serving ``getRepo`` queries with the ``since`` parameter.
    ``since`` still isn’t actually implemented, but we now serve the
    entire repo instead of returning an error.
  - Implement ``getRepoStatus`` method.
  - Implement ``listRepos`` method.
  - ``getRepo`` bug fix: include the repo head commit block.

- ``xrpc_repo``:

  - ``getRecord``: encoded returned records correctly as
    `ATProto-flavored
    DAG-JSON <https://atproto.com/specs/data-model>`__.

- ``xrpc_*``: return ``RepoNotFound`` and ``RepoDeactivated`` errors
  when appropriate
  (`snarfed/bridgy-fed#1083 <https://github.com/snarfed/bridgy-fed/issues/1083>`__).

.. _section-8:

0.5 - 2024-03-16
~~~~~~~~~~~~~~~~

- Bug fix: base32-encode TIDs in record keys, ``at://`` URIs, commit
  ``rev``\ s, etc. Before, we were using the integer UNIX timestamp
  directly, which happened to be the same 13 character length. Oops.
- Switch from ``BGS_HOST`` environment variable to ``RELAY_HOST``.
  ``BGS_HOST`` is still supported for backward compatibility.
- ``datastore_storage``:

  - Bug fix for ``DatastoreStorage.last_seq``, handle new NSID.
  - Add new ``AtpRemoteBlob`` class for storing “remote” blobs,
    available at public HTTP URLs, that we don’t store ourselves.

- ``did``:

  - ``create_plc``: strip padding from genesis operation signature (for
    `did-method-plc#54 <https://github.com/did-method-plc/did-method-plc/pull/54>`__,
    `atproto#1839 <https://github.com/bluesky-social/atproto/pull/1839>`__).
  - ``resolve_handle``: return None on bad domain, eg ``.foo.com``.
  - ``resolve_handle`` bug fix: handle ``charset`` specifier in HTTPS
    method response ``Content-Type``.

- ``util``:

  - ``new_key``: add ``seed`` kwarg to allow deterministic key
    generation.

- ``xrpc_repo``:

  - ``getRecord``: try to load record locally first; if not available,
    forward to AppView.

- ``xrpc_sync``:

  - Implement ``getBlob``, right now only based on “remote” blobs stored
    in ``AtpRemoteBlob``\ s in datastore storage.

.. _section-9:

0.4 - 2023-09-19
~~~~~~~~~~~~~~~~

- Migrate to `ATProto repo
  v3 <https://atproto.com/blog/repo-sync-update>`__. Specifically, the
  existing ``subscribeRepos`` sequence number is reused as the new
  ``rev`` field in commits.
  (`Discussion. <https://github.com/bluesky-social/atproto/discussions/1607>`__).
- Add new ``did`` module with utilities to create and resolve
  ``did:plc``\ s and resolve ``did:web``\ s.
- Add new ``util.service_jwt`` function that generates `ATProto
  inter-service
  JWTs <https://atproto.com/specs/xrpc#inter-service-authentication-temporary-specification>`__.
- ``Repo``:

  - Add new ``signing_key``/``rotation_key`` attributes. Generate store,
    and load both in ``datastore_storage``.
  - Remove ``format_init_commit``, migrate existing calls to
    ``format_commit``.

- ``Storage``:

  - Rename ``read_from_seq`` => ``read_blocks_by_seq`` (and in
    ``MemoryStorage`` and ``DatastoreStorage``), add new
    ``read_commits_by_seq`` method.
  - Merge ``load_repo`` ``did``/``handle`` kwargs into
    ``did_or_handle``.

- XRPCs:

  - Make ``subscribeRepos`` check storage for all new commits every time
    it wakes up.

    - As part of this, replace ``xrpc_sync.enqueue_commit`` with new
      ``send_new_commits`` function that takes no parameters.

  - Drop bundled ``app.bsky``/``com.atproto`` lexicons, use
    `lexrpc <https://lexrpc.readthedocs.io/>`__\ ’s instead.

.. _section-10:

0.3 - 2023-08-29
~~~~~~~~~~~~~~~~

Big milestone: arroba is successfully federating with the `ATProto
sandbox <https://atproto.com/blog/federation-developer-sandbox>`__! See
`app.py <https://github.com/snarfed/arroba/blob/main/app.py>`__ for the
minimal demo code needed to wrap arroba in a fully functional PDS.

- Add Google Cloud Datastore implementation of repo storage.
- Implement ``com.atproto`` XRPC methods needed to federate with
  sandbox, including most of ``repo`` and ``sync``.

  - Notably, includes ``subscribeRepos`` server side over websocket.

- …and much more.

.. _section-11:

0.2 - 2023-05-18
~~~~~~~~~~~~~~~~

Implement repo and commit chain in new Repo class, including pluggable
storage. This completes the first pass at all PDS data structures. Next
release will include initial implementations of the
``com.atproto.sync.*`` XRPC methods.

.. _section-12:

0.1 - 2023-04-30
~~~~~~~~~~~~~~~~

Initial release! Still very in progress. MST, Walker, and Diff classes
are mostly complete and working. Repo, commits, and sync XRPC methods
are still in progress.

Release instructions
--------------------

Here’s how to package, test, and ship a new release.

1.  Pull from remote to make sure we’re at head.
    ``sh  git checkout main  git pull``

2.  Run the unit tests.
    ``sh  source .venv/bin/activate.csh  python -m unittest discover  python -m unittest arroba/tests/hypothesis/*.py``

3.  Bump the version number in ``pyproject.toml`` and ``docs/conf.py``.
    ``git grep`` the old version number to make sure it only appears in
    the changelog. Change the current changelog entry in ``README.md``
    for this new version from *unreleased* to the current date.

4.  Build the docs. If you added any new modules, add them to the
    appropriate file(s) in ``docs/source/``. Then run
    ``./docs/build.sh``. Check that the generated HTML looks fine by
    opening ``docs/_build/html/index.html`` and looking around.

5.  

    .. code:: sh

       setenv ver X.Y
       git commit -am "release v$ver"

6.  Upload to `test.pypi.org <https://test.pypi.org/>`__ for testing.
    ``sh  uv build  twine upload -r pypitest dist/arroba-$ver.tar.gz dist/arroba-$ver-py3-none-any.whl``

7.  Install from test.pypi.org.
    ``sh  cd /tmp  python -m venv .venv  source .venv/bin/activate.csh  # make sure we force pip to use the uploaded version  pip uninstall arroba  'pip' install -i https://test.pypi.org/simple --extra-index-url https://pypi.org/simple arroba==$ver``

8.  Smoke test that the code trivially loads and runs. \`sh python

    from arroba import did did.resolve_handle(‘snarfed.org’) \``\`

9.  Tag the release in git. In the tag message editor, delete the
    generated comments at bottom, leave the first line blank (to omit
    the release “title” in github), put ``### Notable changes`` on the
    second line, then copy and paste this version’s changelog contents
    below it.
    ``sh  git tag -a v$ver --cleanup=verbatim  git push && git push --tags``

10. `Click here to draft a new release on
    GitHub. <https://github.com/snarfed/arroba/releases/new>`__ Enter
    ``vX.Y`` in the *Tag version* box. Leave *Release title* empty. Copy
    ``### Notable changes`` and the changelog contents into the
    description text box.

11. Upload to `pypi.org <https://pypi.org/>`__!
    ``sh  twine upload dist/arroba-$ver.tar.gz dist/arroba-$ver-py3-none-any.whl``

12. `Wait for the docs to build on Read the
    Docs <https://readthedocs.org/projects/arroba/builds/>`__, then
    check that they look ok.

13. On the `Versions
    page <https://readthedocs.org/projects/arroba/versions/>`__, check
    that the new version is active, If it’s not, activate it in the
    *Activate a Version* section.

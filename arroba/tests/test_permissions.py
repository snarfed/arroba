"""Unit tests for permissions.py."""
from ..permissions import (
    allows,
    Blob,
    describe,
    insufficient_scope,
    parse,
    Repo,
    Rpc,
    supported,
)
from ..storage import Action
from .testutil import TestCase


class PermissionsTest(TestCase):

    def test_parse(self):
        for scope, expected in (
            ('atproto', ()),
            ('transition:generic',
             (Repo(('*',)), Rpc(('*',), ('*',)), Blob(('*/*',)))),
            ('repo:*', (Repo(('*',)),)),
            ('repo:app.example.profile', (Repo(('app.example.profile',)),)),
            ('repo:app.example.profile?action=create&action=update&action=delete',
             (Repo(('app.example.profile',), tuple(Action)),)),
            ('repo?collection=app.example.profile&collection=app.example.post',
             (Repo(('app.example.profile', 'app.example.post')),)),
            ('repo:*?action=delete', (Repo(('*',), (Action.DELETE,)),)),
            ('repo?action=create&collection=app.example.post',
             (Repo(('app.example.post',), (Action.CREATE,)),)),
            ('repo:app.example%2Epost', (Repo(('app.example.post',)),)),
            ('repo?collection=app.example%2Epost&action=%64elete',
             (Repo(('app.example.post',), (Action.DELETE,)),)),
            ('repo:app.example.post?%61ction=create',
             (Repo(('app.example.post',), (Action.CREATE,)),)),
            ('rpc:app.example.moderation.createReport?aud=*',
             (Rpc(('app.example.moderation.createReport',), ('*',)),)),
            ('rpc:*?aud=did:web:ho.st%23svc', (Rpc(('*',), ('did:web:ho.st#svc',)),)),
            # an unencoded # parses the same way
            ('rpc:*?aud=did:web:ho.st#svc', (Rpc(('*',), ('did:web:ho.st#svc',)),)),
            ('rpc?lxm=*&aud=did:web:ho.st#svc', (Rpc(('*',), ('did:web:ho.st#svc',)),)),
            ('rpc?lxm=app.example.getFoo&lxm=app.example.getBar&aud=did:web:ho.st#svc',
             (Rpc(('app.example.getFoo', 'app.example.getBar'), ('did:web:ho.st#svc',)),)),
            ('blob:*/*', (Blob(('*/*',)),)),
            ('blob:image/*', (Blob(('image/*',)),)),
            ('blob:image%2Fpng', (Blob(('image/png',)),)),
            ('blob?accept=video/*&accept=text/html', (Blob(('video/*', 'text/html')),)),
            ('blob?accept=application/vnd.foo%2Bjson',
             (Blob(('application/vnd.foo+json',)),)),
        ):
            with self.subTest(scope=scope):
                self.assertEqual(expected, parse(scope))

    def test_parse_invalid(self):
        for scope in (
            '',
            'repo',
            'repo:',
            'repo?',
            'repo:?',
            'repo:&',
            'repo app.example.post',
            'repo:app.example.*',
            'repo:foo',
            'repo:app.example.post?collection=app.example.other',
            'repo:app.example.post?action=read',
            # case-sensitive
            'repo:app.example.post?action=CREATE',
            'repo:app.example.post?action=Delete',
            'REPO:app.example.post',
            'repo:app.example.post?action',
            'repo:app.example.post?foo=bar',
            'repo:app.example.québec',
            # percent-decoded once, not twice
            'repo:app.example%252Epost',
            'repo?collection=app.example%252Epost',
            'rpc',
            'rpc:',
            'rpc:app.example.getFoo',
            'rpc:app.example.*?aud=did:web:ho.st#svc',
            'rpc:app.example.getFoo?lxm=app.example.getBar&aud=did:web:ho.st#svc',
            'rpc:app.example.getFoo?aud=did:web:ho.st#svc&aud=*',
            'rpc:app.example.getFoo?aud=',
            'rpc:app.example.getFoo?aud=did:web:ho.st',
            'rpc:app.example.getFoo?aud=not-a-did#svc',
            'rpc:app.example.getFoo?aud=did:web:ho.st#svc&action=create',
            # too broad, https://atproto.com/specs/permission#rpc
            'rpc:*?aud=*',
            'blob',
            'blob:',
            'blob:*',
            'blob:image',
            'blob:image/',
            'blob:*/png',
            'blob:image/p*',
            'blob:image/png/x',
            'blob:image/png?accept=video/*',
            'blob:image/png?action=create',
            # we don't support these (yet)
            'transition:chat.bsky',
            'transition:email',
            'account:email',
            'identity:handle',
            'include:app.example.authFull',
            'resource:positional?key=val',
        ):
            with self.subTest(scope=scope):
                with self.assertRaises(ValueError):
                    parse(scope)

    def test_supported(self):
        self.assertEqual([], supported([]))
        self.assertEqual([
            'atproto',
            'repo:app.example.post',
            'rpc:app.example.getFoo?aud=did:web:ho.st#svc',
            'blob:image/*',
            'transition:generic',
        ], supported([
            'atproto',
            'repo:app.example.post',
            'identity:handle',
            'repo:app.example.*',
            'rpc:app.example.getFoo?aud=did:web:ho.st#svc',
            'rpc:*?aud=*',
            'blob:image/*',
            'blob:*',
            'transition:generic',
            'transition:email',
        ]))

    def test_allows(self):
        post_create = Repo(('app.example.post',), (Action.CREATE,))
        get_foo = Rpc(('app.example.getFoo',), ('did:web:ho.st#svc',))
        get_convo = Rpc(('chat.bsky.convo.getConvo',),
                        ('did:web:api.bsky.chat#bsky_chat',))
        png = Blob(('image/png',))

        for scopes, permission, expected in (
            ([], post_create, False),
            (['atproto'], post_create, False),
            (['atproto', 'transition:generic'], post_create, True),
            (['atproto', 'transition:generic'],
             Repo(('app.example.post',), (Action.DELETE,)), True),
            (['repo:*'], Repo(('app.example.post',), (Action.UPDATE,)), True),
            (['repo:app.example.post'], post_create, True),
            (['repo:app.example.post'],
             Repo(('app.example.post',), (Action.UPDATE,)), True),
            (['repo:app.example.post'],
             Repo(('app.example.post',), (Action.DELETE,)), True),
            (['repo:app.example.post'], Repo(('app.example.like',), (Action.CREATE,)),
             False),
            (['repo:app.example.post?action=create'], post_create, True),
            (['repo:app.example.post?action=create'],
             Repo(('app.example.post',), (Action.DELETE,)), False),
            (['repo:*?action=delete'],
             Repo(('app.example.post',), (Action.DELETE,)), True),
            (['repo:*?action=delete'], post_create, False),
            (['repo?collection=app.example.post&collection=app.example.like'],
             Repo(('app.example.like',), (Action.CREATE,)), True),
            (['repo:app.example.post?action=create',
              'repo:app.example.post?action=delete'],
             Repo(('app.example.post',), (Action.DELETE,)), True),

            ([], get_foo, False),
            (['atproto'], get_foo, False),
            (['atproto', 'transition:generic'], get_foo, True),
            (['rpc:app.example.getFoo?aud=did:web:ho.st#svc'], get_foo, True),
            (['rpc:*?aud=did:web:ho.st#svc'], get_foo, True),
            (['rpc:app.example.getFoo?aud=*'], get_foo, True),
            (['rpc:app.example.getBar?aud=did:web:ho.st#svc'], get_foo, False),
            (['rpc:app.example.getFoo?aud=did:web:other.ho.st%23svc'], get_foo, False),

            # transition:generic doesn't include Bluesky chat
            (['atproto', 'transition:generic'], get_convo, False),
            (['transition:generic'],
             Rpc(('Chat.Bsky.convo.getConvo',), ('did:web:ho.st#svc',)), False),
            (['transition:generic'],
             Rpc(('chat.bskyother.getFoo',), ('did:web:ho.st#svc',)), True),
            (['transition:generic', 'rpc:*?aud=did:web:api.bsky.chat%23bsky_chat'],
             get_convo, True),
            (['rpc:chat.bsky.convo.getConvo?aud=*'], get_convo, True),

            ([], png, False),
            (['atproto'], png, False),
            (['atproto', 'transition:generic'], png, True),
            (['blob:*/*'], png, True),
            (['blob:image/*'], png, True),
            (['blob:image/png'], png, True),
            (['blob:image/jpeg'], png, False),
            (['blob:video/*'], png, False),
            (['blob?accept=video/*&accept=image/png'], png, True),
            (['blob:image/*'], Blob(('imagefoo/png',)), False),

            # scopes for one resource don't allow another
            (['rpc:*?aud=did:web:ho.st#svc'], post_create, False),
            (['repo:*'], get_foo, False),
            (['repo:*'], png, False),
            (['blob:*/*'], post_create, False),

            # invalid and unsupported scopes are ignored
            (['repo:app.example.*'], post_create, False),
            (['rpc:*?aud=*'], get_foo, False),
            (['identity:handle'], post_create, False),
        ):
            with self.subTest(scopes=scopes, permission=permission):
                self.assertEqual(expected, allows(scopes, permission))

    def test_describe(self):
        for scope, expected in (
            ('atproto', ['Know which account is yours']),
            ('transition:generic', ['Create, update, and delete all records',
                                    'Make any non-chat requests to any service as you',
                                    'Upload any files']),
            ('repo:*', ['Create, update, and delete all records']),
            ('repo:app.example.post',
             ['Create, update, and delete app.example.post records']),
            ('repo:*?action=delete', ['Delete all records']),
            ('repo:app.example.post?action=create&action=update',
             ['Create and update app.example.post records']),
            ('repo?collection=app.example.post&collection=app.example.like&collection=app.example.repost',
             ['Create, update, and delete app.example.post, app.example.like, and app.example.repost records']),
            ('rpc:app.example.getFoo?aud=did:web:ho.st#svc',
             ['Make app.example.getFoo requests to ho.st as you']),
            ('rpc:*?aud=did:web:ho.st#svc',
             ['Make any requests to ho.st as you']),
            ('rpc:app.example.getFoo?aud=*',
             ['Make app.example.getFoo requests to any service as you']),
            ('rpc:app.example.getFoo?aud=did:plc:123abc%23svc_appview',
             ['Make app.example.getFoo requests to did:plc:123abc as you']),
            ('rpc?lxm=app.example.getFoo&lxm=app.example.getBar&aud=did:web:ho.st#svc',
             ['Make app.example.getFoo and app.example.getBar requests to ho.st as you']),
            ('blob:*/*', ['Upload any files']),
            ('blob:image/*', ['Upload image/* files']),
            ('blob?accept=video/*&accept=image/png', ['Upload video/* and image/png files']),
        ):
            with self.subTest(scope=scope):
                self.assertEqual(expected, describe(scope))

    def test_insufficient_scope(self):
        err = insufficient_scope(Repo(('app.example.post',), (Action.CREATE,)))
        self.assertEqual('insufficient_scope', err.name)
        self.assertEqual(403, err.status)
        self.assertEqual('Missing scope repo:app.example.post?action=create',
                         err.message)
        self.assertEqual({
            'WWW-Authenticate': 'DPoP error="insufficient_scope", error_description="Missing scope repo:app.example.post?action=create"',
        }, err.headers)

        err = insufficient_scope(Rpc(('app.example.getFoo',), ('did:web:ho.st#svc',)))
        self.assertEqual('Missing scope rpc:app.example.getFoo?aud=did:web:ho.st%23svc',
                         err.message)

        err = insufficient_scope(Blob(('image/png',)))
        self.assertEqual('Missing scope blob:image/png', err.message)

    def test_describe_invalid(self):
        with self.assertRaises(ValueError):
            describe('identity:handle')

"""Unit tests for util.py."""
import base64
from datetime import datetime, timedelta, timezone
from email.message import Message
from pathlib import Path
from unittest.mock import MagicMock, patch
from requests.cookies import extract_cookies_to_jar

import jwt
from multiformats import CID
from pymediainfo import MediaInfo
import requests
from webutil.testutil import NOW

from .. import util
from ..util import (
    at_uri,
    dag_cbor_cid,
    datetime_to_tid,
    next_tid,
    parse_at_uri,
    int_to_tid,
    media_metadata,
    service_jwt,
    sign,
    tid_to_datetime,
    tid_to_int,
    verify_sig,
)
from .testutil import TestCase


class UtilTest(TestCase):

    def test_action(self):
        self.assertEqual(['create', 'update', 'delete'], [str(a) for a in util.Action])

    def test_dag_cbor_cid(self):
        self.assertEqual(
            CID.decode('bafyreiblaotetvwobe7cu2uqvnddr6ew2q3cu75qsoweulzku2egca4dxq'),
            dag_cbor_cid({'foo': 'bar'}))

    def test_datetime_to_tid(self):
        self.assertEqual('3iom4o4g6u2l2', datetime_to_tid(NOW))

    def test_tid_to_datetime(self):
        self.assertEqual(NOW, tid_to_datetime('3iom4o4g6u2l2'))

    def test_datetime_tid_round_trip_keeps_microseconds(self):
        # these lost a microsecond back when the conversions went through a
        # float UNIX timestamp
        for dt in (datetime(1987, 1, 1, 0, 0, 0, 2525, tzinfo=timezone.utc),
                   datetime(2040, 1, 1, 0, 0, 0, 213, tzinfo=timezone.utc)):
            self.assertEqual(dt, tid_to_datetime(datetime_to_tid(dt)))

    def test_int_to_tid(self):
        self.assertEqual('22222222222l2', int_to_tid(0))
        self.assertEqual('2222222222222', int_to_tid(0, clock_id=0))
        self.assertEqual('2222222223el2', int_to_tid(42))
        self.assertEqual('3iom4o4g6u2l2',
                         int_to_tid(int(NOW.timestamp() * 1000 * 1000)))

    def test_tid_to_int(self):
        self.assertEqual(0, tid_to_int('22222222222l2'))
        self.assertEqual(0, tid_to_int('2222222222222'))
        self.assertEqual(42, tid_to_int('2222222223el2'))
        self.assertEqual(int(NOW.timestamp() * 1000 * 1000),
                         tid_to_int('3iom4o4g6u2l2'))

    def test_sign_and_verify(self):
        commit = {'foo': 'bar'}
        sign(commit, self.key)
        assert verify_sig(commit, self.key.public_key())

    def test_sign_replaces_existing_sig(self):
        for sig in None, b'old':
            with self.subTest(sig=sig):
                commit = sign({'foo': 'bar', 'sig': sig}, self.key)
                assert verify_sig(commit, self.key.public_key())

    def test_sign_low_s(self):
        # ECDSA picks a random nonce per signature, so S is high roughly half the time
        order = self.key.curve.group_order
        for i in range(20):
            sig = sign({'foo': 'bar'}, self.key)['sig']
            self.assertLessEqual(int.from_bytes(sig[32:], 'big'), order // 2)

    def test_verify_sig_error(self):
        with self.assertRaises(KeyError):
            self.assertFalse(verify_sig({'foo': 'bar'}, self.key.public_key()))

    def test_verify_sig_fail(self):
        self.assertFalse(verify_sig({'foo': 'bar', 'sig': 'nope'},
                                    self.key.public_key()))

    def test_next_tid(self):
        self.assertEqual('3iom4o4g6u2l2', next_tid())
        self.assertEqual('3iom4o4g6u3l2', next_tid())

    def test_at_uri(self):
        with self.assertRaises(AssertionError):
            at_uri(None, '', None)

        uri = at_uri('did:web:user.com', 'app.bsky.feed.post', 123)
        self.assertEqual('at://did:web:user.com/app.bsky.feed.post/123', uri)

    def test_parse_at_uri(self):
        for bad in None, '', 'http://foo':
            with self.assertRaises(ValueError):
                parse_at_uri(bad)

        for uri, expected in [
                ('at://did:foo/co.ll/123', ('did:foo', 'co.ll', '123')),
                ('at://did:foo/co.ll/', ('did:foo', 'co.ll', '')),
                ('at://did:foo', ('did:foo', '', '')),
        ]:
            self.assertEqual(expected, parse_at_uri(uri))

    def test_service_jwt(self):
        token = service_jwt('relay.local', 'did:web:user.com', self.key)
        decoded = jwt.decode(token, self.key, algorithms=['ES256K'],
                             audience='did:web:relay.local',
                             leeway=timedelta(weeks=9999))
        self.assertEqual({
            'alg': 'ES256K',
            'aud': 'did:web:relay.local',
            'exp': 1641093245,
            'iss': 'did:web:user.com',
        }, decoded)

    def test_service_jwt_aud(self):
        token = service_jwt('relay.local', 'did:web:user.com', self.key,
                            aud='did:plc:aud')
        decoded = jwt.decode(token, self.key, algorithms=['ES256K'],
                             audience='did:plc:aud',
                             leeway=timedelta(weeks=9999))
        self.assertEqual({
            'alg': 'ES256K',
            'aud': 'did:plc:aud',
            'exp': 1641093245,
            'iss': 'did:web:user.com',
        }, decoded)

    def test_service_jwt_low_s(self):
        # ECDSA picks a random nonce per signature, so S is high roughly half
        # the time
        order = self.key.curve.group_order
        for i in range(20):
            encoded = service_jwt('relay.local', 'did:web:x', self.key).split('.')[2]
            sig = base64.urlsafe_b64decode(encoded + '=' * (-len(encoded) % 4))
            self.assertLessEqual(int.from_bytes(sig[32:], 'big'), order // 2)

    def test_media_metadata_image(self):
        track = media_metadata(Path(__file__).with_name('keyboard.png').read_bytes())
        self.assertEqual((21, 12, None), (track.width, track.height, track.duration))

    def test_media_metadata_video(self):
        track = media_metadata(Path(__file__).with_name('video.mp4').read_bytes())
        self.assertEqual((1280, 720, 101), (track.width, track.height, track.duration))

    def test_media_metadata_audio(self):
        track = media_metadata(Path(__file__).with_name('sample.mp3').read_bytes())
        self.assertEqual((None, None), (track.width, track.height))
        # varies across MediaInfo versions
        self.assertAlmostEqual(3239, track.duration, delta=200)  # ms

    @patch.object(MediaInfo, 'parse', return_value=MagicMock(
        video_tracks=[MagicMock(width=123, height=456, duration='4740.000001')]))
    def test_media_metadata_string_float_duration(self, _):
        self.assertEqual(4740, media_metadata(b'xyz').duration)

    def test_media_metadata_not_media(self):
        self.assertIsNone(media_metadata(b'not media'))

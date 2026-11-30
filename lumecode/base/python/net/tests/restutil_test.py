"""
Copyright (C) 2023 Cascade Enrichment, LLC. All Rights Reserved.
You may not use, distribute, or modify this code without explicit
written permission from Cascade Enrichment.
"""

import unittest
from unittest.mock import patch
import datetime

# Import the module under test and its public classes
import lumecode.base.python.net.restutil as restutil
from lumecode.base.python.net.restutil import Credential, Backoff, Client


class TestCredential(unittest.TestCase):
    def test_init(self):
        _ = Credential(cred_type='token', cred='abc')
        _ = Credential(cred_type='ToKeN', cred='abc')
        with self.assertRaises(NotImplementedError):
            _ = Credential(cred_type='password', cred='abc')

    def test_token_header_string(self):
        cred = Credential(cred_type='token', cred='abc')
        self.assertEqual(str(cred), 'Token token=abc')

        # Manually override to invalid type to exercise error path
        cred = Credential(cred_type='token', cred='abc')
        cred.cred_type = 'password'
        with self.assertRaises(NotImplementedError):
            _ = str(cred)


class TestBackoff(unittest.TestCase):
    def test_init(self):
        backoff = Backoff(backoff_us=250000)
        self.assertEqual(backoff._backoff_us, 250000)
        self.assertEqual(backoff._original_backoff_us, 250000)

        backoff = Backoff(backoff_us=10000000)
        self.assertEqual(backoff._backoff_us, 10000000)
        self.assertEqual(backoff._original_backoff_us, 10000000)

        with self.assertRaises(ValueError):
            _ = Backoff(backoff_us=-5)
        with self.assertRaises(ValueError):
            _ = Backoff(backoff_us=0)

    def test_report_success_and_report_failure(self):
        backoff = Backoff(backoff_us=1)
        backoff.report_success()
        self.assertEqual(backoff._backoff_us, 1)

        backoff.report_failure()
        self.assertEqual(backoff._backoff_us, 2)
        backoff.report_failure()
        self.assertEqual(backoff._backoff_us, 4)
        backoff.report_failure()
        self.assertEqual(backoff._backoff_us, 8)

        backoff.report_success()
        self.assertEqual(backoff._backoff_us, 7)
        for _ in [1, 2, 3, 4]:
            backoff.report_success()
        self.assertEqual(backoff._backoff_us, 3)
        for _ in [1, 2, 3, 4]:
            backoff.report_success()
        self.assertEqual(backoff._backoff_us, 1)

    def test_wait(self):
        # See original comments for behavior explanation.
        tm = datetime.datetime.now()

        with patch('lumecode.base.python.net.restutil.time.sleep', return_value=None) as mock_sleep, \
             patch('lumecode.base.python.net.restutil.datetime') as mock_dt:
            mock_dt.now.side_effect = [
                tm, tm + datetime.timedelta(seconds=5),
                tm + datetime.timedelta(seconds=10)
            ]
            backoff = Backoff(backoff_us=10000000)
            backoff.wait()
            mock_sleep.assert_called_once_with(5)
            self.assertEqual(mock_dt.now.call_count, 3)

        # Now: no sleep needed (already >= initial backoff)
        with patch('lumecode.base.python.net.restutil.time.sleep', return_value=None) as mock_sleep, \
             patch('lumecode.base.python.net.restutil.datetime') as mock_dt:
            mock_dt.now.side_effect = [
                tm, tm + datetime.timedelta(seconds=10),
                tm + datetime.timedelta(seconds=10)
            ]
            backoff = Backoff(backoff_us=10000000)
            backoff.wait()
            mock_sleep.assert_not_called()
            self.assertEqual(mock_dt.now.call_count, 3)


class _RestResponse:
    def __init__(self, status_code):
        self.status_code = status_code
    def json(self):
        return '{"message" : "hello"}'


class _MockerState:
    def __init__(self):
        self.timestamp = datetime.datetime.now()
        self.num_failures = 0
        self.expected_url = ''
        self.expected_headers = {}


_mocker_state = _MockerState()


def _requests_get_mock(*args, **kwargs):
    global _mocker_state
    assert len(args) == 1
    assert args[0] == _mocker_state.expected_url
    assert len(kwargs) == 1
    h1 = kwargs['headers']
    h2 = _mocker_state.expected_headers
    assert len(h1) == len(h2)
    assert all((h1.get(k) == v for k, v in h2.items()))

    if _mocker_state.num_failures == 0:
        return _RestResponse(200)
    else:
        _mocker_state.num_failures -= 1
        return _RestResponse(403)


def _sleep_mock(*args, **kwargs):
    global _mocker_state
    assert len(args) == 1
    assert len(kwargs) == 0
    _mocker_state.timestamp = (
        _mocker_state.timestamp +
        datetime.timedelta(microseconds=args[0] * 1_000_000)
    )


def _now_mock(*args, **kwargs):
    global _mocker_state
    assert len(args) == 0
    assert len(kwargs) == 0
    return _mocker_state.timestamp


class TestClient(unittest.TestCase):
    def test_init(self):
        test_url = 'https://test.url'
        client = Client(base_url=test_url)
        self.assertEqual(client._base_url, test_url)
        self.assertEqual(len(client._headers.keys()), 2)
        self.assertEqual(client._headers['Content-Type'], 'application/json')
        self.assertEqual(client._headers['Accept'], 'application/json')
        self.assertFalse(client._creds)
        self.assertEqual(client._num_retries, 5)
        self.assertEqual(client._backoff._backoff_us, 500000)

        client = Client(
            base_url=test_url,
            headers={'Foo': 'bar'},
            creds=[Credential(cred_type='token', cred='abc')],
            num_retries=3,
            backoff=Backoff(backoff_us=10000),
        )
        self.assertEqual(client._base_url, test_url)
        self.assertEqual(len(client._headers.keys()), 3)
        self.assertEqual(client._headers['Foo'], 'bar')
        self.assertEqual(client._headers['Content-Type'], 'application/json')
        self.assertEqual(client._headers['Accept'], 'application/json')
        self.assertEqual(len(client._creds), 1)
        self.assertEqual(client._num_retries, 3)
        self.assertEqual(client._backoff._backoff_us, 10000)

        with self.assertRaises(TypeError):
            _ = Client(
                base_url=test_url,
                headers={'Foo': 'bar'},
                creds=[Credential('token', 'abc')],
                num_retries=3,
                backoff='foo',
            )

        with self.assertRaises(ValueError):
            _ = Client(
                base_url=test_url,
                headers={'Content-Type': 'application/xml'},
            )

    def test_add_creds(self):
        test_url = 'https://test.url'
        client = Client(base_url=test_url)
        client.add_creds(creds=[
            Credential(cred_type='token', cred='abc'),
        ])
        client._add_auth_header()
        self.assertEqual(
            client._headers['Authorization'],
            'Token token=abc'
        )

    def test_get_without_network_errors(self):
        global _mocker_state
        with patch('lumecode.base.python.net.restutil.requests.get',
                   side_effect=_requests_get_mock), \
             patch('lumecode.base.python.net.restutil.time.sleep',
                   side_effect=_sleep_mock), \
             patch('lumecode.base.python.net.restutil.datetime') as mock_dt:

            mock_dt.now.side_effect = _now_mock

            test_url = 'https://test.url'
            client = Client(base_url=test_url)
            client.add_creds(creds=[
                Credential(cred_type='token', cred='abc')
            ])

            _mocker_state.expected_url = test_url
            _mocker_state.expected_headers = {
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'Authorization': 'Token token=abc',
            }
            result = client.get()
            self.assertEqual(result, '{"message" : "hello"}')

            # endpoint='foo'
            _mocker_state.expected_url = '/'.join([test_url, 'foo'])
            result = client.get(endpoint='foo')
            self.assertEqual(result, '{"message" : "hello"}')

            # three params
            _mocker_state.expected_url = '?'.join(
                [test_url, 'p1=v1&p2=v2&p3=v3']
            )
            result = client.get(
                endpoint='',
                params={'p1': 'v1', 'p2': 'v2', 'p3': 'v3'}
            )
            self.assertEqual(result, '{"message" : "hello"}')

            # endpoint + params
            _mocker_state.expected_url = '?'.join(
                ['/'.join([test_url, 'foo']), 'p1=v1&p2=v2&p3=v3']
            )
            result = client.get(
                endpoint='foo',
                params={'p1': 'v1', 'p2': 'v2', 'p3': 'v3'}
            )
            self.assertEqual(result, '{"message" : "hello"}')

    def test_get_with_recoverable_network_errors(self):
        global _mocker_state
        with patch('lumecode.base.python.net.restutil.requests.get',
                   side_effect=_requests_get_mock), \
             patch('lumecode.base.python.net.restutil.time.sleep',
                   side_effect=_sleep_mock), \
             patch('lumecode.base.python.net.restutil.datetime') as mock_dt:

            mock_dt.now.side_effect = _now_mock

            test_url = 'https://test.url'
            client = Client(
                base_url=test_url,
                headers=None,
                creds=None,
                num_retries=5,
                backoff=None,
            )
            client.add_creds(creds=[
                Credential(cred_type='token', cred='abc'),
            ])

            _mocker_state.expected_url = test_url
            _mocker_state.expected_headers = {
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'Authorization': 'Token token=abc',
            }
            _mocker_state.num_failures = 3
            result = client.get()
            self.assertEqual(result, '{"message" : "hello"}')

    def test_get_with_irrecoverable_network_errors(self):
        global _mocker_state
        with patch('lumecode.base.python.net.restutil.requests.get',
                   side_effect=_requests_get_mock), \
             patch('lumecode.base.python.net.restutil.time.sleep',
                   side_effect=_sleep_mock), \
             patch('lumecode.base.python.net.restutil.datetime') as mock_dt:

            mock_dt.now.side_effect = _now_mock

            test_url = 'https://test.url'
            client = Client(
                base_url=test_url,
                headers=None,
                creds=None,
                num_retries=5,
                backoff=None,
            )
            client.add_creds(creds=[
                Credential(cred_type='token', cred='abc'),
            ])

            _mocker_state.expected_url = test_url
            _mocker_state.expected_headers = {
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'Authorization': 'Token token=abc',
            }
            _mocker_state.num_failures = 5
            with self.assertRaises(TimeoutError):
                _ = client.get()


if __name__ == '__main__':
    unittest.main()

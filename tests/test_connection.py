import io, json, pytest
import urllib.request
from urllib.error import URLError

from emspy.connection import Connection


class FakeResponse(io.BytesIO):
    def getcode(self):
        return 200

    def getheaders(self):
        return []

    def info(self):
        return {}

    def geturl(self):
        return 'https://example.invalid/api'


class FakeAPI(object):
    """
    Stands in for urllib.request.urlopen, so no request leaves the machine. It answers
    every request, except that it loses the connection (URLError) for the next request
    when `drop_next` is set, and for every sign-in while `sign_in_down` is set.
    """

    def __init__(self):
        self.drop_next = False
        self.sign_in_down = False
        self.sign_ins = 0

    def __call__(self, req, context=None):
        if req.full_url.endswith('/token'):
            self.sign_ins += 1
            if self.sign_in_down:
                raise URLError('connection lost')
            return FakeResponse(json.dumps({'access_token': 'abc', 'token_type': 'Bearer'}).encode())
        if self.drop_next:
            self.drop_next = False
            raise URLError('connection lost')
        return FakeResponse(b'[{"id": 1}]')


@pytest.fixture
def api(monkeypatch):
    api = FakeAPI()
    monkeypatch.setattr(urllib.request, 'urlopen', api)
    return api


def test_request_reconnects_after_a_lost_connection(api):
    connection = Connection('user', 'pwd', server_url='https://example.invalid')
    api.drop_next = True

    _, content = connection.request(uri_keys=('ems_sys', 'list'))

    assert content == [{'id': 1}]
    assert api.sign_ins == 2


def test_reconnect_trials_start_again_after_a_request_is_answered(api):
    connection = Connection('user', 'pwd', server_url='https://example.invalid', max_trials=3)

    # More lost connections than max_trials, each one on its own request and each one recovered.
    for _ in range(5):
        api.drop_next = True
        _, content = connection.request(uri_keys=('ems_sys', 'list'))
        assert content == [{'id': 1}]

    assert api.sign_ins == 6


def test_reconnect_stops_after_max_trials_when_sign_in_keeps_failing(api):
    connection = Connection('user', 'pwd', server_url='https://example.invalid', max_trials=3)
    api.drop_next = True
    api.sign_in_down = True

    with pytest.raises(SystemExit):
        connection.request(uri_keys=('ems_sys', 'list'))

    # One sign-in for the connection itself, then max_trials failed ones.
    assert api.sign_ins == 4

import os
import pytest
from urllib.error import HTTPError

from emspy.query import IncompleteQueryError
from mock_connection import MockConnection
from mock_query import MockFltQuery


test_path = os.path.dirname(os.path.realpath(__file__))


class PagedConnection(MockConnection):
    """
    Serves an async query of `total` rows in batches and raises `error` on the
    `fail_on_call`-th request for a batch.
    """

    def __init__(self, total, fail_on_call=None, error=None):
        super(PagedConnection, self).__init__(user='', pwd='')
        self.total = total
        self.fail_on_call = fail_on_call
        self.error = error
        self.calls = 0

    def request(self, rtype="GET", uri=None, uri_keys=None, uri_args=None, headers=None, body=None,
                data=None, jsondata=None, proxies=None, verbose=False):
        if uri_keys == ('database', 'open_asyncq'):
            return [], {'id': 'query-1', 'header': [{'name': 'Flight Record'}]}
        if uri_keys == ('database', 'get_asyncq'):
            self.calls += 1
            if self.calls == self.fail_on_call:
                raise self.error
            start, end = uri_args[3], uri_args[4]
            return [], {'rows': [[i] for i in range(start, min(end + 1, self.total))]}
        return super(PagedConnection, self).request(
            rtype=rtype, uri=uri, uri_keys=uri_keys, uri_args=uri_args, headers=headers,
            body=body, data=data, jsondata=jsondata, proxies=proxies, verbose=verbose)


class UnprintableError(Exception):
    def __str__(self):
        raise ValueError('this error cannot be printed')


def _server_error():
    return HTTPError('https://example.invalid/api', 500, 'Internal Server Error', {}, None)


def _make_query(connection):
    query = MockFltQuery(
        connection,
        'ems24-app',
        data_file=os.path.join(test_path, 'mock_metadata.db'),
    )
    query.set_database('FDW Flights')
    query._FltQuery__columns = [{'id': 'fid-a', 'type': 'number', 'name': 'Flight Record'}]
    return query


def test_async_run_returns_every_row_when_all_batches_arrive():
    query = _make_query(PagedConnection(total=7))

    df = query.run(n_row=3)

    assert df['Flight Record'].tolist() == [0, 1, 2, 3, 4, 5, 6]


def test_async_run_raises_when_a_later_batch_fails():
    error = _server_error()
    query = _make_query(PagedConnection(total=7, fail_on_call=2, error=error))

    with pytest.raises(IncompleteQueryError) as excinfo:
        query.run(n_row=3)

    assert 'Async call 2 failed with HTTPError after 3 rows' in str(excinfo.value)
    assert excinfo.value.__cause__ is error
    assert excinfo.value.partial['Flight Record'].tolist() == [0, 1, 2]


def test_async_run_raises_when_the_first_batch_fails():
    query = _make_query(PagedConnection(total=7, fail_on_call=1, error=_server_error()))

    with pytest.raises(IncompleteQueryError) as excinfo:
        query.run(n_row=3)

    assert 'after 0 rows' in str(excinfo.value)
    assert excinfo.value.partial is None


def test_async_run_raises_when_the_last_batch_fails():
    query = _make_query(PagedConnection(total=7, fail_on_call=3, error=_server_error()))

    with pytest.raises(IncompleteQueryError) as excinfo:
        query.run(n_row=3)

    assert excinfo.value.partial['Flight Record'].tolist() == [0, 1, 2, 3, 4, 5]


def test_async_run_raises_when_the_request_after_a_full_last_batch_fails():
    # Six rows in batches of three: every row has arrived, but async_run cannot know that
    # until one more request comes back short, and that request is the one that fails.
    query = _make_query(PagedConnection(total=6, fail_on_call=3, error=_server_error()))

    with pytest.raises(IncompleteQueryError) as excinfo:
        query.run(n_row=3)

    assert excinfo.value.partial['Flight Record'].tolist() == [0, 1, 2, 3, 4, 5]


def test_async_run_raises_when_a_batch_has_no_rows_key():
    class NoRowsConnection(PagedConnection):
        def request(self, *args, **kwargs):
            resp_h, content = super(NoRowsConnection, self).request(*args, **kwargs)
            if kwargs.get('uri_keys') == ('database', 'get_asyncq') and self.calls == 2:
                content = {'message': 'The query has expired.'}
            return resp_h, content

    query = _make_query(NoRowsConnection(total=7))

    with pytest.raises(IncompleteQueryError) as excinfo:
        query.run(n_row=3)

    assert isinstance(excinfo.value.__cause__, KeyError)
    assert excinfo.value.partial['Flight Record'].tolist() == [0, 1, 2]


@pytest.mark.parametrize('error', [UnprintableError(), Exception(10 ** 5000)],
                         ids=['str-raises', 'huge-int-argument'])
def test_async_run_keeps_the_rows_when_the_error_cannot_be_printed(error):
    query = _make_query(PagedConnection(total=7, fail_on_call=2, error=error))

    with pytest.raises(IncompleteQueryError) as excinfo:
        query.run(n_row=3)

    assert excinfo.value.__cause__ is error
    assert excinfo.value.partial['Flight Record'].tolist() == [0, 1, 2]


@pytest.mark.parametrize('error', [KeyboardInterrupt(), SystemExit('Stop trying to reconnect')],
                         ids=['KeyboardInterrupt', 'SystemExit'])
def test_async_run_does_not_catch_interrupt_or_exit(error):
    query = _make_query(PagedConnection(total=7, fail_on_call=2, error=error))

    with pytest.raises(type(error)) as excinfo:
        query.run(n_row=3)

    assert excinfo.value is error


def test_incomplete_query_error_is_a_runtime_error():
    assert issubclass(IncompleteQueryError, RuntimeError)

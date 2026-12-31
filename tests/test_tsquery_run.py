import emspy, json, os, pytest
from mock_connection import MockConnection
from mock_ems import MockEMS


def get_test_db_path():
    tests_dir = os.path.dirname(os.path.realpath(__file__))
    return os.path.join(tests_dir, 'emsMetaData.db')


class RecordingConnection(MockConnection):
    """
    Keeps the body of every time series query, as it would go over the wire, and answers
    with one time point per selected parameter.
    """

    def __init__(self):
        super(RecordingConnection, self).__init__(user='', pwd='')
        self.bodies = []

    def request(self, rtype="GET", uri=None, uri_keys=None, uri_args=None, headers=None, body=None,
                data=None, jsondata=None, proxies=None, verbose=False):
        if uri_keys == ('analytic', 'query'):
            self.bodies.append(json.loads(json.dumps(jsondata)))
            return [], {'offsets': [0.0], 'results': [{'values': [1.0]} for _ in jsondata['select']]}
        return super(RecordingConnection, self).request(
            rtype=rtype, uri=uri, uri_keys=uri_keys, uri_args=uri_args, headers=headers,
            body=body, data=data, jsondata=jsondata, proxies=proxies, verbose=verbose)


@pytest.fixture
def connection():
    return RecordingConnection()


@pytest.fixture
def tsq(monkeypatch, connection):
    monkeypatch.setattr(emspy.query.query, 'EMS', MockEMS)
    tsq = emspy.query.TSeriesQuery(connection, 'ems24-app', get_test_db_path())
    tsq.select_ids(['asdfasdf'], ['one'])
    yield tsq
    # destroy
    tsq._TSeriesQuery__analytic._metadata.delete_all_tables()


SELECT = [{'analyticId': 'asdfasdf'}]


# ONE RUN
def test_run_sends_only_what_the_run_asked_for(tsq, connection):
    tsq.run(101, start=0, end=900)

    assert connection.bodies[-1] == {'select': SELECT, 'start': 0, 'end': 900}


def test_run_with_discretes_as_numbers_keeps_the_range(tsq, connection):
    # Issue 81
    tsq.run(101, start=5, end=8, discretes_as_strings=False)

    assert connection.bodies[-1] == {
        'select': SELECT, 'start': 5, 'end': 8, 'discretesAsStrings': 'false'}


def test_run_with_discretes_as_numbers_keeps_the_timestep(tsq, connection):
    # Issue 81
    tsq.run(101, end=4, timestep=2, discretes_as_strings=False)

    assert connection.bodies[-1] == {
        'select': SELECT, 'offsets': [0.0, 2.0, 4.0], 'discretesAsStrings': 'false'}


def test_run_with_discretes_as_numbers_and_no_range_sends_no_range(tsq, connection):
    tsq.run(101, discretes_as_strings=False)

    assert connection.bodies[-1] == {'select': SELECT, 'discretesAsStrings': 'false'}


# ONE RUN AFTER ANOTHER ON THE SAME QUERY
def test_run_does_not_send_the_timestep_of_an_earlier_run(tsq, connection):
    tsq.run(101, start=0, end=10, timestep=2)
    tsq.run(102, start=5, end=8)

    assert connection.bodies[0] == {'select': SELECT, 'offsets': [0.0, 2.0, 4.0, 6.0, 8.0, 10.0]}
    assert connection.bodies[1] == {'select': SELECT, 'start': 5, 'end': 8}


def test_run_does_not_send_the_range_of_an_earlier_run(tsq, connection):
    tsq.run(101, start=5, end=8)
    tsq.run(102, end=4, timestep=2)

    assert connection.bodies[0] == {'select': SELECT, 'start': 5, 'end': 8}
    assert connection.bodies[1] == {'select': SELECT, 'offsets': [0.0, 2.0, 4.0]}


def test_run_does_not_send_the_discretes_option_of_an_earlier_run(tsq, connection):
    tsq.run(101, start=0, end=2, discretes_as_strings=False)
    tsq.run(102, start=0, end=2)

    assert connection.bodies[0]['discretesAsStrings'] == 'false'
    assert 'discretesAsStrings' not in connection.bodies[1]


def test_multi_run_with_a_timestep_for_some_flights_only(tsq, connection):
    tsq.multi_run([101, 102], start=[0, 5], end=[10, 8], timestep=[2, None], verbose=False)

    assert connection.bodies[0] == {'select': SELECT, 'offsets': [0.0, 2.0, 4.0, 6.0, 8.0, 10.0]}
    assert connection.bodies[1] == {'select': SELECT, 'start': 5, 'end': 8}


def test_run_that_is_refused_leaves_nothing_for_the_next_run(tsq, connection):
    with pytest.raises(ValueError):
        tsq.run(101, timestep=2, timepoint=[1.0, 2.0])
    tsq.run(102, start=5, end=8)

    assert connection.bodies == [{'select': SELECT, 'start': 5, 'end': 8}]


# SETTINGS MADE ON THE QUERY ITSELF
def test_timepoints_set_on_the_query_are_sent_by_every_run(tsq, connection):
    tsq.timepoint([1.0, 2.0])
    tsq.run(101)
    tsq.run(102)

    assert connection.bodies[0]['offsets'] == [1.0, 2.0]
    assert connection.bodies[1]['offsets'] == [1.0, 2.0]


def test_range_set_on_the_query_is_sent_with_discretes_as_numbers(tsq, connection):
    tsq.range(5, 8)
    tsq.run(101, discretes_as_strings=False)

    assert connection.bodies[-1] == {
        'select': SELECT, 'start': 5, 'end': 8, 'discretesAsStrings': 'false'}


def test_timepoints_set_on_the_query_come_back_after_a_run_with_its_own(tsq, connection):
    tsq.timepoint([1.0, 2.0])
    tsq.run(101, end=4, timestep=2)
    tsq.run(102, timepoint=[7.0])
    tsq.run(103)

    assert connection.bodies[0]['offsets'] == [0.0, 2.0, 4.0]
    assert connection.bodies[1]['offsets'] == [7.0]
    assert connection.bodies[2]['offsets'] == [1.0, 2.0]


def test_get_queryset_after_a_run_holds_what_was_set_on_the_query(tsq, connection):
    tsq.range(5, 8)
    tsq.timepoint([1.0, 2.0])
    tsq.run(101, start=0, end=900, timepoint=[7.0], discretes_as_strings=False)

    assert tsq.get_queryset() == {
        'select': SELECT, 'start': 5, 'end': 8, 'offsets': [1.0, 2.0]}

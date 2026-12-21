"""Tests for the pytz.utc repair (bluedynamics/zodb-json-codec#67).

The Plone specific parts need a Plone site and are not covered here.
"""

from datetime import datetime
from datetime import timedelta
from datetime import UTC
from persistent import Persistent
from persistent.mapping import PersistentMapping
from tests.conftest import DSN
from ZODB.utils import u64
from zodb_pgjsonb import repair_pytz_utc

import psycopg
import pytest
import pytz
import transaction
import ZODB


NOON = datetime(2025, 1, 1, 12)
DATETIME_FIELDS = {("Event", "start"), ("Event", "end"), ("Page", "reviewed")}

needs_new_codec = pytest.mark.skipif(
    not repair_pytz_utc.codec_keeps_pytz_utc(),
    reason="zodb-json-codec < 1.8.0 cannot store pytz.utc",
)


class Content(Persistent):
    def __init__(self, portal_type, **attributes):
        self.portal_type = portal_type
        self.__dict__.update(attributes)


@pytest.fixture(params=["storage", "hp_storage"])
def db(request):
    database = ZODB.DB(request.getfixturevalue(request.param))
    yield database
    database.close()


@pytest.fixture
def connection(db):
    """Connection to a database with rows as zodb-json-codec 1.7.0 wrote them."""
    utc_noon = NOON.replace(tzinfo=pytz.utc)
    conn = db.open()
    root = conn.root()
    root["event"] = Content(
        "Event",
        **{"_plone.uuid": "uid-of-weekly"},
        start=utc_noon,
        end=utc_noon + timedelta(hours=1),
        recurrence="RRULE:FREQ=WEEKLY;COUNT=5",
    )
    root["page"] = Content("Page", reviewed=utc_noon, exported=utc_noon)
    root["zurich"] = Content(
        "Event", start=pytz.timezone("Europe/Zurich").localize(NOON), end=NOON
    )
    root["rows"] = Content("Page", rows=[{"day": utc_noon}])
    root["comment"] = Content("Discussion Item", start=utc_noon)
    root["reset"] = PersistentMapping(start=utc_noon)
    transaction.commit()
    conn.close()
    with psycopg.connect(DSN) as pg:
        pg.execute(
            """UPDATE object_state
                  SET state = regexp_replace(
                      state::text,
                      ', "@tz": {"name": "UTC", "pytz": \\["UTC"\\]}', '', 'g'
                  )::jsonb"""
        )
    db.cacheMinimize()
    db.storage._load_cache.clear()
    conn = db.open()
    yield conn
    transaction.abort()
    conn.close()


def tzinfo(connection, name, field):
    return getattr(connection.root()[name], field).tzinfo


class TestFindAffected:
    def test_finds_only_bare_utc_in_datetime_fields_of_content(self, connection):
        root = connection.root()
        assert repair_pytz_utc.find_affected(connection, DATETIME_FIELDS) == {
            u64(root["event"]._p_oid): [("Event", "end"), ("Event", "start")],
            u64(root["page"]._p_oid): [("Page", "reviewed")],
        }

    def test_finds_only_the_given_fields(self, connection):
        event = u64(connection.root()["event"]._p_oid)
        assert repair_pytz_utc.find_affected(connection, {("Event", "start")}) == {
            event: [("Event", "start")]
        }

    def test_lists_every_bare_utc_by_class_and_attribute(self, connection):
        rows = repair_pytz_utc.query(connection, repair_pytz_utc.EVERYWHERE_SQL)
        content = f"{Content.__module__}.Content"
        assert [(r["class"], r["field"], r["objects"]) for r in rows] == [
            ("persistent.mapping.PersistentMapping", "data", 1),
            (content, "end", 1),
            (content, "exported", 1),
            (content, "reviewed", 1),
            (content, "rows", 1),
            (content, "start", 2),
        ]


@needs_new_codec
class TestRepair:
    def repair(self, connection):
        affected = repair_pytz_utc.find_affected(connection, DATETIME_FIELDS)
        return repair_pytz_utc.repair(connection, affected)

    def test_fixture_rows_load_as_stdlib_utc(self, connection):
        assert tzinfo(connection, "event", "start") is UTC

    def test_other_connections_see_pytz_utc_and_the_same_time(self, db, connection):
        other = db.open(transaction.TransactionManager())
        assert tzinfo(other, "event", "start") is UTC
        self.repair(connection)
        other.sync()
        for name, field in (("event", "start"), ("event", "end"), ("page", "reviewed")):
            assert tzinfo(other, name, field) is pytz.utc, f"{name}.{field}"
        assert other.root()["event"].start == NOON.replace(tzinfo=UTC)
        other.close()

    def test_leaves_everything_else_alone(self, connection):
        def serials():
            names = ("zurich", "rows", "comment", "reset")
            objects = [connection.root()[name] for name in names]
            for obj in objects:
                obj._p_activate()
            return [obj._p_serial for obj in objects]

        before = serials()
        self.repair(connection)
        assert serials() == before
        assert tzinfo(connection, "page", "exported") is UTC
        assert connection.root()["reset"]["start"].tzinfo is UTC

    def test_second_run_finds_nothing(self, connection):
        self.repair(connection)
        assert repair_pytz_utc.find_affected(connection, DATETIME_FIELDS) == {}

    def test_commits_in_batches(self, connection, monkeypatch):
        monkeypatch.setattr(repair_pytz_utc, "BATCH_SIZE", 1)
        self.repair(connection)
        root = connection.root()
        root["event"]._p_activate()
        root["page"]._p_activate()
        assert root["event"]._p_serial != root["page"]._p_serial
        assert repair_pytz_utc.find_affected(connection, DATETIME_FIELDS) == {}

    def test_finds_recurring_events_repaired_in_an_earlier_run(self, connection):
        def recurring():
            rows = repair_pytz_utc.query(connection, repair_pytz_utc.RECURRING_SQL)
            return [row["uid"] for row in rows]

        assert recurring() == []
        self.repair(connection)
        assert recurring() == ["uid-of-weekly"]
        self.repair(connection)
        assert recurring() == ["uid-of-weekly"]

    def test_finds_recurring_events_only_once_both_dates_are_repaired(self, connection):
        for name, expected in (("start", []), ("end", ["uid-of-weekly"])):
            affected = repair_pytz_utc.find_affected(connection, {("Event", name)})
            repair_pytz_utc.repair(connection, affected)
            rows = repair_pytz_utc.query(connection, repair_pytz_utc.RECURRING_SQL)
            assert [row["uid"] for row in rows] == expected, name

    def test_skips_objects_whose_class_is_gone(self, db, connection):
        event = u64(connection.root()["event"]._p_oid)
        with psycopg.connect(DSN) as pg:
            pg.execute(
                "UPDATE object_state SET class_name = 'Gone' WHERE zoid = %s", [event]
            )
        db.cacheMinimize()
        connection.sync()
        assert self.repair(connection) == {event}
        assert tzinfo(connection, "page", "reviewed") is pytz.utc
        assert repair_pytz_utc.find_affected(connection, DATETIME_FIELDS) == {
            event: [("Event", "end"), ("Event", "start")]
        }

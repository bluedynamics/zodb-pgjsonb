"""Give the Datetime fields of Plone content their ``pytz.utc`` back.

zodb-json-codec before 1.8.0 stored ``pytz.utc`` as a bare ``+00:00``, so it
came back as ``datetime.timezone.utc``.  Plone needs the pytz timezone to expand
recurring events and to update a Datetime field through the REST API
(bluedynamics/zodb-json-codec#67, bluedynamics/zodb-pgjsonb#160).

Newer codecs mark ``pytz.utc`` with ``@tz``, but rows written before stay
ambiguous: other code stores ``datetime.timezone.utc`` on purpose.  This script
therefore changes only Datetime schema fields of Dexterity content.

Run it with ``zconsole``; without ``--commit`` it only reports.  Name fields,
such as ``Event.start``, to repair only these::

    zconsole run etc/zope.conf .../repair_pytz_utc.py [--commit] [Type.field ...]
"""

from collections import Counter
from datetime import datetime
from datetime import UTC
from itertools import batched
from ZODB.broken import Broken
from ZODB.utils import p64

import argparse
import pickle
import sys
import transaction
import zodb_json_codec


BATCH_SIZE = 500

# One row per attribute of a content object that holds a bare +00:00 datetime.
CONTENT_SQL = """
SELECT o.zoid, o.state->>'portal_type' AS portal_type, f.key AS field
  FROM object_state o,
       jsonb_each(CASE jsonb_typeof(o.state) WHEN 'object' THEN o.state ELSE '{}' END) f
 WHERE o.state ? 'portal_type'
   AND f.value->>'@dt' LIKE '%+00:00'
   AND NOT f.value ? '@tz'
 ORDER BY o.zoid, f.key
"""

# Objects that hold such a datetime at any depth, counted per class and attribute.
EVERYWHERE_SQL = """
SELECT o.class_mod || '.' || o.class_name AS class, f.key AS field, count(*) AS objects
  FROM object_state o,
       jsonb_each(CASE jsonb_typeof(o.state) WHEN 'object' THEN o.state ELSE '{}' END) f
 WHERE jsonb_path_exists(
           f.value,
           '$.** ? (@."@dt" like_regex "[+]00:00$" && !exists(@."@tz"))'
       )
 GROUP BY 1, 2
 ORDER BY 1, 2
"""

# The recurring events in pytz.utc, repaired in this run or before.  Those with a
# start or end that is still bare +00:00 cannot be indexed and are left out.
RECURRING_SQL = """
SELECT state->>'_plone.uuid' AS uid
  FROM object_state
 WHERE state ? 'portal_type'
   AND state ? '_plone.uuid'
   AND state->>'recurrence' <> ''
 GROUP BY 1
HAVING bool_or('["UTC"]' IN (state->'start'->'@tz'->'pytz', state->'end'->'@tz'->'pytz'))
   AND bool_or(
           state->'start'->>'@dt' LIKE '%+00:00' AND NOT state->'start' ? '@tz'
           OR state->'end'->>'@dt' LIKE '%+00:00' AND NOT state->'end' ? '@tz'
       ) IS NOT TRUE
"""


def codec_keeps_pytz_utc():
    """True if the installed zodb-json-codec stores ``pytz.utc`` as such."""
    import pytz

    data = pickle.dumps(datetime(2025, 1, 1, tzinfo=pytz.utc), protocol=3)
    stored = zodb_json_codec.pickle_to_dict(data)
    return pickle.loads(zodb_json_codec.dict_to_pickle(stored)).tzinfo is pytz.utc


def query(connection, sql):
    """Run *sql* in the snapshot of a ZODB *connection* and return the rows."""
    return connection._storage.pg_connection.execute(sql).fetchall()


def find_affected(connection, fields):
    """Return ``{zoid: [(portal_type, name), ...]}`` for the *fields* to repair.

    *fields* is a set of ``(portal_type, name)``.
    """
    affected = {}
    for row in query(connection, CONTENT_SQL):
        field = (row["portal_type"], row["field"])
        if field in fields:
            affected.setdefault(row["zoid"], []).append(field)
    return affected


def set_pytz_utc(obj, fields):
    """Replace ``datetime.timezone.utc`` by ``pytz.utc`` in *fields* of *obj*."""
    import pytz

    for _, name in fields:
        value = getattr(obj, name)
        if isinstance(value, datetime) and value.tzinfo is UTC:
            setattr(obj, name, value.replace(tzinfo=pytz.utc))


def repair(connection, affected):
    """Repair the *affected* fields, one transaction per ``BATCH_SIZE`` objects.

    Return the zoids of the objects it skipped because their class is gone.
    """
    skipped = set()
    for batch in batched(affected.items(), BATCH_SIZE):
        for zoid, fields in batch:
            obj = connection.get(p64(zoid))
            if isinstance(obj, Broken):
                skipped.add(zoid)
            else:
                set_pytz_utc(obj, fields)
        transaction.get().note("Restore pytz.utc in Datetime fields")
        transaction.commit()
        connection.cacheMinimize()
    return skipped


def plone_sites(container):
    """Yield the Plone sites in *container* and its folders."""
    from Products.CMFPlone.interfaces import IPloneSiteRoot

    for obj in container.values():
        if IPloneSiteRoot.providedBy(obj):
            yield obj
        elif getattr(obj, "meta_type", None) == "Folder":
            yield from plone_sites(obj)


def plone_datetime_fields(sites):
    """Return the Datetime fields of all Dexterity types of *sites*."""
    from plone.dexterity.interfaces import IDexterityFTI
    from plone.dexterity.utils import iterSchemataForType
    from zope.component.hooks import setSite
    from zope.schema import getFields
    from zope.schema.interfaces import IDatetime

    result = set()
    for site in sites:
        setSite(site)
        for portal_type, fti in site.portal_types.objectItems():
            if IDexterityFTI.providedBy(fti):
                result.update(
                    (portal_type, name)
                    # Not by name: that lookup is cached across sites.
                    for schema in iterSchemataForType(fti)
                    for name, field in getFields(schema).items()
                    if IDatetime.providedBy(field)
                )
    return result


def reindex_dates(sites, uids):
    """Reindex the start and end of the recurring events with the given *uids*.

    Reindexing them failed while they had ``datetime.timezone.utc``, so entries
    may be missing or outdated.  Return the UIDs that are in no catalog.
    """
    from zope.component.hooks import setSite

    missing = set(uids)
    for site in sites:
        setSite(site)
        for batch in batched(sorted(uids), BATCH_SIZE):
            for brain in site.portal_catalog.unrestrictedSearchResults(UID=batch):
                try:
                    event = brain._unrestrictedGetObject()
                except (AttributeError, KeyError):
                    continue  # stale catalog entry
                event.reindexObject(idxs=["start", "end"])
                missing.discard(brain.UID)
            transaction.commit()
    return missing


def main(app, args, write=sys.stdout.write):
    """Report the affected fields and, with ``--commit``, repair them."""
    parser = argparse.ArgumentParser(prog="repair_pytz_utc.py")
    parser.add_argument("--commit", action="store_true", help="repair the fields")
    parser.add_argument("fields", nargs="*", metavar="Type.field")
    options = parser.parse_args(args)

    if not codec_keeps_pytz_utc():
        raise SystemExit("This repair needs zodb-json-codec 1.8.0 or newer.")
    sites = list(plone_sites(app))
    if not sites:
        raise SystemExit("No Plone site found.")
    fields = plone_datetime_fields(sites)
    if options.fields:
        chosen = {tuple(name.rsplit(".", 1)) for name in options.fields}
        if unknown := chosen - fields:
            names = ", ".join(sorted(map(".".join, unknown)))
            raise SystemExit(f"Not a Datetime field of a Dexterity type: {names}")
        fields = chosen

    connection = app._p_jar
    affected = find_affected(connection, fields)
    skipped = missing = ()
    if options.commit:
        skipped = repair(connection, affected)
        # Only once all are repaired: an event and its saved versions share a UID.
        uids = {row["uid"] for row in query(connection, RECURRING_SQL)}
        missing = reindex_dates(sites, uids)

    for zoid in skipped:
        del affected[zoid]
    write(f"{'Repaired' if options.commit else 'To repair'}: {len(affected)} objects\n")
    counts = Counter(field for names in affected.values() for field in names)
    for (portal_type, name), count in sorted(counts.items()):
        write(f"  {portal_type}.{name}: {count}\n")

    if skipped:
        write(f"  skipped, their class no longer exists: {len(skipped)} objects\n")
    for uid in sorted(missing):
        write(f"  recurring event not in the catalog (deleted?): {uid}\n")

    write("All bare +00:00 datetimes in the database, by class and attribute:\n")
    for row in query(connection, EVERYWHERE_SQL):
        write(f"  {row['class']} {row['field']}: {row['objects']}\n")
    if not options.commit:
        write("Nothing was changed. Run again with --commit to repair.\n")


if __name__ == "__main__":
    # zconsole provides app; sys.argv is: zconsole run zope.conf script args...
    main(app, sys.argv[4:])  # noqa: F821

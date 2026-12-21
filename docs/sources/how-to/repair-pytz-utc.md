<!-- diataxis: how-to -->

# How to repair UTC datetimes in Plone content

This guide shows you how to repair `Datetime` fields that lost their `pytz.utc` timezone, such as the start and end of events.

zodb-json-codec before 1.8.0 stored `pytz.utc` like `datetime.timezone.utc`, and Plone then loads the latter.
Reindexing a recurring event fails with `'datetime.timezone' object has no attribute 'localize'`.
Changing such a field through the REST API fails with `'datetime.timezone' object has no attribute 'zone'`.

If you still have the source database of a migration, you can also {doc}`migrate it again <migrate-with-zodbconvert>` with the new codec.

(repair-pytz-utc-before-you-start)=

## Before you start

1. Upgrade zodb-json-codec to 1.8.0 or newer in **all** instances.
   An instance with an older codec removes the timezone again when it saves an object.
2. Back up the database.

(repair-pytz-utc-check-what-is-affected)=

## Check what is affected

Run the script with `zconsole`.
Without `--commit` it changes nothing.

```shell
SCRIPT=$(bin/python -c "import zodb_pgjsonb.repair_pytz_utc as m; print(m.__file__)")
bin/zconsole run etc/zope.conf $SCRIPT
```

The report has two parts:

```text
To repair: 5 objects
  Event.end: 4
  Event.start: 4
  Report.reviewed: 1
All bare +00:00 datetimes in the database, by class and attribute:
  BTrees.IOBTree.IOBTree @kv: 1
  plone.app.contenttypes.content.Event end: 4
  plone.app.contenttypes.content.Event start: 4
  plone.dexterity.content.Container note: 1
  plone.dexterity.content.Container reviewed: 1
Nothing was changed. Run again with --commit to repair.
```

The first part lists the `Datetime` schema fields of Dexterity content, including fields from behaviors and saved versions.
The script repairs only these.

The second part lists every datetime that is stored with a plain UTC offset.
Most of those outside the first part are correct, because other code uses `datetime.timezone.utc` on purpose.
Check the attributes of your own add-ons, for example datetimes inside lists or dictionaries.

(repair-pytz-utc-repair)=

## Repair the fields

```shell
bin/zconsole run etc/zope.conf $SCRIPT --commit
```

To repair only some of the reported fields, name them:

```shell
bin/zconsole run etc/zope.conf $SCRIPT --commit Event.start Event.end
```

The script commits in batches of 500 objects, and running instances see the changes at once.
It keeps the point in time and the modification date.
If it stops with a `ConflictError` because someone edited an object, run it again.
It continues with the objects that are left.

The script skips and counts objects whose class no longer exists, for example because an add-on was removed.

You do not need to rebuild the catalog.
The script reindexes the start and end of recurring events once both are repaired, which adds entries that are missing.
It lists recurring events that are not in the catalog at all.

The catalog metadata, such as `brain.start`, keeps `datetime.timezone.utc`.
Plone does not need the pytz timezone there.

In history-preserving mode, older revisions keep `datetime.timezone.utc` as well.
If you undo a change and one of them becomes current again, run the script again.

#!/usr/bin/env python3
"""
Compare records read the polling way with the same records read the way
Webhooks Journal mode hydrates them, and print every field that differs.

    python scripts/journal_parity_check.py -c config.json \\
        --contacts 101,102 --tickets 201 --deals 301 [--catalog catalog.json] [--max-pages 20]

The polling way pages through each stream's list endpoint, as a sync does,
until it has found the ids or read --max-pages pages. Ids it doesn't find are
reported rather than compared. Both sides go through the tap's transform, so
the comparison is of emitted records.

Without --catalog every field is selected. On portals with many properties
that can make the list request URL too long; pass the catalog a sync uses to
compare exactly what it selects.

To compare two finished runs instead, pass the Singer output of each:

    python scripts/journal_parity_check.py \\
        --polling-output polling.jsonl --journal-output journal.jsonl

Every stream present in both outputs is compared record by record, keyed by
the key_properties of its SCHEMA message, so custom object streams are
included without being named. Streams found in only one output, records found
in only one output, and anything that is not understood (unparseable lines,
unknown message types, records without a usable key) are each reported in
their own bucket. Nothing is dropped silently.
"""
import argparse
import json
import re
import sys
from collections import Counter

from singer import metadata, Transformer, UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING

import tap_hubspot as tap


def stream_catalog(stream_id, catalog_path):
    if catalog_path:
        with open(catalog_path) as catalog_file:
            catalog = json.load(catalog_file)
        for entry in catalog["streams"]:
            if entry["tap_stream_id"] == stream_id:
                return entry
        sys.exit("{} is not in {}".format(stream_id, catalog_path))

    schema = tap.load_schema(stream_id)
    stream = next(s for s in tap.STREAMS if s.tap_stream_id == stream_id)
    mdata = tap.get_metadata(stream, schema)
    for entry in mdata:
        entry["metadata"]["selected"] = True
    return {"stream": stream_id, "tap_stream_id": stream_id, "schema": schema, "metadata": mdata}


def poll_v3(url, param_variants, wanted, max_pages):
    found = {}
    for variant in param_variants:
        params = dict(variant)
        for _ in range(max_pages):
            data = tap.request(url, dict(params)).json()
            for row in data["results"]:
                if row["id"] in wanted and row["id"] not in found:
                    found[row["id"]] = row
            after = (data.get("paging") or {}).get("next", {}).get("after")
            if len(found) == len(wanted) or not after:
                break
            params["after"] = after
    return found


def poll_deals(mdata, wanted, max_pages):
    params, v3_fields = tap.get_deals_params(mdata)
    found = {}
    for _ in range(max_pages):
        data = tap.request(tap.get_url("deals_all"), dict(params)).json()
        rows = [row for row in data["deals"] if str(row["dealId"]) in wanted]
        if v3_fields and rows:
            tap.merge_responses(rows, tap.process_v3_deals_records(tap.get_v3_deals(v3_fields, rows)))
        found.update({str(row["dealId"]): row for row in rows})
        if len(found) == len(wanted) or not data.get("hasMore"):
            break
        params["offset"] = data["offset"]
    return found


def hydrate_deals(mdata, ids):
    params, v3_fields = tap.get_deals_params(mdata)
    rows = tap.read_deals_by_id(ids, params)
    if v3_fields and rows:
        tap.merge_responses(rows, tap.process_v3_deals_records(tap.get_v3_deals(v3_fields, rows)))
    return {str(row["dealId"]): row for row in rows}


def read(stream_id, catalog, ids, max_pages):
    mdata = metadata.to_map(catalog["metadata"])
    if stream_id == "deals":
        return poll_deals(mdata, set(ids), max_pages), hydrate_deals(mdata, ids)

    if stream_id == "contacts":
        params = tap.get_contacts_params(catalog, mdata)
        variants = [params]
    else:
        params = tap.get_tickets_params(catalog, mdata)
        variants = [{**params, "archived": False}, {**params, "archived": True}]
    url = tap.get_url(stream_id)
    polled = poll_v3(url, variants, set(ids), max_pages)
    hydrated = {row["id"]: row for row in tap.read_v3_records_by_id(url, stream_id, params, ids, False, mdata,
                                                                     catalog["schema"])}
    if stream_id == "tickets":
        missing = [object_id for object_id in ids if object_id not in hydrated]
        hydrated.update({row["id"]: row for row in
                         tap.read_v3_records_by_id(url, stream_id, params, missing, True, mdata,
                                                   catalog["schema"])})
    return polled, hydrated


def transform(row, catalog):
    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        return transformer.transform(tap.lift_properties_and_versions(row), catalog["schema"],
                                     metadata.to_map(catalog["metadata"]))


VERSION_LIST_KEY = re.compile(r"(versions|history)$", re.IGNORECASE)
ASSOCIATION_ID_LIST_KEY = re.compile(r"(ids|results)$", re.IGNORECASE)


def is_order_insensitive(keys):
    """The one place that decides which lists are compared as multisets.

    Version-history lists and association id lists come back in whatever order
    the endpoint returned them, so only their contents matter. Every other
    list is compared in order.
    """
    if not keys:
        return False
    if VERSION_LIST_KEY.search(keys[-1]):
        return True
    return "associations" in keys and bool(ASSOCIATION_ID_LIST_KEY.search(keys[-1]))


def canonical(value):
    return json.dumps(value, sort_keys=True, default=str)


def multiset_surplus(polled, hydrated):
    polled_counts = Counter(canonical(item) for item in polled)
    hydrated_counts = Counter(canonical(item) for item in hydrated)
    return ([json.loads(item) for item in (polled_counts - hydrated_counts).elements()],
            [json.loads(item) for item in (hydrated_counts - polled_counts).elements()])


def diff(polled, hydrated, path="", keys=()):
    if isinstance(polled, dict) and isinstance(hydrated, dict):
        for key in sorted(set(polled) | set(hydrated)):
            child = "{}.{}".format(path, key) if path else key
            if key not in hydrated:
                yield child, polled[key], "<missing>"
            elif key not in polled:
                yield child, "<missing>", hydrated[key]
            else:
                yield from diff(polled[key], hydrated[key], child, keys + (key,))
    elif isinstance(polled, list) and isinstance(hydrated, list) and is_order_insensitive(keys):
        polled_surplus, hydrated_surplus = multiset_surplus(polled, hydrated)
        if polled_surplus or hydrated_surplus:
            yield "{} (items on one side only)".format(path), polled_surplus, hydrated_surplus
    elif isinstance(polled, list) and isinstance(hydrated, list) and len(polled) == len(hydrated):
        for index, (polled_item, hydrated_item) in enumerate(zip(polled, hydrated)):
            yield from diff(polled_item, hydrated_item, "{}[{}]".format(path, index), keys)
    elif polled != hydrated:
        yield path, polled, hydrated


FALLBACK_KEY_PROPERTIES = {
    "contacts": ["id"],
    "tickets": ["id"],
    "deals": ["dealId"],
    "companies": ["companyId"],
}
IGNORED_MESSAGE_TYPES = ("STATE", "ACTIVATE_VERSION")
LISTING_LIMIT = 20


class SingerOutput:
    """Records of one Singer output, grouped by stream and keyed by key_properties."""

    def __init__(self, label, path):
        self.label = label
        self.key_properties = {}
        self.records = {}
        self.unrecognized = []
        self.ignored = Counter()
        with open(path) as output_file:
            for line_number, line in enumerate(output_file, 1):
                if line.strip():
                    self._read_line(line_number, line)
        self.keyed, self.duplicates = {}, Counter()
        for stream, rows in self.records.items():
            self._key_stream(stream, rows)

    def _read_line(self, line_number, line):
        try:
            message = json.loads(line)
        except ValueError:
            return self._reject(line_number, "not valid JSON")
        if not isinstance(message, dict) or not isinstance(message.get("type"), str):
            return self._reject(line_number, "not a Singer message object with a type")
        message_type = message["type"]
        if message_type in IGNORED_MESSAGE_TYPES:
            self.ignored[message_type] += 1
        elif message_type in ("SCHEMA", "RECORD"):
            stream = message.get("stream")
            if not isinstance(stream, str):
                return self._reject(line_number, "{} message without a stream".format(message_type))
            if message_type == "SCHEMA":
                key_properties = message.get("key_properties")
                if isinstance(key_properties, list) and key_properties:
                    self.key_properties[stream] = [str(key) for key in key_properties]
                else:
                    self.key_properties.setdefault(stream, None)
            elif isinstance(message.get("record"), dict):
                self.records.setdefault(stream, []).append((line_number, message["record"]))
            else:
                self._reject(line_number, "RECORD message without a record object")
        else:
            self._reject(line_number, "unknown message type {!r}".format(message_type))

    def _reject(self, line_number, reason):
        self.unrecognized.append((self.label, line_number, reason))

    def _key_stream(self, stream, rows):
        key_properties = self.key_properties.get(stream) or FALLBACK_KEY_PROPERTIES.get(stream)
        keyed = {}
        for line_number, record in rows:
            if not key_properties:
                self._reject(line_number, "record in stream {!r} with no known key_properties".format(stream))
            elif any(record.get(key) is None for key in key_properties):
                self._reject(line_number, "record in stream {!r} without its key {}".format(stream, key_properties))
            else:
                key = tuple(str(record[key]) for key in key_properties)
                if key in keyed:
                    self.duplicates[stream] += 1
                keyed[key] = record
        if keyed or stream in self.key_properties:
            self.keyed[stream] = keyed


def listing(items):
    items = sorted(items)
    shown = ", ".join("/".join(item) for item in items[:LISTING_LIMIT])
    return shown + (" ... and {} more".format(len(items) - LISTING_LIMIT) if len(items) > LISTING_LIMIT else "")


def compare_outputs(polling_path, journal_path):
    polling = SingerOutput("polling", polling_path)
    journal = SingerOutput("journal", journal_path)
    problems = 0

    for stream in sorted(set(polling.keyed) | set(journal.keyed)):
        if stream not in journal.keyed:
            print("{}: only in the polling output ({} records)".format(stream, len(polling.keyed[stream])))
            problems += 1
        elif stream not in polling.keyed:
            print("{}: only in the journal output ({} records)".format(stream, len(journal.keyed[stream])))
            problems += 1
        else:
            problems += compare_stream(stream, polling, journal)

    unrecognized = sorted(polling.unrecognized + journal.unrecognized, key=lambda item: (item[0], item[1]))
    print("unrecognized: {}".format(len(unrecognized)))
    for label, line_number, reason in unrecognized[:LISTING_LIMIT]:
        print("    {} output line {}: {}".format(label, line_number, reason))
    if len(unrecognized) > LISTING_LIMIT:
        print("    ... and {} more".format(len(unrecognized) - LISTING_LIMIT))
    for output in (polling, journal):
        if output.ignored:
            print("ignored in {} output: {}".format(
                output.label, ", ".join("{} x{}".format(kind, n) for kind, n in sorted(output.ignored.items()))))
    return problems + bool(unrecognized)


def compare_stream(stream, polling, journal):
    problems = 0
    if polling.key_properties.get(stream) != journal.key_properties.get(stream):
        print("{}: key_properties differ between outputs: polling={} journal={}".format(
            stream, polling.key_properties.get(stream), journal.key_properties.get(stream)))
        problems += 1
    polled, hydrated = polling.keyed[stream], journal.keyed[stream]
    matched, differing = 0, []
    for key in sorted(set(polled) & set(hydrated)):
        differences = list(diff(polled[key], hydrated[key]))
        if differences:
            differing.append((key, differences))
        else:
            matched += 1
    only_polling, only_journal = set(polled) - set(hydrated), set(hydrated) - set(polled)
    print("{}: {} match, {} differ, {} only in polling, {} only in journal".format(
        stream, matched, len(differing), len(only_polling), len(only_journal)))
    for output in (polling, journal):
        if output.duplicates[stream]:
            print("    {} output repeats {} records; the last one is compared".format(
                output.label, output.duplicates[stream]))
    for key, differences in differing[:LISTING_LIMIT]:
        print("  {} {}: {} differences".format(stream, "/".join(key), len(differences)))
        for path, polled_value, hydrated_value in differences:
            print("    {}: polling={!r} journal={!r}".format(path, polled_value, hydrated_value))
    if len(differing) > LISTING_LIMIT:
        print("  ... and {} more differing records".format(len(differing) - LISTING_LIMIT))
    if only_polling:
        print("    only in polling: {}".format(listing(only_polling)))
    if only_journal:
        print("    only in journal: {}".format(listing(only_journal)))
    return problems + bool(differing or only_polling or only_journal)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-c", "--config")
    parser.add_argument("--catalog")
    parser.add_argument("--contacts", default="")
    parser.add_argument("--tickets", default="")
    parser.add_argument("--deals", default="")
    parser.add_argument("--max-pages", type=int, default=20)
    parser.add_argument("--polling-output")
    parser.add_argument("--journal-output")
    args = parser.parse_args()

    if args.polling_output or args.journal_output:
        if not (args.polling_output and args.journal_output):
            parser.error("--polling-output and --journal-output go together")
        sys.exit(1 if compare_outputs(args.polling_output, args.journal_output) else 0)
    if not args.config:
        parser.error("-c/--config is required unless comparing --polling-output with --journal-output")

    with open(args.config) as config_file:
        tap.CONFIG.update(json.load(config_file))

    mismatches = 0
    for stream_id in ("contacts", "tickets", "deals"):
        ids = [object_id.strip() for object_id in getattr(args, stream_id).split(",") if object_id.strip()]
        if not ids:
            continue
        catalog = stream_catalog(stream_id, args.catalog)
        polled, hydrated = read(stream_id, catalog, ids, args.max_pages)
        for object_id in ids:
            label = "{} {}".format(stream_id, object_id)
            if object_id not in polled:
                print("{}: not found by polling within {} pages".format(label, args.max_pages))
                continue
            if object_id not in hydrated:
                print("{}: MISSING from the journal-mode read".format(label))
                mismatches += 1
                continue
            differences = list(diff(transform(polled[object_id], catalog),
                                    transform(hydrated[object_id], catalog)))
            print("{}: {}".format(label, "match" if not differences else "{} differences".format(len(differences))))
            for path, polled_value, hydrated_value in differences:
                print("    {}: polling={!r} journal={!r}".format(path, polled_value, hydrated_value))
            mismatches += bool(differences)
    sys.exit(1 if mismatches else 0)


if __name__ == "__main__":
    main()

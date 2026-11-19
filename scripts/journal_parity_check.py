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
"""
import argparse
import json
import sys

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
    _, v3_fields = tap.get_deals_params(mdata)
    rows = tap.read_v1_records_by_id("deals_detail", "deal_id", ids)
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
    hydrated = {row["id"]: row for row in tap.read_v3_records_by_id(url, stream_id, params, ids, False, mdata)}
    if stream_id == "tickets":
        missing = [object_id for object_id in ids if object_id not in hydrated]
        hydrated.update({row["id"]: row for row in
                         tap.read_v3_records_by_id(url, stream_id, params, missing, True, mdata)})
    return polled, hydrated


def transform(row, catalog):
    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        return transformer.transform(tap.lift_properties_and_versions(row), catalog["schema"],
                                     metadata.to_map(catalog["metadata"]))


def diff(polled, hydrated, path=""):
    if isinstance(polled, dict) and isinstance(hydrated, dict):
        for key in sorted(set(polled) | set(hydrated)):
            child = "{}.{}".format(path, key) if path else key
            if key not in hydrated:
                yield child, polled[key], "<missing>"
            elif key not in polled:
                yield child, "<missing>", hydrated[key]
            else:
                yield from diff(polled[key], hydrated[key], child)
    elif isinstance(polled, list) and isinstance(hydrated, list) and len(polled) == len(hydrated):
        for index, (polled_item, hydrated_item) in enumerate(zip(polled, hydrated)):
            yield from diff(polled_item, hydrated_item, "{}[{}]".format(path, index))
    elif polled != hydrated:
        yield path, polled, hydrated


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-c", "--config", required=True)
    parser.add_argument("--catalog")
    parser.add_argument("--contacts", default="")
    parser.add_argument("--tickets", default="")
    parser.add_argument("--deals", default="")
    parser.add_argument("--max-pages", type=int, default=20)
    args = parser.parse_args()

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

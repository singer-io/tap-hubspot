#!/usr/bin/env python3
"""
Compare the Singer output of a polling sync with the Singer output of a
Webhooks Journal mode sync of the same data.

    python scripts/compare_singer_outputs.py \
        --polling-output polling.jsonl --journal-output journal.jsonl

Records are matched by the key_properties of their stream's SCHEMA message, so
custom object streams are compared without being named. Every emission of a
record is read, not only the last one. The report has one bucket per kind of
difference:

  * records that differ, with the path and both values of each differing field
  * records, and streams, found in only one output
  * records emitted more than once in an output with different contents
  * unrecognized: lines that can't be classified (not JSON, unknown message
    type, no stream, no usable key)

Lists are compared in order, including the lists of associations, so a
different order or a different cut-off of the first 100 is reported. Only
version-history lists are compared ignoring order.

The exit status is 1 when anything is reported, otherwise 0.

The report prints the field values of the records it finds different, which can
include personal data. Don't share it beyond the people who may see the
synced data.
"""
import argparse
import json
import re
import sys
from collections import Counter

LISTING_LIMIT = 20
IGNORED_MESSAGE_TYPES = ("STATE", "ACTIVATE_VERSION")
VERSION_LIST_KEY = re.compile(r"(versions|history)$", re.IGNORECASE)


def canonical(value):
    return json.dumps(value, sort_keys=True, default=str)


def multiset_surplus(left, right):
    left_counts = Counter(canonical(item) for item in left)
    right_counts = Counter(canonical(item) for item in right)
    return ([json.loads(item) for item in (left_counts - right_counts).elements()],
            [json.loads(item) for item in (right_counts - left_counts).elements()])


def diff(polled, journaled, path="", keys=()):
    """Yield (path, polling value, journal value) for every difference."""
    if isinstance(polled, dict) and isinstance(journaled, dict):
        for key in sorted(set(polled) | set(journaled)):
            child = f"{path}.{key}" if path else key
            if key not in journaled:
                yield child, polled[key], "<missing>"
            elif key not in polled:
                yield child, "<missing>", journaled[key]
            else:
                yield from diff(polled[key], journaled[key], child, keys + (key,))
    elif (isinstance(polled, list) and isinstance(journaled, list) and keys
          and VERSION_LIST_KEY.search(keys[-1])):
        polled_surplus, journaled_surplus = multiset_surplus(polled, journaled)
        if polled_surplus or journaled_surplus:
            yield f"{path} (items on one side only)", polled_surplus, journaled_surplus
    elif isinstance(polled, list) and isinstance(journaled, list) and len(polled) == len(journaled):
        for index, (polled_item, journaled_item) in enumerate(zip(polled, journaled)):
            yield from diff(polled_item, journaled_item, f"{path}[{index}]", keys)
    elif polled != journaled:
        yield path, polled, journaled


class SingerOutput:
    """The records of one Singer output, grouped by stream and keyed by key_properties."""

    def __init__(self, label, lines):
        self.label = label
        self.key_properties = {}
        self.unrecognized = []
        self.ignored = Counter()
        rows = {}
        for line_number, line in enumerate(lines, 1):
            if line.strip():
                self._read_line(line_number, line, rows)
        # key -> every distinct emitted content, in emission order, per stream
        self.emissions = {}
        for stream, stream_rows in rows.items():
            self._key_stream(stream, stream_rows)

    def _read_line(self, line_number, line, rows):
        try:
            message = json.loads(line)
        except ValueError:
            self._reject(line_number, "not valid JSON")
            return
        if not isinstance(message, dict) or not isinstance(message.get("type"), str):
            self._reject(line_number, "not a Singer message object with a type")
            return
        message_type = message["type"]
        if message_type in IGNORED_MESSAGE_TYPES:
            self.ignored[message_type] += 1
        elif message_type in ("SCHEMA", "RECORD"):
            stream = message.get("stream")
            if not isinstance(stream, str):
                self._reject(line_number, f"{message_type} message without a stream")
                return
            if message_type == "SCHEMA":
                key_properties = message.get("key_properties")
                if isinstance(key_properties, list) and key_properties:
                    self.key_properties[stream] = [str(key) for key in key_properties]
                else:
                    self.key_properties.setdefault(stream, None)
            elif isinstance(message.get("record"), dict):
                rows.setdefault(stream, []).append((line_number, message["record"]))
            else:
                self._reject(line_number, "RECORD message without a record object")
        else:
            self._reject(line_number, f"unknown message type {message_type!r}")

    def _reject(self, line_number, reason):
        self.unrecognized.append((self.label, line_number, reason))

    def _key_stream(self, stream, rows):
        key_properties = self.key_properties.get(stream)
        keyed = {}
        for line_number, record in rows:
            if not key_properties:
                self._reject(line_number,
                             f"record in stream {stream!r} whose SCHEMA has no key_properties")
            elif any(record.get(key) is None for key in key_properties):
                self._reject(line_number,
                             f"record in stream {stream!r} without its key {key_properties}")
            else:
                key = tuple(str(record[key]) for key in key_properties)
                versions = keyed.setdefault(key, [])
                if record not in versions:
                    versions.append(record)
        if keyed or stream in self.key_properties:
            self.emissions[stream] = keyed

    def changed_between_emissions(self, stream):
        return {key: versions for key, versions in self.emissions[stream].items()
                if len(versions) > 1}


def listing(items):
    items = sorted(items)
    shown = ", ".join("/".join(item) for item in items[:LISTING_LIMIT])
    more = len(items) - LISTING_LIMIT
    return shown + (f" ... and {more} more" if more > 0 else "")


def key_differences(polled_versions, journaled_versions):
    """Differences between every distinct emission of one key in each output."""
    if len(polled_versions) == 1 and len(journaled_versions) == 1:
        yield from diff(polled_versions[0], journaled_versions[0])
        return
    polled_only = [version for version in polled_versions if version not in journaled_versions]
    journaled_only = [version for version in journaled_versions if version not in polled_versions]
    if polled_only or journaled_only:
        yield "emissions (contents on one side only)", polled_only, journaled_only


def compare_stream(stream, polling, journal):
    problems = 0
    if polling.key_properties.get(stream) != journal.key_properties.get(stream):
        print(f"{stream}: key_properties differ between outputs: "
              f"polling={polling.key_properties.get(stream)} "
              f"journal={journal.key_properties.get(stream)}")
        problems += 1
    for output in (polling, journal):
        changing = output.changed_between_emissions(stream)
        if changing:
            problems += 1
            print(f"{stream}: {len(changing)} records emitted more than once with different "
                  f"contents in the {output.label} output: {listing(changing)}")

    polled, journaled = polling.emissions[stream], journal.emissions[stream]
    matched, differing = 0, []
    for key in sorted(set(polled) & set(journaled)):
        differences = list(key_differences(polled[key], journaled[key]))
        if differences:
            differing.append((key, differences))
        else:
            matched += 1
    only_polling, only_journal = set(polled) - set(journaled), set(journaled) - set(polled)
    print(f"{stream}: {matched} match, {len(differing)} differ, "
          f"{len(only_polling)} only in polling, {len(only_journal)} only in journal")
    for key, differences in differing[:LISTING_LIMIT]:
        print(f"  {stream} {'/'.join(key)}: {len(differences)} differences")
        for path, polled_value, journaled_value in differences:
            print(f"    {path}: polling={polled_value!r} journal={journaled_value!r}")
    if len(differing) > LISTING_LIMIT:
        print(f"  ... and {len(differing) - LISTING_LIMIT} more differing records")
    if only_polling:
        print(f"    only in polling: {listing(only_polling)}")
    if only_journal:
        print(f"    only in journal: {listing(only_journal)}")
    return problems + bool(differing or only_polling or only_journal)


def compare_outputs(polling_lines, journal_lines):
    """Print the report and return how many kinds of difference were found."""
    polling = SingerOutput("polling", polling_lines)
    journal = SingerOutput("journal", journal_lines)
    problems = 0

    for stream in sorted(set(polling.emissions) | set(journal.emissions)):
        if stream not in journal.emissions:
            count = len(polling.emissions[stream])
            print(f"{stream}: only in the polling output ({count} records)")
            problems += 1
        elif stream not in polling.emissions:
            count = len(journal.emissions[stream])
            print(f"{stream}: only in the journal output ({count} records)")
            problems += 1
        else:
            problems += compare_stream(stream, polling, journal)

    unrecognized = sorted(polling.unrecognized + journal.unrecognized,
                          key=lambda item: (item[0], item[1]))
    print(f"unrecognized: {len(unrecognized)}")
    for label, line_number, reason in unrecognized[:LISTING_LIMIT]:
        print(f"    {label} output line {line_number}: {reason}")
    if len(unrecognized) > LISTING_LIMIT:
        print(f"    ... and {len(unrecognized) - LISTING_LIMIT} more")
    for output in (polling, journal):
        if output.ignored:
            counts = ", ".join(f"{kind} x{count}" for kind, count in sorted(output.ignored.items()))
            print(f"ignored in {output.label} output: {counts}")
    return problems + bool(unrecognized)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--polling-output", required=True)
    parser.add_argument("--journal-output", required=True)
    args = parser.parse_args()
    with open(args.polling_output, encoding="utf-8") as polling_file, \
            open(args.journal_output, encoding="utf-8") as journal_file:
        sys.exit(1 if compare_outputs(polling_file, journal_file) else 0)


if __name__ == "__main__":
    main()

import contextlib
import importlib.util
import io
import json
import pathlib
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[3] / "scripts" / "compare_singer_outputs.py"
spec = importlib.util.spec_from_file_location("compare_singer_outputs", SCRIPT)
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)


def schema(stream="contacts", key_properties=("id",)):
    return json.dumps({"type": "SCHEMA", "stream": stream, "key_properties": list(key_properties), "schema": {}})


def record(fields, stream="contacts"):
    return json.dumps({"type": "RECORD", "stream": stream, "record": fields})


def run(polling_lines, journal_lines):
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        problems = compare.compare_outputs(polling_lines, journal_lines)
    return problems, output.getvalue()


class CompareSingerOutputsTest(unittest.TestCase):
    def test_identical_outputs_report_nothing(self):
        lines = [schema(), record({"id": "1", "name": "a"}), '{"type": "STATE", "value": {}}']
        problems, report = run(lines, list(reversed(lines[:2])) + lines[2:])
        self.assertEqual(0, problems)
        self.assertIn("1 match, 0 differ", report)

    def test_association_lists_are_compared_in_order(self):
        def with_ids(*ids):
            results = [{"id": i} for i in ids]
            return [schema(), record({"id": "1", "associations": {"companies": {"results": results}}})]

        problems, report = run(with_ids("a", "b"), with_ids("b", "a"))
        self.assertEqual(1, problems)
        self.assertIn("associations.companies.results[0].id", report)

        problems, _ = run(with_ids("a", "b"), with_ids("a", "b"))
        self.assertEqual(0, problems)

        problems, report = run(with_ids("a", "b"), with_ids("a"))
        self.assertEqual(1, problems)
        self.assertIn("associations.companies.results", report)

    def test_version_history_lists_ignore_order(self):
        def with_versions(*values):
            versions = [{"value": v} for v in values]
            return [schema(), record({"id": "1", "properties": {"email": {"versions": versions}}})]

        problems, _ = run(with_versions("a", "b"), with_versions("b", "a"))
        self.assertEqual(0, problems)

    def test_records_in_one_output_and_streams_in_one_output_are_reported(self):
        polling = [schema(), record({"id": "1"}), record({"id": "2"}),
                   schema("deals", ["dealId"]), record({"dealId": 5}, "deals")]
        journal = [schema(), record({"id": "1"}), record({"id": "3"})]
        problems, report = run(polling, journal)
        self.assertEqual(2, problems)
        self.assertIn("1 only in polling, 1 only in journal", report)
        self.assertIn("only in polling: 2", report)
        self.assertIn("only in journal: 3", report)
        self.assertIn("deals: only in the polling output", report)

    def test_every_emission_of_a_key_is_compared(self):
        polling = [schema(), record({"id": "1", "v": 1}), record({"id": "1", "v": 2})]
        journal = [schema(), record({"id": "1", "v": 2})]
        problems, report = run(polling, journal)
        self.assertEqual(2, problems)
        self.assertIn("emitted more than once with different contents in the polling output", report)
        self.assertIn("emissions (contents on one side only)", report)

        problems, _ = run([schema(), record({"id": "1"}), record({"id": "1"})], [schema(), record({"id": "1"})])
        self.assertEqual(0, problems)

    def test_lines_that_cannot_be_classified_are_reported(self):
        lines = [schema(), record({"id": "1"}), "not json", '{"type": "WHAT"}',
                 record({"name": "no key"}), json.dumps({"type": "RECORD", "record": {"id": "9"}})]
        problems, report = run(lines, [schema(), record({"id": "1"})])
        self.assertEqual(1, problems)
        self.assertIn("unrecognized: 4", report)
        for reason in ("not valid JSON", "unknown message type 'WHAT'", "without its key", "without a stream"):
            self.assertIn(reason, report)


if __name__ == "__main__":
    unittest.main()

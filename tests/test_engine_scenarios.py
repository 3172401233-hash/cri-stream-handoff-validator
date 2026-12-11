import unittest

from cri_stream_handoff_validator.engine import HandoffStreamService, OpenRequest
from cri_stream_handoff_validator.limits import GenerationFencedError, MemoryLimits
from cri_stream_handoff_validator.limits import ResumeTokenError
from cri_stream_handoff_validator.protocol import StreamKind
from cri_stream_handoff_validator.scenarios import (
    run_all_scenarios,
    run_legacy_incident,
    run_memory_bounds_scenario,
    run_new_generation_scenario,
    run_resume_after_exit_scenario,
    run_resume_scenario,
)


class BuiltinScenarioTests(unittest.TestCase):
    def test_all_scenarios_pass(self):
        checks = run_all_scenarios()
        failed = [item for item in checks if not item["ok"]]
        if failed:
            details = []
            for item in failed:
                bad = {
                    key: value
                    for key, value in item["details"].get("checks", {}).items()
                    if value is False
                }
                details.append((item["name"], bad, item["details"].get("errors")))
            self.fail("failed scenarios: {}".format(details))
        self.assertGreaterEqual(len(checks), 12)

    def test_legacy_router_reproduces_each_stream_kind(self):
        for kind in StreamKind:
            with self.subTest(kind=kind.value):
                result = run_legacy_incident(kind)
                self.assertTrue(result["ok"], result["details"]["violations"])

    def test_resume_and_new_generation_for_each_kind(self):
        for kind in StreamKind:
            with self.subTest(path="resume", kind=kind.value):
                result = run_resume_scenario(kind)
                self.assertTrue(result["ok"], result["details"]["checks"])
            with self.subTest(path="new", kind=kind.value):
                result = run_new_generation_scenario(kind)
                self.assertTrue(result["ok"], result["details"]["checks"])

    def test_resume_after_exit_is_idempotent(self):
        result = run_resume_after_exit_scenario()
        self.assertTrue(result["ok"], result["details"]["checks"])

    def test_memory_bounds(self):
        result = run_memory_bounds_scenario()
        self.assertTrue(result["ok"], result["details"]["checks"])


class DirectFencingTests(unittest.TestCase):
    def test_unknown_resume_token_rejected(self):
        service = HandoffStreamService(MemoryLimits())
        with self.assertRaises(Exception):
            service.open_stream(OpenRequest(
                kind=StreamKind.EXEC, pod="p", resume_token="missing",
            ))

    def test_retired_resume_token_rejected_after_new_generation(self):
        service = HandoffStreamService(MemoryLimits())
        first = service.open_stream(OpenRequest(
            kind=StreamKind.EXEC, pod="p", stream_id="s", exec_id="e",
        ))
        service.open_stream(OpenRequest(
            kind=StreamKind.EXEC, pod="p", stream_id="s", exec_id="e",
        ))
        with self.assertRaises(ResumeTokenError):
            service.open_stream(OpenRequest(
                kind=StreamKind.EXEC, pod="p", stream_id="s",
                resume_token=first.resume_token,
            ))

    def test_old_connection_cannot_act_after_new_generation(self):
        service = HandoffStreamService(MemoryLimits())
        first = service.open_stream(OpenRequest(
            kind=StreamKind.EXEC, pod="p", stream_id="s", exec_id="e",
        ))
        second = service.open_stream(OpenRequest(
            kind=StreamKind.EXEC, pod="p", stream_id="s", exec_id="e",
        ))
        self.assertNotEqual(first.generation_id, second.generation_id)
        with self.assertRaises(GenerationFencedError):
            service.client_input(first.connection_id, first.stream_id,
                                 first.generation_id, 0, b"old")
        with self.assertRaises(GenerationFencedError):
            service.client_resize(first.connection_id, first.stream_id,
                                   first.generation_id, 1, 1)
        with self.assertRaises(GenerationFencedError):
            service.client_close(first.connection_id, first.stream_id,
                                 first.generation_id)
        self.assertEqual(second.generation_id, service.streams["s"].current_generation_id)

    def test_exit_publication_is_one_per_generation(self):
        service = HandoffStreamService(MemoryLimits())
        ack = service.open_stream(OpenRequest(kind=StreamKind.EXEC, pod="p"))
        first, created_first = service.publish_exit(ack.stream_id, ack.generation_id, 0)
        second, created_second = service.publish_exit(ack.stream_id, ack.generation_id, 137)
        self.assertTrue(created_first)
        self.assertFalse(created_second)
        self.assertEqual(first.code, 0)
        self.assertEqual(second.code, 0)
        self.assertEqual(service.connection(ack.connection_id).exit_codes, [0])

    def test_port_forward_rejects_resize(self):
        service = HandoffStreamService(MemoryLimits())
        ack = service.open_stream(OpenRequest(
            kind=StreamKind.PORT_FORWARD, pod="p", port=8080,
        ))
        with self.assertRaises(Exception):
            service.client_resize(ack.connection_id, ack.stream_id,
                                  ack.generation_id, 24, 80)


if __name__ == "__main__":
    unittest.main()

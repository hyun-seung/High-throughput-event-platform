import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
import observation


class ObservationTest(unittest.TestCase):
    def test_different_monotonic_offsets_cannot_qualify(self):
        from types import SimpleNamespace
        for offsets, expected in [(['monotonic 0 0', 'monotonic 0 0'], True),
                                  (['monotonic 0 0', 'monotonic 0 1'], False)]:
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                with patch.object(observation.subprocess, 'run', return_value=SimpleNamespace(returncode=0, stdout='true')):
                    with patch.object(observation.subprocess, 'check_output', side_effect=offsets):
                        observation.clock_namespace(path, 'owned-driver', threading.Event())
                self.assertEqual(expected, json.loads((path/'clock-namespace.json').read_text())['verified'])

    def test_capture_starts_all_three_requests_concurrently(self):
        barrier = threading.Barrier(3, timeout=5)
        def respond(*args, **kwargs):
            barrier.wait()
            return io.BytesIO(b'metric 1\n')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            with patch.object(observation.urllib.request, 'urlopen', side_effect=respond):
                stamps = observation.capture(path, 'before')
            self.assertEqual(3, len(stamps))
            self.assertTrue(all('error' not in s for s in stamps.values()))
            self.assertEqual(3, len(list(path.glob('*-before.prom'))))

    def test_slow_shifted_missing_or_late_warmup_invalidates_window(self):
        start_ms = 1797183816680
        start = start_ms * 1_000_000
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            for suffix, deadline in [('before', start), ('after', start + 10*10**9),
                                     ('warmup-1', start-10**9), ('warmup-2', start-10**9)]:
                stamps = {role: {'request_epoch_ns': deadline+50_000_000,
                                 'response_epoch_ns': deadline+150_000_000}
                          for role, _ in observation.ROLES}
                (path / (suffix+'-timestamps.json')).write_text(json.dumps(stamps))
            self.assertTrue(observation.quality(path, start_ms, 10)['valid'])
            file = path / 'before-timestamps.json'
            good = file.read_text()
            for request, response in [(start+50_000_000, start+301_000_000),
                                      (start+101_000_000, start+201_000_000)]:
                stamps = json.loads(good)
                stamps['api'].update(request_epoch_ns=request, response_epoch_ns=response)
                file.write_text(json.dumps(stamps))
                self.assertFalse(observation.quality(path, start_ms, 10)['valid'])
            file.write_text(good)
            warm = path / 'warmup-2-timestamps.json'
            stamps = json.loads(warm.read_text())
            stamps['sink']['response_epoch_ns'] = start+1
            warm.write_text(json.dumps(stamps))
            self.assertFalse(observation.quality(path, start_ms, 10)['valid'])
            warm.unlink()
            self.assertFalse(observation.quality(path, start_ms, 10)['valid'])


if __name__ == '__main__':
    unittest.main()

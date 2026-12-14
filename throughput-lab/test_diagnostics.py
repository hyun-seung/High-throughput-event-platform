import unittest
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import diagnostics


class DiagnosticsTest(unittest.TestCase):
    def test_only_finite_metrics_from_fixed_numeric_families(self):
        metrics = diagnostics.numeric('''# irrelevant comment
lab_admission_send_call_seconds_sum 0.15
kafka_producer_request_latency_max{client_id="synthetic"} 12
jvm_gc_pause_seconds_sum 0.03
environment_secret{value="must-not-copy"} 1
system_property_private 2
kafka_producer_request_latency_avg NaN
lab_admission_broken not-a-number
''')
        self.assertEqual(3, len(metrics))
        self.assertEqual(0.15, metrics['lab_admission_send_call_seconds_sum'])
        self.assertNotIn('must-not-copy', str(metrics))

    def test_resource_collectors_end_the_child_on_stdin_eof(self):
        real_popen = subprocess.Popen
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            def launch(command, **kwargs):
                self.assertIn('while read -r tick', command[-1])
                marker = str(kwargs['stdout'].name) + '.closed'
                child = 'import sys,pathlib\nfor line in sys.stdin: print("sample 1",flush=True)\npathlib.Path(sys.argv[1]).touch()'
                return real_popen([sys.executable, '-c', child, marker], **kwargs)
            stop = threading.Event()
            with patch.object(diagnostics.subprocess, 'run', return_value=SimpleNamespace(returncode=0, stdout='true')):
                with patch.object(diagnostics.subprocess, 'Popen', side_effect=launch):
                    worker = threading.Thread(target=diagnostics.resources, args=(path, 'owned-driver', stop))
                    worker.start()
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        if len(list(path.glob('*pressure.txt'))) == 3 and all(p.stat().st_size for p in path.glob('*pressure.txt')):
                            break
                        time.sleep(.01)
                    stop.set(); worker.join(6)
            self.assertFalse(worker.is_alive())
            self.assertEqual(3, len(list(path.glob('*.closed'))))


if __name__ == '__main__':
    unittest.main()

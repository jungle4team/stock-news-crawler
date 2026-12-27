import unittest

from launch_agents import JOBS


class ScheduleTests(unittest.TestCase):
    def test_only_publisher_job_is_installed(self):
        self.assertEqual(JOBS, [("body", "--pending-only", 2)])
        self.assertEqual(len(range(JOBS[0][2], 60, 5)), 12)

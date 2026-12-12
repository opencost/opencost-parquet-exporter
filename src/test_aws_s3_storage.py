""" Test cases for the S3 storage backend."""
import os
import tempfile
import unittest
import pandas as pd
from opencost_parquet_exporter import get_config
from storage.aws_s3_storage import S3Storage


class TestLocalExport(unittest.TestCase):
    """Without a bucket, the export is written to the local directory."""

    def test_save_data_local_without_s3_bucket(self):
        """A config with no s3_bucket key must save under file_key_prefix."""
        with tempfile.TemporaryDirectory() as tmp:
            config = get_config(
                window_start='2024-05-27T00:00:00Z',
                window_end='2024-05-27T23:59:59Z',
                file_key_prefix=tmp,
            )
            self.assertNotIn('s3_bucket', config)
            uri = S3Storage().save_data(pd.DataFrame({'cpuCost': [1.0]}), config)
            self.assertIsNotNone(uri)
            self.assertTrue(os.path.isfile(os.path.join(
                tmp, 'year=2024', 'month=5', 'day=27', 'k8s_opencost.parquet')))


if __name__ == '__main__':
    unittest.main()

""" Test cases for the GCP Cloud Storage backend."""
import os
import unittest
from unittest.mock import patch
import pandas as pd
from opencost_parquet_exporter import get_config, save_result


def gcp_env(**extra):
    """Return the environment for a GCP export, plus any extra variables."""
    env = {
        'OPENCOST_PARQUET_STORAGE_BACKEND': 'gcp',
        'OPENCOST_PARQUET_GCP_BUCKET_NAME': 'test-bucket',
        'OPENCOST_PARQUET_WINDOW_START': '2026-12-01T00:00:00Z',
        'OPENCOST_PARQUET_WINDOW_END': '2026-12-01T23:59:59Z',
    }
    env.update(extra)
    return env


class TestGCPStorageCredentials(unittest.TestCase):
    """How the GCP backend picks credentials, driven through save_result."""

    @patch('storage.gcp_storage.storage.Client')
    def test_default_credentials_when_json_unset(self, mock_client):
        """No credentials JSON means default credentials, as the README documents."""
        with patch.dict(os.environ, gcp_env(), clear=True):
            config = get_config()
        save_result(pd.DataFrame({'cpuCost': [1.0]}), config)
        mock_client.assert_called_once_with()

    @patch('storage.gcp_storage.storage.Client')
    def test_default_credentials_when_json_is_empty_object(self, mock_client):
        """An empty JSON object carries no service account either."""
        with patch.dict(os.environ,
                        gcp_env(OPENCOST_PARQUET_GCP_CREDENTIALS_JSON='{}'),
                        clear=True):
            config = get_config()
        save_result(pd.DataFrame({'cpuCost': [1.0]}), config)
        mock_client.assert_called_once_with()

    @patch('storage.gcp_storage.service_account.Credentials.from_service_account_info')
    @patch('storage.gcp_storage.storage.Client')
    def test_service_account_used_when_json_set(self, mock_client, mock_from_info):
        """A credentials JSON is still used to build service account credentials."""
        keys = '{"type": "service_account", "client_email": "a@b.iam.gserviceaccount.com"}'
        with patch.dict(os.environ,
                        gcp_env(OPENCOST_PARQUET_GCP_CREDENTIALS_JSON=keys),
                        clear=True):
            config = get_config()
        save_result(pd.DataFrame({'cpuCost': [1.0]}), config)
        mock_from_info.assert_called_once_with(config['gcp_credentials'])
        mock_client.assert_called_once_with(
            credentials=mock_from_info.return_value)


if __name__ == '__main__':
    unittest.main()

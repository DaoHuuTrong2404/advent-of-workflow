import sys
from pathlib import Path
from unittest.mock import MagicMock, patch
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import SupplierClosedError, order_replacement, test_tube


def test_test_tube_persists_attempts_and_recovers():
    mock_client = MagicMock()
    mock_client.get_state.side_effect = [
        MagicMock(data=b""),
        MagicMock(data=b"1"),
        MagicMock(data=b"2"),
    ]
    with patch("activities.DaprClient") as dapr_cls:
        dapr_cls.return_value.__enter__.return_value = mock_client
        req = {"instanceId": "inst-1", "tubeId": "T1", "failFirst": 2}
        with pytest.raises(RuntimeError, match="flickered on attempt 1"):
            test_tube.__wrapped__(None, req)
        with pytest.raises(RuntimeError, match="flickered on attempt 2"):
            test_tube.__wrapped__(None, req)
        res = test_tube.__wrapped__(None, req)
        assert res == {"tubeId": "T1", "attempts": 3}


def test_order_replacement_raises_when_supplier_closed():
    with pytest.raises(SupplierClosedError, match="supplier closed"):
        order_replacement.__wrapped__(
            None, {"wornTubes": ["T1", "T3", "T5"], "supplier": "closed"}
        )

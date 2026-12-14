import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import SupplierClosedError, order_replacement


def test_order_replacement_raises_when_supplier_closed():
    with pytest.raises(SupplierClosedError, match="supplier closed"):
        order_replacement.__wrapped__(
            None, {"wornTubes": ["T1", "T3", "T5"], "supplier": "closed"}
        )

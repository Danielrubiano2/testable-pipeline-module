import pytest

from scheduled_sales.job import InputError, read_sales


@pytest.mark.parametrize("contents", [
    "region,value\nEast,1\n",
    "region,amount_cents\nEast,-1\n",
    "region,amount_cents\n,1\n",
    "region,amount_cents\nEast,9223372036854775808\n",
    "region,amount_cents\nEast,1,extra\n",
])
def test_bad_input_is_rejected(tmp_path, contents):
    source = tmp_path / "bad.csv"
    source.write_text(contents, encoding="utf-8")
    with pytest.raises(InputError):
        read_sales(source)

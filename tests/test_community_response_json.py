"""SDK-free Community response decoding boundaries."""

import pytest

from medre.adapters.session.community import _decode_response


@pytest.mark.parametrize(
    "data",
    [
        b'{"id":1,"id":2}',
        b'[{"seqno":1,"seqno":2}]',
        b'{"posted":NaN}',
        b'{"posted":Infinity}',
        b'{"posted":1e1000}',
        b'"\xff"',
        '{"id":1}'.encode("utf-16"),
    ],
)
def test_invalid_or_ambiguous_json_is_refused(data):
    with pytest.raises(ValueError):
        _decode_response(data)


def test_valid_response_preserves_wire_facts():
    assert _decode_response(bytearray(b'[{"id":1,"seqno":2}]')) == [
        {"id": 1, "seqno": 2}
    ]

import pytest

from pymemcache.fallback import FallbackClient
from pymemcache.test.utils import MockMemcacheClient


class FakeGetsClient:
    def __init__(self, contents):
        self.contents = contents

    def gets_many(self, keys):
        return {
            key: (self.contents[key], 1) for key in keys if key in self.contents
        }

    def close(self):
        pass


@pytest.mark.unit()
def test_get_many_falls_back_for_missing_keys():
    primary = MockMemcacheClient()
    primary.set(b"a", b"new")
    fallback = MockMemcacheClient()
    fallback.set(b"a", b"old")
    fallback.set(b"b", b"old")

    client = FallbackClient([primary, fallback])

    # "a" comes from the primary cache, "b" only exists in the fallback
    assert client.get_many([b"a", b"b"]) == {b"a": b"new", b"b": b"old"}


@pytest.mark.unit()
def test_get_many_returns_empty_dict_on_total_miss():
    client = FallbackClient([MockMemcacheClient(), MockMemcacheClient()])

    assert client.get_many([b"missing"]) == {}


@pytest.mark.unit()
def test_gets_many_falls_back_for_missing_keys():
    client = FallbackClient(
        [FakeGetsClient({b"a": b"new"}), FakeGetsClient({b"a": b"old", b"b": b"old"})]
    )

    assert client.gets_many([b"a", b"b"]) == {
        b"a": (b"new", 1),
        b"b": (b"old", 1),
    }
    assert client.gets_many([b"missing"]) == {}

"""Phiên bản hóa Gold bằng tag Nessie: tên tag, gọi đúng REST API, chỉ giữ N tag gần nhất."""

from datetime import datetime

import common.versioning as v


def test_tag_name_sorts_by_time():
    a = v.tag_name(datetime(2026, 12, 13, 9, 5, 7), "ca33ee4b-26f2-4a9e")
    b = v.tag_name(datetime(2026, 12, 14, 1, 0, 0), "00000000-0000")
    assert a == "gold-20261213T090507-ca33ee4b"
    assert sorted([b, a]) == [a, b]


def test_tags_to_delete_keeps_newest():
    tags = [(f"gold-2026121{i}T000000-x", f"h{i}") for i in range(5)]
    assert v.tags_to_delete(tags, 3) == tags[:2]
    assert v.tags_to_delete(tags, 10) == []


def test_create_list_prune_call_nessie_api(monkeypatch):
    calls = []
    tags = {"gold-20261201T000000-a": "h1", "gold-20261202T000000-b": "h2",
            "gold-20261203T000000-c": "h3", "release-1": "h9"}

    def fake(method, url, body=None):
        calls.append((method, url, body))
        if method == "GET" and url.endswith("/trees/main"):
            return {"reference": {"type": "BRANCH", "name": "main", "hash": "abc123"}}
        if method == "GET":
            return {"references": [{"type": "TAG", "name": n, "hash": h}
                                   for n, h in tags.items()], "hasMore": False}
        return {}

    monkeypatch.setattr(v, "_request", fake)
    assert v.create_tag("http://n/api/v2", "gold-x") == "abc123"
    assert calls[1] == ("POST", "http://n/api/v2/trees?name=gold-x&type=TAG",
                        {"type": "BRANCH", "name": "main", "hash": "abc123"})

    calls.clear()
    deleted = v.prune_tags("http://n/api/v2", keep=2)
    assert deleted == ["gold-20261201T000000-a"]            # tag khác tiền tố không bị đụng
    assert ("DELETE", "http://n/api/v2/trees/gold-20261201T000000-a@h1", None) in calls

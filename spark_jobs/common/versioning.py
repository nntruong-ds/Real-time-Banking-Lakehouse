"""
Phiên bản hóa kết quả Gold bằng TAG của Nessie (giống git tag cho cả lakehouse).

Sau mỗi lần job gold xuất bản (qua cổng chất lượng), gắn tag "gold-<thời gian>-<run_id>" vào
commit hiện tại của nhánh main. Tag giữ nguyên TOÀN BỘ các bảng đúng như lúc đó: scorecard,
trọng số, đặc trưng, cảnh báo, dữ liệu Silver đã học. Nhờ vậy:
  - biết một cảnh báo do phiên bản scorecard nào sinh ra (cột run_id ở các bảng gold +
    cột nessie_tag ở model_metrics),
  - đọc lại / huấn luyện lại đúng như cũ: trỏ catalog vào tag thay vì main, ví dụ Spark
    --conf spark.sql.catalog.lakehouse.uri=http://nessie:19120/iceberg/<tag>/

Tag giữ file khỏi bị Nessie GC xóa, nên chỉ giữ GOLD_TAG_KEEP tag gần nhất (mặc định 10).
Gọi REST API v2 của Nessie bằng urllib (thư viện chuẩn), không cần thêm thư viện.
"""

import json
import urllib.parse
import urllib.request
from datetime import datetime

TAG_PREFIX = "gold-"


def _request(method: str, url: str, body: dict = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read() or b"{}")


def tag_name(run_time: datetime, run_id: str) -> str:
    """gold-20261213T153012-ca33ee4b: sắp xếp theo tên = sắp xếp theo thời gian."""
    return f"{TAG_PREFIX}{run_time:%Y%m%dT%H%M%S}-{run_id[:8]}"


def create_tag(api: str, name: str, branch: str = "main") -> str:
    """Gắn tag `name` vào commit hiện tại của `branch`. Trả về hash của commit được gắn."""
    head = _request("GET", f"{api}/trees/{urllib.parse.quote(branch)}")["reference"]
    query = urllib.parse.urlencode({"name": name, "type": "TAG"})
    _request("POST", f"{api}/trees?{query}", {"type": "BRANCH", "name": branch,
                                              "hash": head["hash"]})
    return head["hash"]


def list_tags(api: str, prefix: str = TAG_PREFIX) -> list:
    """[(tên, hash)] của các tag bắt đầu bằng `prefix`, cũ -> mới."""
    query = urllib.parse.urlencode({"filter": "refType == 'TAG'"})
    refs, token = [], None
    while True:
        page = _request("GET", f"{api}/trees?{query}" + (f"&pageToken={token}" if token else ""))
        refs += page.get("references", [])
        token = page.get("token")
        if not page.get("hasMore") or not token:
            break
    return sorted((r["name"], r["hash"]) for r in refs if r["name"].startswith(prefix))


def tags_to_delete(tags: list, keep: int) -> list:
    """Các tag cũ nhất vượt quá `keep` tag gần nhất."""
    return tags[:-keep] if keep > 0 else list(tags)


def prune_tags(api: str, keep: int, prefix: str = TAG_PREFIX) -> list:
    """Xóa tag gold cũ, chỉ giữ `keep` tag gần nhất. Trả về tên các tag đã xóa."""
    deleted = []
    for name, ref_hash in tags_to_delete(list_tags(api, prefix), keep):
        _request("DELETE", f"{api}/trees/{urllib.parse.quote(name)}@{ref_hash}")
        deleted.append(name)
    return deleted

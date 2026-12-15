"""
Chấm điểm EBM (Explainable Boosting Machine) bằng Python THUẦN — không cần numpy hay interpret.

EBM là mô hình cộng: điểm = hệ số chặn + Σ f(đặc trưng) + Σ f(cặp đặc trưng). Mỗi f là một
BẢNG TRA: giá trị -> ô (theo các điểm cắt) -> điểm. Vì vậy một EBM đã học xong xuất được thành
JSON (ml/challenger_ebm.py, hàm export_ebm) và chấm điểm ở bất cứ đâu, kể cả trong job Spark mà
image không có numpy — đúng tới 1e-15 so với ExplainableBoostingClassifier.decision_function
(kiểm tra lúc xuất mô hình).

Quy ước ô (giống interpret 0.7): với đặc trưng liên tục có điểm cắt c_1 < ... < c_n:
    ô 0 = thiếu giá trị (None / NaN), ô k = bisect_right(c, x) + 1  (1..n+1), ô n+2 = không dùng
với đặc trưng danh mục: ô 0 = thiếu, ô theo bảng {giá trị: ô}, giá trị lạ = len(bảng) + 1.
Thành phần cặp dùng bộ điểm cắt riêng (thô hơn) của từng đặc trưng.

Lý do cảnh báo = các thành phần có đóng góp dương lớn nhất, ví dụ
    "amount=800-1200", "category=shopping_net", "hour_of_day=22-23 & secs_since_prev=<60".
"""

import bisect
import json
import math


def _missing(v) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def _fmt(x: float) -> str:
    return f"{x:,.0f}" if abs(x) >= 100 else f"{x:g}"


class EbmModel:
    """Mô hình EBM nạp từ JSON do export_ebm tạo ra."""

    def __init__(self, spec: dict):
        self.intercept = float(spec["intercept"])
        self.features = spec["features"]                 # tên đặc trưng theo thứ tự đầu vào
        self.terms = []
        for t in spec["terms"]:
            bins = [self._bins(b) for b in t["bins"]]
            shape = t["shape"]
            strides = [1] * len(shape)
            for i in range(len(shape) - 2, -1, -1):
                strides[i] = strides[i + 1] * shape[i + 1]
            self.terms.append((t["name"], t["features"], bins, strides, t["scores"]))

    @staticmethod
    def _bins(b: dict) -> dict:
        if b["kind"] == "nominal":
            return {"kind": "nominal", "map": {str(k): int(v) for k, v in b["map"].items()}}
        return {"kind": "continuous", "cuts": [float(c) for c in b["cuts"]]}

    @classmethod
    def from_json(cls, text: str) -> "EbmModel":
        return cls(json.loads(text))

    @staticmethod
    def _index(b: dict, value) -> int:
        if _missing(value):
            return 0
        if b["kind"] == "nominal":
            return b["map"].get(str(value), len(b["map"]) + 1)
        return bisect.bisect_right(b["cuts"], float(value)) + 1

    @staticmethod
    def _label(feature: str, b: dict, idx: int, value) -> str:
        if idx == 0:
            return f"{feature}=missing"
        if b["kind"] == "nominal":
            return f"{feature}={value}"
        cuts = b["cuts"]
        if idx == 1:
            return f"{feature}=<{_fmt(cuts[0])}"
        if idx > len(cuts):
            return f"{feature}=>={_fmt(cuts[-1])}"
        return f"{feature}={_fmt(cuts[idx - 2])}-{_fmt(cuts[idx - 1])}"

    def contributions(self, row: dict) -> list:
        """[(nhãn thành phần, đóng góp)] cho một giao dịch (row: {tên đặc trưng: giá trị})."""
        out = []
        for name, feats, bins, strides, scores in self.terms:
            pos, labels = 0, []
            for f, b, st in zip(feats, bins, strides):
                idx = self._index(b, row.get(f))
                pos += idx * st
                labels.append(self._label(f, b, idx, row.get(f)))
            out.append((" & ".join(labels), scores[pos]))
        return out

    def score(self, row: dict) -> float:
        return self.intercept + sum(c for _, c in self.contributions(row))

    def score_and_reasons(self, row: dict, k: int = 3) -> tuple:
        """(điểm log-odds, tối đa k lý do có đóng góp dương lớn nhất)."""
        contribs = self.contributions(row)
        top = sorted((c for c in contribs if c[1] > 0), key=lambda c: -c[1])[:k]
        return self.intercept + sum(c for _, c in contribs), [label for label, _ in top]

"""
Sinh dữ liệu DEMO đúng định dạng Sparkov (fraudTrain.csv + fraudTest.csv) để chạy thử cả pipeline
mà không cần tải dataset từ Kaggle (Kaggle bắt đăng nhập).

    python3 scripts/tao_du_lieu_demo.py datasets/demo            # ~20k + ~8k giao dịch

Khác tests/sample_data.py (nhãn gian lận ngẫu nhiên, chỉ để test định dạng): ở đây gian lận có
QUY LUẬT giống dữ liệu thật — thẻ bị lộ thì trong vài giờ có một loạt giao dịch ban đêm, số tiền
lớn, mua online / ở xa — nên scorecard học được và các con số precision/recall có ý nghĩa.
Thời gian trải 2019-01 -> 2020-12 để khớp ranh giới TRAIN / VALIDATION / TEST của job gold.
Cùng SEED -> cùng dữ liệu.
"""

import os
import random
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tests"))
from sample_data import JOBS, write_csv  # noqa: E402

CATEGORIES = ["grocery_pos", "gas_transport", "home", "kids_pets", "food_dining",
              "health_fitness", "personal_care", "entertainment", "travel",
              "shopping_pos", "shopping_net", "misc_net", "misc_pos", "grocery_net"]
ONLINE = ["shopping_net", "misc_net", "grocery_net"]
MERCHANTS = ["fraud_Rippin, Kub and Mann", "fraud_Heller, Gutmann and Zieme",
             "fraud_Lind-Buckridge", "fraud_Kutch, Hermiston and Farrell",
             "fraud_Keeling-Crist", "fraud_Kilback LLC", "fraud_Bashirian Group"]
SPLIT = datetime(2020, 6, 21, 12, 14)
START, END = datetime(2019, 1, 1), datetime(2020, 12, 31)


def make_cards(rng: random.Random, n: int) -> list:
    return [{"cc_num": str(rng.randrange(10**15, 10**16)), "first": f"First{i}",
             "last": f"Last{i}", "gender": rng.choice("FM"),
             "street": f"{rng.randint(1, 999)} Example St", "city": f"City{i % 40}",
             "state": rng.choice(["NC", "WA", "TX", "CA", "NY", "PA"]),
             "zip": str(rng.randint(10000, 99999)),
             "lat": rng.uniform(25, 48), "long": rng.uniform(-123, -70),
             "city_pop": rng.randint(100, 2_000_000), "job": rng.choice(JOBS),
             "dob": f"{rng.randint(1940, 2002)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}"}
            for i in range(n)]


def row(rng, i, card, t, category, amount, fraud, far=False) -> dict:
    spread = 2.0 if far else 0.6
    return {"": str(i), "trans_date_trans_time": t.strftime("%Y-%m-%d %H:%M:%S"),
            "cc_num": card["cc_num"], "merchant": rng.choice(MERCHANTS), "category": category,
            "amt": f"{amount:.2f}", "first": card["first"], "last": card["last"],
            "gender": card["gender"], "street": card["street"], "city": card["city"],
            "state": card["state"], "zip": card["zip"], "lat": f"{card['lat']:.4f}",
            "long": f"{card['long']:.4f}", "city_pop": str(card["city_pop"]), "job": card["job"],
            "dob": card["dob"], "trans_num": f"{rng.getrandbits(128):032x}",
            "unix_time": str(int(t.timestamp())),
            "merch_lat": f"{card['lat'] + rng.uniform(-spread, spread):.6f}",
            "merch_long": f"{card['long'] + rng.uniform(-spread, spread):.6f}",
            "is_fraud": "1" if fraud else "0"}


def make_transactions(n_normal: int = 25000, n_sprees: int = 200, n_bursts: int = 120,
                      n_cards: int = 300, seed: int = 2020) -> list:
    rng = random.Random(seed)
    cards = make_cards(rng, n_cards)
    span = (END - START).total_seconds()
    out = []
    for _ in range(n_normal):                     # bình thường: phần lớn ban ngày, tiền nhỏ
        t = START + timedelta(seconds=rng.uniform(0, span))
        if rng.random() < 0.04:                   # ...nhưng có người mua online ban đêm, tiền lớn
            t = t.replace(hour=rng.choice([22, 23, 0, 1, 2]))
            out.append((t, rng.choice(cards), rng.choice(ONLINE), rng.uniform(200, 1100),
                        False, False))
            continue
        t = t.replace(hour=min(23, max(6, int(rng.gauss(14, 3.5)))))
        out.append((t, rng.choice(cards), rng.choice(CATEGORIES),
                    min(rng.lognormvariate(3.5, 0.9), 1500.0), False, False))
    for _ in range(n_sprees):                     # người thật cũng có lúc mua dồn dập
        card, t = rng.choice(cards), START + timedelta(seconds=rng.uniform(0, span))
        night = rng.random() < 0.25
        t = t.replace(hour=rng.choice([21, 22, 23, 0]) if night else rng.randint(9, 20))
        for _ in range(rng.randint(3, 7)):
            t += timedelta(minutes=rng.randint(3, 40))
            category = rng.choice(ONLINE + ["travel", "shopping_pos"]) if night \
                else rng.choice(CATEGORIES)
            out.append((t, card, category, rng.uniform(80, 900), False, rng.random() < 0.3))
    for _ in range(n_bursts):                     # thẻ bị lộ: 3-8 giao dịch dồn dập trong vài giờ
        card, t = rng.choice(cards), START + timedelta(seconds=rng.uniform(0, span))
        sneaky = rng.random() < 0.2               # 20%: ban ngày, tiền nhỏ, khó phát hiện
        t = t.replace(hour=rng.randint(9, 18) if sneaky else rng.choice([22, 23, 0, 1, 2, 3]),
                      minute=rng.randint(0, 59))
        for _ in range(rng.randint(3, 8)):
            t += timedelta(minutes=rng.randint(2, 50))
            if sneaky:
                category, amount = rng.choice(CATEGORIES), min(rng.lognormvariate(3.8, 0.8), 600)
            else:
                category, amount = rng.choice(ONLINE + ["shopping_pos", "travel"]), \
                    rng.uniform(250, 1200)
            out.append((t, card, category, amount, True, rng.random() < 0.5))
    out.sort(key=lambda x: x[0])
    return [row(rng, i, card, t, cat, amt, fraud, far)
            for i, (t, card, cat, amt, fraud, far) in enumerate(out)]


def main(dest: str) -> None:
    os.makedirs(dest, exist_ok=True)
    rows = make_transactions()
    cut = SPLIT.strftime("%Y-%m-%d %H:%M:%S")
    train = [r for r in rows if r["trans_date_trans_time"] < cut]
    test = rows[len(train):]                      # rows đã xếp theo thời gian
    for name, part in (("fraudTrain.csv", train), ("fraudTest.csv", test)):
        write_csv(part, os.path.join(dest, name))
        frauds = sum(r["is_fraud"] == "1" for r in part)
        print(f"{os.path.join(dest, name)}: {len(part):,} giao dich, {frauds:,} gian lan")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "datasets/demo")

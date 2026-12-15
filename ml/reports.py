"""
Báo cáo (DS-4): vẽ biểu đồ và phân tích lỗi từ các bảng Gold, ghi vào reports/.

    gold.transaction_features (TEST) ─► precision–recall, calibration, phân tích gian lận lọt
    gold.backtest_metrics            ─► AP theo tháng + khoảng tin cậy, scorecard vs EBM
    gold.feature_drift               ─► heatmap PSI đặc trưng x tháng
    gold.model_registry              ─► mô hình champion (ghi trong chú thích)

Mọi con số trong reports/ do script này tính lại từ bảng — không chép tay. Chạy lại sau mỗi lần
job gold / challenger để biểu đồ khớp dữ liệu mới nhất.

Chạy:   docker compose --profile jobs run --rm reports      (~1 phút)
"""

import os
import sys
from datetime import datetime, timezone
from math import exp

import matplotlib
import matplotlib.ticker
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

sys.path.insert(0, os.path.dirname(__file__))
from challenger_ebm import catalog, current_champion, latest_rows  # noqa: E402
from error_analysis import (ESCAPED, STATUSES, amount_band, escape_by,  # noqa: E402
                            fraud_status, reason_term, summarize)
from metrics import CALIB_EDGES, average_precision, calibration_table, ece  # noqa: E402

OUT = os.getenv("REPORTS_DIR", "/opt/app/reports")
FIG = os.path.join(OUT, "figures")

# Bảng màu: palette tham chiếu (nền sáng) — chữ dùng màu chữ, không dùng màu series
SURFACE, INK, INK2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
BLUE, ORANGE, AQUA, YELLOW = "#2a78d6", "#eb6834", "#1baf7a", "#eda100"
BLUE_RAMP = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
STATUS_COLORS = dict(zip(STATUSES, [BLUE, AQUA, ORANGE, YELLOW]))
STATUS_LABELS = {"caught": "Alerted", "after_card_alert": "Missed, card already flagged",
                 "before_card_alert": "Missed before first alert",
                 "card_never_alerted": "Missed, card never flagged"}


def log(msg: str) -> None:
    print(f"[reports] {msg}", flush=True)


def style():
    plt.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "font.size": 10, "text.color": INK, "axes.labelcolor": INK2, "axes.edgecolor": GRID,
        "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True, "grid.color": GRID,
        "grid.linewidth": 0.6, "axes.spines.top": False, "axes.spines.right": False,
        "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlelocation": "left",
        "legend.frameon": False,
    })


def save(fig, name: str) -> None:
    fig.savefig(os.path.join(FIG, name), dpi=150, bbox_inches="tight")
    plt.close(fig)
    log(f"   reports/figures/{name}")


def pr_curve(scores, labels, alerts, ap):
    order = np.argsort(-scores, kind="stable")
    y = labels[order]
    tp = np.cumsum(y)
    pos = np.flatnonzero(y)                  # đường PR chỉ đổi ở các vị trí gian lận
    precision, recall = tp[pos] / (pos + 1), tp[pos] / y.sum()
    a = alerts.astype(bool)
    op_p, op_r = labels[a].mean(), labels[a].sum() / labels.sum()
    fig, ax = plt.subplots(figsize=(7, 4.6))
    ax.plot(recall, precision, color=BLUE, lw=2)
    ax.axhline(labels.mean(), color=INK2, lw=1, ls="--")
    ax.text(0.01, labels.mean() + 0.02, f"fraud rate {labels.mean():.2%} (random ranking)",
            color=INK2, fontsize=9)
    ax.plot([op_r], [op_p], "o", ms=9, color=BLUE, mec=SURFACE, mew=2)
    ax.annotate(f"operating point\nP {op_p:.3f}, R {op_r:.3f}\n(threshold chosen on validation)",
                (op_r, op_p), xytext=(-150, -70), textcoords="offset points", fontsize=9,
                color=INK, arrowprops={"arrowstyle": "-", "color": INK2, "lw": 0.8})
    ax.set(xlim=(0, 1), ylim=(0, 1.02), xlabel="Recall (share of fraud transactions alerted)",
           ylabel="Precision (share of alerts that are fraud)")
    ax.set_title(f"Champion EBM on TEST, Jul–Dec 2020 (out-of-time) — AP {ap:.3f}")
    save(fig, "pr_curve.png")
    return op_p, op_r


def backtest_chart(bt):
    fig, ax = plt.subplots(figsize=(7, 4.2))
    months = sorted(bt["month"].unique())
    x = np.arange(len(months))
    for model, color, label, dx in (("scorecard", ORANGE, "Scorecard (WoE + logistic)", -0.06),
                                    ("ebm", BLUE, "EBM (champion)", 0.06)):
        d = bt[bt["model"] == model].set_index("month").reindex(months)
        if d["average_precision"].isna().all():
            continue
        ap = d["average_precision"].to_numpy(float)
        err = np.vstack([ap - d["ap_ci_low"].to_numpy(float), d["ap_ci_high"].to_numpy(float) - ap])
        ax.errorbar(x + dx, ap, yerr=err, color=color, lw=2, marker="o", ms=7, capsize=3,
                    mec=SURFACE, mew=1.5, label=label)
        ax.text(x[-1] + 0.15, ap[-1], f"{label.split(' (')[0]}  {np.nanmean(ap):.3f} mean",
                color=INK, fontsize=9, va="center")
    ax.set_xticks(x, months)
    ax.set_xlim(-0.4, len(months) - 0.4)
    ax.set_ylabel("Average precision (95% CI, card-block bootstrap)")
    ax.set_title("Monthly backtest: retrain each month, 7-day label delay")
    ax.legend(loc="lower left", fontsize=9)
    save(fig, "backtest_ap.png")


def psi_heatmap(drift):
    periods = sorted(p for p in drift["period"].unique() if p != "test")
    feats = sorted(drift["feature"].unique())
    grid = (drift[drift["period"] != "test"].pivot(index="feature", columns="period", values="psi")
            .reindex(index=feats, columns=periods))
    vals = grid.to_numpy(float)
    vmax = max(0.3, float(np.nanmax(vals)))
    fig, ax = plt.subplots(figsize=(7.5, 0.42 * len(feats) + 1.4))
    ax.imshow(vals, cmap=LinearSegmentedColormap.from_list("blue", BLUE_RAMP), vmin=0, vmax=vmax,
              aspect="auto")
    ax.grid(False)
    for i in range(len(feats)):
        for j in range(len(periods)):
            v = vals[i, j]
            if np.isnan(v):
                continue
            ax.text(j, i, f"{v:.2f}" + (" !" if v > 0.25 else ""), ha="center", va="center",
                    fontsize=8.5, color=SURFACE if v > 0.55 * vmax else INK,
                    fontweight="bold" if v > 0.25 else "normal")
    ax.set_xticks(range(len(periods)), periods)
    ax.set_yticks(range(len(feats)), feats)
    ax.tick_params(length=0)
    ax.set_title("Population stability (PSI) vs TRAIN, by month  —  ! = above 0.25")
    save(fig, "psi_heatmap.png")


def calibration_chart(scores, probs, labels):
    raw = [1 / (1 + exp(-s)) for s in scores]
    fig, ax = plt.subplots(figsize=(5.6, 5))
    lo = 1e-4
    ax.plot([lo, 1], [lo, 1], color=INK2, lw=1, ls="--")
    ax.text(2e-4, 4e-4, "perfect calibration", color=INK2, fontsize=9, rotation=40)
    for p, color, label in ((raw, ORANGE, f"raw EBM score  (ECE {ece(raw, labels):.4f})"),
                            (probs, BLUE, f"after Platt scaling  (ECE {ece(probs, labels):.4f})")):
        tab = calibration_table(p, labels)
        xs = [max(r[2], lo) for r in tab]
        ys = [max(r[3], lo) for r in tab]
        ax.plot(xs, ys, color=color, lw=2, marker="o", ms=8, mec=SURFACE, mew=1.5, label=label)
    ax.set(xscale="log", yscale="log", xlim=(lo, 1.2), ylim=(lo, 1.2),
           xlabel="Mean predicted fraud probability (bin)", ylabel="Observed fraud rate (bin)")
    ax.set_title("Calibration on TEST")
    ax.legend(loc="upper left", fontsize=9)
    save(fig, "calibration.png")


def outcomes_chart(summary):
    fig, ax = plt.subplots(figsize=(7.5, 2.6))
    for row, idx, title in ((1, 2, "Fraud transactions"), (0, 4, "Fraud amount ($)")):
        left = 0.0
        for r in summary:
            share = r[idx]
            ax.barh(row, share, left=left, color=STATUS_COLORS[r[0]], height=0.6,
                    edgecolor=SURFACE, linewidth=2, label=STATUS_LABELS[r[0]] if row else None)
            if share >= 0.04:
                ax.text(left + share / 2, row, f"{share:.0%}", ha="center", va="center",
                        fontsize=9, color=INK)
            left += share
    ax.set_yticks([0, 1], ["Fraud amount ($)", "Fraud transactions"])
    ax.set_xlim(0, 1)
    ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0))
    ax.grid(False)
    ax.tick_params(length=0)
    ax.legend(ncol=2, fontsize=8.5, loc="lower left", bbox_to_anchor=(0, 1.02))
    save(fig, "fraud_outcomes.png")


def md_table(header: list, rows: list) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def error_report(test, statuses, champ, op_p, op_r) -> str:
    labels, alerts = test["is_fraud"].to_numpy(int), test["is_alert"].to_numpy(bool)
    summary = summarize(statuses, test["amount"].tolist())
    fraud = test[labels == 1].copy()
    fraud["status"] = [s for s in statuses if s is not None]
    fraud["escaped"] = fraud["status"].isin(ESCAPED)
    fraud["band"] = [amount_band(a) for a in fraud["amount"]]
    caught_n, after_n = summary[0][1], summary[1][1]
    esc_n = sum(r[1] for r in summary if r[0] in ESCAPED)
    esc_amt = sum(r[4] for r in summary if r[0] in ESCAPED)

    def pct(x):
        return f"{x:.1%}"

    parts = [
        "# Error analysis: which frauds does the champion miss?",
        "",
        f"_Generated by `ml/reports.py` on {datetime.now(timezone.utc):%Y-%m-%d} from "
        f"`gold.transaction_features` (TEST, Jul–Dec 2020). Champion: EBM "
        f"`{(champ or {}).get('model_id', 'n/a')[:8]}`, threshold chosen on validation; "
        f"precision {op_p:.3f}, transaction recall {op_r:.3f}._",
        "",
        "## 1. Missed transactions are mostly harmless",
        "",
        "A bank blocks a card after the first confirmed alert, so a fraud transaction missed "
        "*after* that point costs nothing. Every TEST fraud falls in exactly one group:",
        "",
        md_table(["Outcome", "Fraud transactions", "Share", "Fraud amount ($)", "Share of $"],
                 [(STATUS_LABELS[s], f"{n:,}", pct(p), f"{a:,.0f}", pct(pa))
                  for s, n, p, a, pa in summary]),
        "",
        f"- {caught_n + after_n:,} of {len(fraud):,} fraud transactions "
        f"({pct((caught_n + after_n) / len(fraud))}) are either alerted or happen on a card "
        f"that was already flagged.",
        f"- Real losses come from **{esc_n:,} transactions ({pct(esc_n / len(fraud))}), "
        f"{pct(esc_amt)} of fraud dollars**: frauds before the card's first alert, and cards "
        "never flagged.",
        "",
        "![Outcome of every fraud transaction](figures/fraud_outcomes.png)",
        "",
        "## 2. Where the costly misses are",
        "",
        "Costly miss = *missed before first alert* or *card never flagged*.",
        "",
        "**By merchant category** (top 8 by costly misses):",
        "",
        md_table(["Category", "Frauds", "Costly misses", "Miss rate"],
                 [(k, f"{t:,}", f"{e:,}", pct(r)) for k, t, e, r in
                  escape_by(fraud["category"].tolist(), fraud["status"].tolist())[:8]]),
        "",
        "**By amount** ($):",
        "",
        md_table(["Amount", "Frauds", "Costly misses", "Miss rate"],
                 [(k, f"{t:,}", f"{e:,}", pct(r)) for k, t, e, r in sorted(
                     escape_by(fraud["band"].tolist(), fraud["status"].tolist()),
                     key=lambda r: float(r[0].strip("<>=").split("-")[0])
                     + (0.5 if r[0].startswith(">=") else 0))]),
        "",
        "**Typical profile** (median):",
        "",
    ]
    prof_cols = [("amount", "amount ($)"), ("txn_count_24h", "card transactions in last 24 h"),
                 ("amount_ratio_30d", "amount / card's 30-day average"),
                 ("hour_of_day", "hour of day"), ("score", "EBM score (log-odds)")]
    groups = (("Alerted", fraud["status"] == "caught"), ("Costly miss", fraud["escaped"]))
    parts.append(md_table(["Feature"] + [g for g, _ in groups],
                          [(label,) + tuple(f"{fraud.loc[m, col].median():,.2f}"
                                            for _, m in groups) for col, label in prof_cols]))
    first_reason = fraud.loc[fraud["escaped"], "reasons"].map(
        lambda r: reason_term(list(r)[0]) if r is not None and len(r) else "none")
    parts += ["", "**Top reason code on costly misses** (the term that pushed the score up the "
              "most — still not enough to cross the threshold):", "",
              md_table(["Term", "Costly misses"], [(k, f"{v:,}") for k, v in
                                                   first_reason.value_counts().head(5).items()])]
    fp = test[alerts & (labels == 0)]
    by_cat = fp["category"].value_counts()
    parts += ["", "## 3. False alerts", "",
              f"{len(fp):,} false alerts out of {alerts.sum():,} alerts on "
              f"{len(test):,} TEST transactions ({len(fp) / len(test):.3%} of customers' "
              "transactions are wrongly flagged).", "",
              md_table(["Category", "False alerts", "Share"],
                       [(k, f"{v:,}", pct(v / len(fp))) for k, v in by_cat.head(5).items()])]
    return "\n".join(parts) + "\n"


def main():
    os.makedirs(FIG, exist_ok=True)
    style()
    cat = catalog()
    champ = current_champion(cat)
    cols = ["card_token", "event_time", "amount", "category", "is_fraud", "score",
            "fraud_probability", "is_alert", "reasons", "txn_count_24h", "amount_ratio_30d",
            "hour_of_day", "model_type"]
    test = (cat.load_table("gold.transaction_features")
            .scan(row_filter="split == 'test'", selected_fields=tuple(cols)).to_pandas()
            .sort_values(["card_token", "event_time"], kind="stable").reset_index(drop=True))
    labels = test["is_fraud"].to_numpy(int)
    scores = test["score"].to_numpy(float)
    ap = average_precision(scores.tolist(), labels.tolist())
    log(f"TEST: {len(test):,} giao dich, {labels.sum():,} gian lan, mo hinh "
        f"{test['model_type'].iloc[0]}, AP {ap:.3f}")

    op_p, op_r = pr_curve(scores, labels, test["is_alert"].to_numpy(bool), ap)
    if test["fraud_probability"].notna().all():
        calibration_chart(scores.tolist(), test["fraud_probability"].tolist(), labels.tolist())
    else:
        log("   bo qua calibration.png: chua co xac suat (champion chua phai EBM)")
    bt = [latest_rows(cat, "gold.backtest_metrics", m) for m in ("scorecard", "ebm")]
    bt = [b for b in bt if not b.empty]
    if bt:
        import pandas as pd
        backtest_chart(pd.concat(bt))
    psi_heatmap(cat.load_table("gold.feature_drift").scan().to_pandas())

    statuses = fraud_status(test["card_token"].tolist(), test["event_time"].tolist(),
                            labels.tolist(), test["is_alert"].tolist())
    outcomes_chart(summarize(statuses, test["amount"].tolist()))
    with open(os.path.join(OUT, "error_analysis.md"), "w") as f:
        f.write(error_report(test, statuses, champ, op_p, op_r))
    log("   reports/error_analysis.md")
    tab = calibration_table(test["fraud_probability"].fillna(0).tolist(), labels.tolist())
    log("Calibration (khoang, n, du doan, thuc te): "
        + "; ".join(f"{b} {n:,} {p:.4f} {r:.4f}" for b, n, p, r in tab)
        + f" | CALIB_EDGES {CALIB_EDGES}")


if __name__ == "__main__":
    main()

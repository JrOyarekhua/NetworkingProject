"""
Cloud vs. Local Hub - results analysis

Usage:
    python analyze_results.py <folder_with_csv_files> [output_folder]

Reads every .csv in the folder, works out which setup (cloud / local) and which
network condition each file belongs to, then writes:
    summary.csv        one row per setup + condition with all the numbers
    findings.txt       plain-English takeaways for the Results slides
    1_latency.png      median latency (bars) with p95 (thin line), cloud vs local
    2_loss.png         % of messages lost
    3_duplicates.png   duplicate messages
    4_outcomes.png     delivered / late / lost (1 s and 10 s deadlines)
    5_latency_cdf.png  full latency distribution per condition

Accepted CSV layouts (column names are matched loosely, case doesn't matter):
  A) one row per message: seq, send time, receive time (blank if lost)
  B) one row per event:   seq, event/type ("send"/"recv"), time
  C) separate sender and receiver files (file names containing "send"/"recv")
     that share the same setup + condition in the file name
  A ready-made latency column (latency_ms / latency) is used if present.
Setup and condition come from columns named like broker/setup and
condition/network/profile, or from words in the file name
(cloud, local/hub, wifi, 3g, verybad, normal, degraded, offline, ...).
"""
import sys, os, re, glob
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

DELIVERED_MS, LATE_MS = 1000, 10000          # 1 s and 10 s deadlines
COLORS = {"Cloud": "#1973EB", "Local": "#E8710A"}
STATUS = {"Delivered (≤1 s)": "#0AAC23", "Late (1–10 s)": "#FBB315", "Lost (>10 s or never)": "#DC3C3D"}
INK, MUTED, GRID = "#1F1F1F", "#5F6368", "#E3E3E3"
COND_ORDER = ["normal", "baseline", "wifi", "lte", "dsl", "3g", "edge", "degraded", "very bad", "lossy", "offline"]
COND_LABEL = {"wifi": "WiFi", "3g": "3G", "lte": "LTE", "edge": "Edge", "dsl": "DSL", "very bad": "Very Bad Network",
              "normal": "Normal", "baseline": "Baseline", "degraded": "Degraded", "offline": "Offline", "lossy": "Lossy"}

plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": ["Calibri", "Arial", "Liberation Sans", "DejaVu Sans"],
                     "font.size": 12, "axes.edgecolor": GRID, "axes.labelcolor": MUTED, "xtick.color": MUTED,
                     "ytick.color": MUTED, "axes.titleweight": "bold", "axes.titlesize": 15, "axes.titlecolor": INK,
                     "axes.titlelocation": "left", "figure.dpi": 100, "savefig.dpi": 200})


# ---------------- parsing helpers ----------------
def norm_cols(df):
    df.columns = [re.sub(r"[^a-z0-9]+", "_", str(c).strip().lower()).strip("_") for c in df.columns]
    return df


def find_col(df, *keys, exclude=()):
    for c in df.columns:
        if any(k in c for k in keys) and not any(x in c for x in exclude):
            return c
    return None


def broker_from(text):
    t = text.lower()
    if "cloud" in t or "remote" in t or "aws" in t or "hivemq" in t:
        return "Cloud"
    if "local" in t or "hub" in t or "lan" in t or "mosquitto" in t:
        return "Local"
    return None


def condition_from(text):
    t = re.sub(r"[^a-z0-9]+", " ", text.lower())
    t2 = t.replace(" ", "")
    if "verybad" in t2 or "very bad" in t:
        return "very bad"
    for c in ["offline", "degraded", "baseline", "normal", "wifi", "lte", "edge", "dsl", "lossy"]:
        if c in t2:
            return c
    if re.search(r"\b3g\b", t) or "3g" in t2:
        return "3g"
    return None


def to_seconds(s):
    """Convert a timestamp column to float seconds (handles s / ms / us / ns and date strings)."""
    if s.dtype == object:
        num = pd.to_numeric(s, errors="coerce")
        if num.notna().mean() < 0.5:
            dt = pd.to_datetime(s, errors="coerce", utc=True)
            return (dt - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds()
        s = num
    s = s.astype(float)
    med = np.nanmedian(np.abs(s.values)) if s.notna().any() else 0
    if med > 1e17: return s / 1e9
    if med > 1e14: return s / 1e6
    if med > 1e11: return s / 1e3
    return s


def role_of(fname, df):
    f = fname.lower()
    has_send = find_col(df, "send", "sent", "pub", "tx", exclude=("sender_id",)) is not None
    has_recv = find_col(df, "recv", "receiv", "arriv", "rx") is not None
    if ("recv" in f or "receiv" in f or "sub" in f) and not has_send:
        return "recv"
    if ("send" in f or "pub" in f) and not has_recv:
        return "send"
    return "both"


def parse_file(path):
    """Return (sends, recvs) DataFrames with columns [broker, condition, run, seq, t] (t in seconds), or a
    precomputed latency frame."""
    df = norm_cols(pd.read_csv(path))
    name = os.path.basename(path)
    bcol = find_col(df, "broker", "setup", "mode", "target")
    ccol = find_col(df, "condition", "network", "profile", "scenario", "preset")
    base_b, base_c = broker_from(name), condition_from(name)
    df["_broker"] = df[bcol].astype(str).map(broker_from) if bcol else base_b
    df["_cond"] = df[ccol].astype(str).map(condition_from) if ccol else base_c
    df["_broker"] = df["_broker"].fillna(base_b)
    df["_cond"] = df["_cond"].fillna(base_c)
    run = re.sub(r"(?i)(_|-)?(sender|receiver|send|recv|receive|sent|pub|sub)(_|-)?", "_", os.path.splitext(name)[0])
    df["_run"] = run
    seq = find_col(df, "seq", "msg_id", "message_id", "id", "counter", "num")
    if seq is None:
        raise ValueError(f"{name}: no sequence-number column found (columns: {list(df.columns)})")
    df["_seq"] = pd.to_numeric(df[seq], errors="coerce")

    lat = find_col(df, "latency", "delay", "rtt")
    ev = find_col(df, "event", "type", "direction", "action", "kind")
    tcol = find_col(df, "timestamp", "time", "ts", exclude=("send", "sent", "recv", "receiv", "arriv"))
    scol = find_col(df, "send", "sent", "pub", "tx_", exclude=("sender_id",))
    rcol = find_col(df, "recv", "receiv", "arriv", "rx_")
    keep = ["_broker", "_cond", "_run", "_seq"]
    out_s = out_r = None

    if ev and tcol and not (scol and rcol):                     # layout B
        e = df[ev].astype(str).str.lower()
        t = to_seconds(df[tcol])
        is_s = e.str.contains("send|sent|pub|tx")
        is_r = e.str.contains("recv|receiv|arriv|rx|sub")
        out_s = df.loc[is_s, keep].assign(_t=t[is_s])
        out_r = df.loc[is_r, keep].assign(_t=t[is_r])
    elif scol and rcol:                                         # layout A
        ts, tr = to_seconds(df[scol]), to_seconds(df[rcol])
        out_s = df[keep].assign(_t=ts).drop_duplicates(["_run", "_seq"])
        got = tr.notna()
        out_r = df.loc[got, keep].assign(_t=tr[got])
        if lat:
            pass
    else:                                                       # layout C (one half)
        role = role_of(name, df)
        tc = scol or rcol or tcol
        if tc is None and lat is None:
            raise ValueError(f"{name}: no timestamp column found (columns: {list(df.columns)})")
        t = to_seconds(df[tc]) if tc else np.nan
        if role == "send":
            out_s = df[keep].assign(_t=t)
        else:
            out_r = df[keep].assign(_t=t)
            if lat is not None:
                lv = pd.to_numeric(df[lat], errors="coerce")
                out_r = out_r.assign(_lat_ms=lv * (1000 if lv.median() < 20 else 1))
    if lat is not None and out_r is not None and "_lat_ms" not in out_r:
        lv = pd.to_numeric(df.loc[out_r.index, lat], errors="coerce")
        out_r = out_r.assign(_lat_ms=lv * (1000 if lv.median() < 20 else 1))
    return out_s, out_r


def load(folder):
    sends, recvs, problems = [], [], []
    files = sorted(glob.glob(os.path.join(folder, "**", "*.csv"), recursive=True))
    if not files:
        sys.exit(f"No .csv files found in {folder}")
    for f in files:
        try:
            s, r = parse_file(f)
            if s is not None: sends.append(s)
            if r is not None: recvs.append(r)
        except Exception as e:
            problems.append(f"  skipped {os.path.basename(f)}: {e}")
    S = pd.concat(sends) if sends else pd.DataFrame(columns=["_broker", "_cond", "_run", "_seq", "_t"])
    R = pd.concat(recvs) if recvs else pd.DataFrame(columns=["_broker", "_cond", "_run", "_seq", "_t"])
    for X in (S, R):
        X["_run"] = X["_run"].astype(str)
    # sender/receiver files of the same run have different names -> key runs on broker+condition+run stem
    for X in (S, R):
        X["_key"] = X["_broker"].astype(str) + "|" + X["_cond"].astype(str) + "|" + X["_run"].str.replace(r"_+", "_", regex=True).str.strip("_")
    unknown = pd.concat([S, R])[lambda d: d["_broker"].isna() | d["_cond"].isna()]
    if len(unknown):
        problems.append("  some rows have no cloud/local or condition label - put it in the file name, e.g. cloud_wifi.csv")
    return S, R, files, problems


# ---------------- metrics ----------------
def metrics(S, R):
    rows, lat_all = [], {}
    groups = sorted(set(zip(pd.concat([S, R])["_broker"], pd.concat([S, R])["_cond"])), key=lambda g: (str(g[1]), str(g[0])))
    for b, c in groups:
        if b is None or c is None or (isinstance(b, float) and np.isnan(b)) or (isinstance(c, float) and np.isnan(c)):
            continue
        s = S[(S._broker == b) & (S._cond == c)]
        r = R[(R._broker == b) & (R._cond == c)]
        # first arrival per message
        r_sorted = r.sort_values("_t") if "_t" in r else r
        first = r_sorted.drop_duplicates(["_key", "_seq"], keep="first")
        dups = len(r) - len(first)
        if len(s):
            sent_ids = s.drop_duplicates(["_key", "_seq"])
            sent = len(sent_ids)
            m = first.merge(sent_ids[["_key", "_seq", "_t"]], on=["_key", "_seq"], how="inner", suffixes=("_r", "_s"))
            lat = (m["_t_r"] - m["_t_s"]) * 1000.0
            if "_lat_ms" in m and lat.isna().all():
                lat = m["_lat_ms"]
            received = len(m)
        else:  # receiver-only: loss from gaps in sequence numbers
            sent = int(sum(g["_seq"].max() - g["_seq"].min() + 1 for _, g in first.groupby("_key")))
            lat = first["_lat_ms"] if "_lat_ms" in first else pd.Series(dtype=float)
            received = len(first)
        lat = pd.to_numeric(lat, errors="coerce").dropna()
        lat = lat[lat >= 0]
        delivered = int((lat <= DELIVERED_MS).sum())
        late = int(((lat > DELIVERED_MS) & (lat <= LATE_MS)).sum())
        lost = max(sent - delivered - late, 0)
        lat_all[(b, c)] = lat.values
        rows.append({
            "setup": b, "condition": COND_LABEL.get(c, str(c).title()), "_c": c,
            "sent": sent, "received": received, "lost": max(sent - received, 0),
            "loss_pct": round(100 * max(sent - received, 0) / sent, 2) if sent else np.nan,
            "duplicates": dups, "dup_pct": round(100 * dups / sent, 2) if sent else np.nan,
            "latency_mean_ms": round(lat.mean(), 1) if len(lat) else np.nan,
            "latency_median_ms": round(lat.median(), 1) if len(lat) else np.nan,
            "latency_p95_ms": round(lat.quantile(0.95), 1) if len(lat) else np.nan,
            "latency_p99_ms": round(lat.quantile(0.99), 1) if len(lat) else np.nan,
            "latency_max_ms": round(lat.max(), 1) if len(lat) else np.nan,
            "delivered_1s_pct": round(100 * delivered / sent, 2) if sent else np.nan,
            "late_1to10s_pct": round(100 * late / sent, 2) if sent else np.nan,
            "lost_10s_pct": round(100 * lost / sent, 2) if sent else np.nan,
        })
    df = pd.DataFrame(rows)
    order = {c: i for i, c in enumerate(COND_ORDER)}
    df["_o"] = df["_c"].map(lambda c: order.get(c, 99))
    df = df.sort_values(["_o", "setup"]).drop(columns="_o").reset_index(drop=True)
    return df, lat_all


# ---------------- charts ----------------
def style(ax):
    for sp in ("top", "right", "left"):
        ax.spines[sp].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)


def conds(df):
    return list(dict.fromkeys(df["condition"]))


def grouped(df, col, title, ylabel, fname, out, fmt="{:.0f}", p95=None, logy=None):
    cs = conds(df)
    x = np.arange(len(cs))
    w = 0.36
    fig, ax = plt.subplots(figsize=(10, 5.4))
    vals_all = []
    for i, b in enumerate(["Cloud", "Local"]):
        d = df[df.setup == b].set_index("condition").reindex(cs)
        v = d[col].values.astype(float)
        vals_all += list(v[~np.isnan(v)])
        xs = x + (i - 0.5) * (w + 0.02)
        bars = ax.bar(xs, np.nan_to_num(v), width=w, color=COLORS[b], label=f"{b} broker", zorder=3,
                      edgecolor="white", linewidth=1)
        if p95:
            pv = d[p95].values.astype(float)
            for xx, lo, hi in zip(xs, v, pv):
                if not np.isnan(hi) and not np.isnan(lo):
                    ax.plot([xx, xx], [lo, hi], color=INK, lw=1.2, zorder=4)
                    ax.plot([xx - w * 0.18, xx + w * 0.18], [hi, hi], color=INK, lw=1.2, zorder=4)
        for xx, vv in zip(xs, v):
            if not np.isnan(vv):
                if p95:   # p95 line sits above the bar, so put the median label inside the bar
                    ax.annotate(fmt.format(vv), (xx, vv), xytext=(0, -5), textcoords="offset points", ha="center",
                                va="top", fontsize=10, color="white", fontweight="bold", zorder=5)
                else:
                    ax.annotate(fmt.format(vv), (xx, vv), xytext=(0, 4), textcoords="offset points", ha="center",
                                va="bottom", fontsize=10, color=INK, zorder=5)
    if logy is None:
        pos = [v for v in vals_all if v > 0]
        logy = bool(pos) and max(pos) / max(min(pos), 1e-9) > 50
    if logy:
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.set_xticks(x, cs)
    ax.set_ylabel(ylabel)
    ax.set_title(title, pad=14)
    style(ax)
    ax.legend(frameon=False, loc="upper left", ncols=2, bbox_to_anchor=(0, 1.0))
    ax.margins(y=0.15)
    if p95:
        ax.text(1.0, -0.13, "Bars = median   |   thin line = 95th percentile" + ("   |   log scale" if logy else ""),
                transform=ax.transAxes, ha="right", fontsize=9.5, color=MUTED)
    fig.tight_layout()
    fig.savefig(os.path.join(out, fname), facecolor="white")
    plt.close(fig)


def outcomes(df, out):
    labels, data = [], []
    for c in conds(df):
        for b in ["Cloud", "Local"]:
            row = df[(df.condition == c) & (df.setup == b)]
            if len(row):
                r = row.iloc[0]
                labels.append(f"{c} – {b}")
                data.append([r.delivered_1s_pct, r.late_1to10s_pct, r.lost_10s_pct])
    data = np.nan_to_num(np.array(data, dtype=float))
    fig, ax = plt.subplots(figsize=(10, 0.55 * len(labels) + 1.6))
    y = np.arange(len(labels))[::-1]
    left = np.zeros(len(labels))
    for j, (name, col) in enumerate(STATUS.items()):
        ax.barh(y, data[:, j], left=left, color=col, height=0.62, label=name, edgecolor="white", linewidth=2, zorder=3)
        for yy, l, v in zip(y, left, data[:, j]):
            if v >= 6:
                ax.text(l + v / 2, yy, f"{v:.0f}%", ha="center", va="center", fontsize=10,
                        color="#0B0B0B" if col == "#FBB315" else "white", zorder=4)
        left += data[:, j]
    ax.set_yticks(y, labels)
    ax.set_xlim(0, 100)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax.set_title("Did each command arrive in time?", pad=14)
    for sp in ("top", "right", "left", "bottom"):
        ax.spines[sp].set_visible(False)
    ax.tick_params(length=0)
    ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.06), ncols=3)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "4_outcomes.png"), facecolor="white")
    plt.close(fig)


def cdf(df, lat_all, out):
    cs = [c for c in conds(df)]
    n = len(cs)
    cols = min(n, 3)
    rows = int(np.ceil(n / cols))
    fig, axes = plt.subplots(rows, cols, figsize=(4.2 * cols, 3.6 * rows), squeeze=False, sharey=True)
    rev = {COND_LABEL.get(k, k.title()): k for k in COND_LABEL}
    for i, c in enumerate(cs):
        ax = axes[i // cols][i % cols]
        key = df[df.condition == c]["_c"].iloc[0]
        for b in ["Cloud", "Local"]:
            v = np.sort(lat_all.get((b, key), np.array([])))
            if len(v):
                ax.plot(v, np.arange(1, len(v) + 1) / len(v) * 100, color=COLORS[b], lw=2, label=f"{b}")
        ax.set_xscale("log")
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_title(c, fontsize=13, pad=8)
        ax.set_xlabel("Latency (ms, log scale)")
        if i % cols == 0:
            ax.set_ylabel("% of messages arrived")
        style(ax)
        ax.xaxis.grid(True, color=GRID, linewidth=0.6)
    for j in range(n, rows * cols):
        axes[j // cols][j % cols].axis("off")
    axes[0][0].legend(frameon=False, loc="lower right")
    fig.suptitle("Latency distribution: further left = faster", x=0.01, ha="left", fontweight="bold", fontsize=15, color=INK)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "5_latency_cdf.png"), facecolor="white")
    plt.close(fig)


# ---------------- plain-English findings ----------------
def findings(df):
    lines = []
    for c in conds(df):
        cl = df[(df.condition == c) & (df.setup == "Cloud")]
        lo = df[(df.condition == c) & (df.setup == "Local")]
        if not len(cl) or not len(lo):
            continue
        cl, lo = cl.iloc[0], lo.iloc[0]
        parts = [f"{c}:"]
        if not np.isnan(cl.latency_median_ms) and not np.isnan(lo.latency_median_ms) and lo.latency_median_ms > 0:
            ratio = cl.latency_median_ms / lo.latency_median_ms
            parts.append(f"median latency was {cl.latency_median_ms:g} ms on the cloud broker vs {lo.latency_median_ms:g} ms "
                         f"on the local hub ({ratio:.1f}x {'slower' if ratio >= 1 else 'faster'} for cloud).")
            parts.append(f"95% of messages arrived within {cl.latency_p95_ms:g} ms (cloud) vs {lo.latency_p95_ms:g} ms (local).")
        elif np.isnan(cl.latency_median_ms):
            parts.append("no cloud messages arrived.")
        parts.append(f"Loss: {cl.loss_pct:g}% cloud vs {lo.loss_pct:g}% local. Duplicates: {int(cl.duplicates)} cloud vs {int(lo.duplicates)} local.")
        parts.append(f"Delivered within 1 s: {cl.delivered_1s_pct:g}% cloud vs {lo.delivered_1s_pct:g}% local.")
        lines.append(" ".join(parts))
    return lines


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    folder = sys.argv[1]
    out = sys.argv[2] if len(sys.argv) > 2 else os.path.join(folder, "results")
    os.makedirs(out, exist_ok=True)
    S, R, files, problems = load(folder)
    df, lat_all = metrics(S, R)
    if df.empty:
        sys.exit("Could not match any rows to a setup + condition. Check the file names / columns.\n" + "\n".join(problems))
    df.drop(columns="_c").to_csv(os.path.join(out, "summary.csv"), index=False)
    grouped(df, "latency_median_ms", "Latency: cloud vs. local hub", "One-way latency (ms)", "1_latency.png", out,
            fmt="{:.0f}", p95="latency_p95_ms")
    grouped(df, "loss_pct", "Message loss", "% of messages lost", "2_loss.png", out, fmt="{:.1f}%", logy=False)
    grouped(df, "duplicates", "Duplicate messages", "Duplicates received", "3_duplicates.png", out, fmt="{:.0f}", logy=False)
    outcomes(df, out)
    cdf(df, lat_all, out)
    f = findings(df)
    with open(os.path.join(out, "findings.txt"), "w") as fh:
        fh.write("\n\n".join(f) + "\n")
    print(f"Read {len(files)} file(s).")
    if problems:
        print("Warnings:\n" + "\n".join(problems))
    print(df.drop(columns="_c").to_string(index=False))
    print("\nFindings:\n" + "\n".join(f))
    print(f"\nCharts and summary saved to: {out}")


if __name__ == "__main__":
    main()

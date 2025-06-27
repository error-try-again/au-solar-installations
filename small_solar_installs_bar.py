import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import numpy as np
from matplotlib.ticker import FuncFormatter, MaxNLocator

# https://treasury.gov.au/sites/default/files/2019-03/03_Chapter_2.doc - total dwellings 2011. approximately 9.1 million
# Data pulled from https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data - Small-scale installations by installation year
data = {
    "Year": list(range(2001, 2026)),
    "Solar PV": [
        118,
        251,
        664,
        1089,
        1406,
        1115,
        3480,
        14064,
        62916,
        198208,
        360745,
        343320,
        200407,
        180139,
        141500,
        132697,
        174942,
        224852,
        284031,
        370320,
        377458,
        315717,
        333859,
        317348,
        95393,
    ],
    "Solar Hot Water": [
        10075,
        21839,
        28653,
        30991,
        33964,
        35924,
        50977,
        85385,
        194695,
        127093,
        105050,
        69466,
        58299,
        58728,
        58704,
        62018,
        64144,
        66976,
        65357,
        74403,
        99284,
        122018,
        162830,
        134145,
        29166,
    ],
}

df = pd.DataFrame(data)
df["Total Solar Installations"] = df["Solar PV"] + df["Solar Hot Water"]
df["Cumulative Installations"] = df["Total Solar Installations"].cumsum()

years = df["Year"]
dwelling_fit = np.polyfit([2011, 2021], [9.1e6, 10.8e6], 1)
dwelling_proj = np.polyval(dwelling_fit, years)

df_2011_onward = df[df["Year"] >= 2011]
pv_total_2001 = df["Solar PV"].sum()
hw_total_2001 = df["Solar Hot Water"].sum()
total_2001 = df["Total Solar Installations"].sum()
pv_total_2011 = df_2011_onward["Solar PV"].sum()
hw_total_2011 = df_2011_onward["Solar Hot Water"].sum()
total_2011 = df_2011_onward["Total Solar Installations"].sum()

# --- Plot ---
fig, (ax1, ax2) = plt.subplots(
    2,
    1,
    figsize=(16, 13),
    gridspec_kw={"height_ratios": [1, 1.10]},
    constrained_layout=False,
)
fig.subplots_adjust(left=0.09, right=0.98, top=0.94, bottom=0.28, hspace=0.32)

# --- Bar Chart (Top) ---
bar_width = 0.17  # narrower bars
gap = 0.24  # wider group gap
x = np.arange(len(df["Year"]))

bars_pv = ax1.bar(
    x - bar_width / 2 - gap / 2,
    df["Solar PV"],
    width=bar_width,
    label="Solar PV",
    color="#FFA726",
    edgecolor="grey",
    zorder=3,
)
bars_hw = ax1.bar(
    x + bar_width / 2 + gap / 2,
    df["Solar Hot Water"],
    width=bar_width,
    label="Solar Hot Water",
    color="#29B6F6",
    edgecolor="grey",
    zorder=3,
)

for i, (y, pv, hw, total) in enumerate(
    zip(x, df["Solar PV"], df["Solar Hot Water"], df["Total Solar Installations"])
):
    ymax = max(pv, hw)
    offset = max(int(ymax * 0.07), 8000)
    if ymax > 400000:
        offset += 16000
    if i % 2 == 1:
        offset += 9000
    ax1.text(
        y,
        ymax + offset,
        f"{total:,}",
        ha="center",
        va="bottom",
        fontsize=7.3,
        fontweight="normal",
        color="#333",
        zorder=4,
        clip_on=False,
    )

ax1.set_title("Annual Small-Scale Solar Installations (2001–2025)", fontsize=19, pad=22)
ax1.set_ylabel("Installations", fontsize=13)
ax1.set_xticks(x)
ax1.set_xticklabels(df["Year"], rotation=30, ha="right", fontsize=11.5)
ax1.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{int(x):,}"))
ax1.set_ylim(0, max(df["Total Solar Installations"]) * 1.24 + 60000)
ax1.legend(loc="upper left", fontsize=12)
ax1.grid(axis="y", linestyle="--", alpha=0.43, zorder=0)
ax1.set_axisbelow(True)
ax1.xaxis.set_minor_locator(MaxNLocator(nbins=90, prune="both"))
ax1.spines["right"].set_visible(False)
ax1.spines["top"].set_visible(False)
ax1.margins(y=0.12)  # Extra vertical space

# --- Cumulative Line Chart (Bottom, Linear) ---
ax2.plot(
    df["Year"],
    df["Cumulative Installations"],
    label="Cumulative Solar Installations",
    linewidth=2.7,
    color="#FFA726",
)
ax2.plot(
    df["Year"],
    dwelling_proj,
    label="Estimated Total Dwellings",
    linewidth=2.7,
    color="#1976D2",
    linestyle="--",
)

cross_idx = np.argmax(df["Cumulative Installations"].values > dwelling_proj)
if cross_idx > 0:
    year_cross = df["Year"].iloc[cross_idx]
    cum_cross = df["Cumulative Installations"].iloc[cross_idx]
    ax2.scatter(
        year_cross, cum_cross, color="#D32F2F", zorder=5, s=100, edgecolor="white", lw=2
    )
    ax2.annotate(
        f"Crossover: {year_cross}\n({cum_cross:,} systems)",
        xy=(year_cross, cum_cross),
        xytext=(year_cross + 1.1, cum_cross * 0.92),
        fontsize=10.6,
        fontweight="normal",
        color="#D32F2F",
        backgroundcolor="white",
        arrowprops=dict(arrowstyle="->", lw=2, color="#D32F2F"),
        ha="left",
        va="top",
    )

ax2.set_title(
    "Cumulative Installations vs. Estimated Dwellings (2001–2025)", fontsize=19, pad=21
)
ax2.set_xlabel("Year", fontsize=13, labelpad=12)
ax2.set_ylabel("Cumulative Count", fontsize=13)
ax2.set_xticks(df["Year"][::2])
ax2.set_xticklabels(df["Year"][::2], rotation=28, ha="right", fontsize=11.1)
ax2.set_ylim(0, max(dwelling_proj) * 1.16)
ax2.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{int(x):,}"))
ax2.grid(axis="y", linestyle="--", alpha=0.57, zorder=0)
ax2.legend(fontsize=12, loc="upper left")
ax2.spines["right"].set_visible(False)
ax2.spines["top"].set_visible(False)
ax2.tick_params(axis="x", which="major", labelsize=11.1)
ax2.set_axisbelow(True)
ax2.margins(y=0.11)  # Extra vertical space

# --- Caption block split: Source above line, Observations below ---
source_line = "Source: Clean Energy Regulator (CER), 2025. Data: https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data"
desc = (
    "Observations:\n"
    "• Solar PV installations accelerated post-2009, peaking in 2021 (>377k systems).\n"
    "• Hot water peaked earlier and declined, with minor recovery in 2023.\n"
    f"• Since 2001: ~{pv_total_2001:,} Solar PV, ~{hw_total_2001:,} solar hot water (total ~{total_2001:,}).\n"
    f"• Since 2011: ~{pv_total_2011:,} Solar PV, ~{hw_total_2011:,} hot water (total ~{total_2011:,}).\n"
    "• In 2023, cumulative solar overtook estimated dwellings (possible market saturation).\n"
    "• Ongoing installations suggest replacement, upgrade, and commercial/multi-unit uptake."
)
# Horizontal line
fig.lines.extend(
    [
        plt.Line2D(
            [0.13, 0.88],
            [0.178, 0.178],
            color="#bbb",
            lw=0.7,
            transform=fig.transFigure,
        )
    ]
)
fig.text(0.5, 0.186, source_line, ha="center", fontsize=10.5, wrap=True, color="#444")
fig.text(0.5, 0.09, desc, ha="center", fontsize=10.4, wrap=True, color="#444")

fig.patch.set_facecolor("#fafafc")
plt.savefig("population_vs_solar_growth.png", dpi=300, bbox_inches="tight")
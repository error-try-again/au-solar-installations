import matplotlib.pyplot as plt
import pandas as pd
import numpy as np

# https://treasury.gov.au/sites/default/files/2019-03/03_Chapter_2.doc - total dwellings 2011. approximately 9.1 million
# Data pulled from https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data - Small-scale installations by installation year
data = {
    "Year": list(range(2001, 2026)),
    "Solar PV": [
        118, 251, 664, 1089, 1406, 1115, 3480, 14064, 62916, 198208,
        360745, 343320, 200407, 180139, 141500, 132697, 174942, 224852,
        284031, 370320, 377458, 315717, 333859, 317348, 95393
    ],
    "Solar Hot Water": [
        10075, 21839, 28653, 30991, 33964, 35924, 50977, 85385, 194695, 127093,
        105050, 69466, 58299, 58728, 58704, 62018, 64144, 66976,
        65357, 74403, 99284, 122018, 162830, 134145, 29166
    ]
}

# Prepare DataFrame
df = pd.DataFrame(data)
df["Total Solar Installations"] = df["Solar PV"] + df["Solar Hot Water"]
df["Cumulative Installations"] = df["Total Solar Installations"].cumsum()

# Estimate dwelling count linearly from 2011 to 2021 and extrapolate to 2025
years = df["Year"]
dwelling_fit = np.polyfit([2011, 2021], [9.1e6, 10.8e6], 1)
dwelling_proj = np.polyval(dwelling_fit, years)

# Calculate post-2011 and total installations
df_2011_onward = df[df["Year"] >= 2011]
pv_total_2001 = df["Solar PV"].sum()
hw_total_2001 = df["Solar Hot Water"].sum()
total_2001 = df["Total Solar Installations"].sum()

pv_total_2011 = df_2011_onward["Solar PV"].sum()
hw_total_2011 = df_2011_onward["Solar Hot Water"].sum()
total_2011 = df_2011_onward["Total Solar Installations"].sum()

# Create figure with two subplots
fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(14, 13))

# --- Bar Chart (Top)
bars_pv = ax1.bar(df["Year"] - 0.2, df["Solar PV"], width=0.4, label="Solar PV", color='orange')
bars_hw = ax1.bar(df["Year"] + 0.2, df["Solar Hot Water"], width=0.4, label="Solar Hot Water", color='skyblue')

for i, year in enumerate(df["Year"]):
    total = df["Total Solar Installations"][i]
    y_pos = max(df["Solar PV"][i], df["Solar Hot Water"][i]) + 10000
    ax1.text(year, y_pos, f"{total:,}", ha='center', va='bottom', fontsize=7, fontweight='bold')

ax1.set_title("Annual Small-Scale Solar Installations (2001–2025)", fontsize=14)
ax1.set_ylabel("Installations")
ax1.set_xticks(df["Year"])
ax1.set_xticklabels(df["Year"], rotation=45)
ax1.set_ylim(0, max(df["Total Solar Installations"]) + 50000)
ax1.legend()
ax1.grid(axis='y', linestyle='--', alpha=0.5)

# --- Line Chart (Bottom)
ax2.plot(df["Year"], df["Cumulative Installations"], label="Cumulative Solar Installations", linewidth=2.5, color="orange")
ax2.plot(df["Year"], dwelling_proj, label="Estimated Total Dwellings", linewidth=2.5, color="steelblue", linestyle="--")

# Annotate crossover
crossover_idx = np.argmax(df["Cumulative Installations"].values > dwelling_proj)
if crossover_idx > 0:
    crossover_year = df["Year"].iloc[crossover_idx]
    crossover_value = df["Cumulative Installations"].iloc[crossover_idx]
    ax2.scatter(crossover_year, crossover_value, color='red', zorder=5)
    ax2.text(crossover_year, crossover_value + 100000, f"Crossover Year: {crossover_year}", ha='center', fontsize=10, fontweight='bold')

ax2.set_title("Cumulative Installations vs. Estimated Dwellings (2001–2025)", fontsize=14)
ax2.set_xlabel("Year")
ax2.set_ylabel("Cumulative Count")
ax2.grid(True, linestyle='--', alpha=0.6)
ax2.legend()

# --- Combined Descriptive Caption
description = (
    "Source: Clean Energy Regulator (CER), 2025. "
    "Data from https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data\n\n"
    "Observations:\n"
    "• Solar PV installations began accelerating post-2009, peaking in 2021 with over 377,000 systems.\n"
    "• Hot water systems peaked earlier and show decline with minor recovery in 2023.\n"
    "• Since 2001, Australia has installed ~{:,} Solar PV and ~{:,} solar hot water systems (total ~{:,}).\n"
    "• Since 2011 alone: ~{:,} Solar PV, ~{:,} hot water systems — total ~{:,} systems.\n"
    "• In 2023, cumulative solar systems overtook estimated total dwellings — suggesting saturation in many regions.\n"
    "• Projections imply ongoing installs are driven by replacements, upgrades, and commercial or multi-unit uptake."
).format(pv_total_2001, hw_total_2001, total_2001, pv_total_2011, hw_total_2011, total_2011)

plt.figtext(0.5, -0.17, description, wrap=True, horizontalalignment='center', fontsize=10)

plt.subplots_adjust(bottom=0.3)

plt.tight_layout(rect=[0, 0.06, 1, 1])

plt.savefig("population_vs_solar_growth.png", dpi=300, bbox_inches='tight')
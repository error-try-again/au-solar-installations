import matplotlib.pyplot as plt
import pandas as pd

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

df = pd.DataFrame(data)
df["Total"] = df["Solar PV"] + df["Solar Hot Water"]

# Calculate full and post-2011 totals
df_2011_onward = df[df["Year"] >= 2011]
pv_total_2001 = df["Solar PV"].sum()
hw_total_2001 = df["Solar Hot Water"].sum()
total_2001 = df["Total"].sum()

pv_total_2011 = df_2011_onward["Solar PV"].sum()
hw_total_2011 = df_2011_onward["Solar Hot Water"].sum()
total_2011 = df_2011_onward["Total"].sum()


fig, ax = plt.subplots(figsize=(14, 8))

bars_pv = ax.bar(df["Year"] - 0.2, df["Solar PV"], width=0.4, label="Solar PV", color='orange')
bars_hw = ax.bar(df["Year"] + 0.2, df["Solar Hot Water"], width=0.4, label="Solar Hot Water", color='skyblue')

for i, year in enumerate(df["Year"]):
    total = df["Total"][i]
    y_pos = max(df["Solar PV"][i], df["Solar Hot Water"][i]) + 10000
    ax.text(year, y_pos, f"{total:,}", ha='center', va='bottom', fontsize=8, fontweight='bold')

ax.set_title("Number of Small-Scale Solar Systems Installed by Year (Australia, 2001–2025)\nTotal Installations Annotated", fontsize=14)
ax.set_xlabel("Year")
ax.set_ylabel("Installations")
ax.set_xticks(df["Year"])
ax.set_xticklabels(df["Year"], rotation=45)
ax.set_ylim(0, max(df["Total"]) + 50000)
ax.legend()
ax.grid(axis='y', linestyle='--', alpha=0.5)

description = (
    "Source: Clean Energy Regulator (CER), 2025. "
    "Data from https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data\n\n"
    "Observations:\n"
    "• Solar PV installations began accelerating in 2009, peaking in 2021 with over 377,000 systems.\n"
    "• Solar hot water installations peaked earlier and declined, with partial recovery in 2023.\n"
    "• 2025 shows reduced figures, likely due to partial-year reporting.\n"
    f"• Since 2001, Australia has installed approximately {pv_total_2001:,} Solar PV systems and "
    f"{hw_total_2001:,} solar hot water systems—totalling {total_2001:,} small-scale systems.\n"
    f"• Since 2011 alone, {pv_total_2011:,} Solar PV and {hw_total_2011:,} hot water systems have been added "
    f"{total_2011:,} systems in just over a decade."
)

plt.figtext(0.5, -0.17, description, wrap=True, horizontalalignment='center', fontsize=10)

plt.subplots_adjust(bottom=0.3)

plt.tight_layout()

plt.savefig("population_vs_solar_growth.png", dpi=300, bbox_inches='tight')
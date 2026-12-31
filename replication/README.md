# Replication package

**Heat and Certified Sickness Absence: Evidence from Chilean Medical Leave Records**

## How to run

1. Edit the paths in section 0 of each script.
2. In Stata, run `ssc install reghdfe`, `ssc install ftools` and `ssc install estout`.
3. Run the scripts in order.

| Script | What it does | Writes to |
|---|---|---|
| `01_build_data.do` | Builds all datasets from the raw files | `$data` (microdata), `output/figure_data` |
| `02_analysis.do` | Runs all regressions and exports the tables | `output/tables` |
| `03_figures.R` | Draws all figures | `output/figures` |

`03_figures.R` uses ggplot2, dplyr, tidyr, readr, stringr, scales and sf. It needs only the
files in `output/` and the commune shapefile, not the microdata.

Software versions: Stata [complete], R [complete].

## Raw data

The microdata are confidential and are not included. [Complete: how to request access.]

| Global in `01_build_data.do` | Content |
|---|---|
| `raw_leaves` | Medical leaves of FONASA affiliates, 2018-2024 |
| `raw_sii` | Monthly employment and earnings records (SII), one folder of .txt files |
| `raw_pop` | FONASA beneficiary files, one per year, 2018-2024 |
| `raw_climate` | CR2MET daily Tmax and Tmin at census blocks and rural entities |
| `raw_com21`, `raw_com22` | Commune name to commune code, for the 2021 and the 2022-2024 files |
| `shp_file` (in `03_figures.R`) | Commune boundaries |

## Where each exhibit comes from

| Exhibit | File in `output/` | Estimates from |
|---|---|---|
| Figure 1 (a-f) | `figures/fig_a.png` to `fig_f.png` | `figure_data/fig_a.csv` to `fig_f.csv` |
| Figure 2 | `figures/fig1.png` | `tables/fig1.tex` |
| Figure 3 | `figures/fig3.png` | `tables/y_sick_cat_dum.tex` |
| Figure 4 | `figures/fig2.png` | `tables/y_sick_cd.tex` |
| Figure 5 | `figures/ap3.png` | `tables/y_sick_cat_0cd.tex` |
| Figure 6 | `figures/ap2.png` | `tables/y_sick_cat_cd.tex` |
| Figure 7 | `figures/daily.png` | `tables/y_sick_daily_lags.tex` |
| Table 1 | `tables/table1.tex` | |
| Table 2 | `tables/table2.tex` | |
| Table 3 | `tables/y_sick_daily_lags.tex` | |
| Cited in text: issue relative to onset | `tables/intext_timing.tex` | |
| Cited in text: diagnosis mix by physician | `figures/ap7.png` | `figure_data/physician_mix.csv` |
| Cited in text: sample sizes and shares | `logs/02_analysis.log` | |

## Expected sample sizes

| Exhibit | N |
|---|---|
| Figures 2 and 3 | 20,027,214 (19,815,615 with `notemp_as_ref` set to 0) |
| Tables 1 and 2 | 19,815,615 |
| Figure 4, left to right | 14,937,423 / 20,478,802 / 19,946,743 |
| Figure 5 | 14,937,423 |
| Figure 6 | 19,946,743 |
| Table 3, left to right | 616,651 / 615,981 / 614,641 / 612,296 / 615,640 |

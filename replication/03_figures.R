# ==============================================================================
# Heat and Certified Sickness Absence: Evidence from Chilean Medical Leave Records
#
# 03_figures.R   Draws every figure in the paper.
#
# Reads : output/figure_data/*.csv   (from 01_build_data.do)
#         output/tables/*.tex        (from 02_analysis.do)
#         commune shapefile          (Figure 1, panels a and b)
# Writes: output/figures/*.png
#
#   fig_a ... fig_f  Figure 1        ap3    Figure 5
#   fig1             Figure 2        ap2    Figure 6
#   fig3             Figure 3        daily  Figure 7
#   fig2             Figure 4        ap7    physician mix (cited in text, not shown)
# ==============================================================================

library(ggplot2)
library(dplyr)
library(tidyr)
library(readr)
library(stringr)
library(scales)
library(sf)

# ---- Paths (the only block to edit) ------------------------------------------

root     <- "C:/Users/black/Documents/GitHub/env-shocks-and-leave-sicks/replication"
shp_file <- "C:/Users/black/Downloads/Comunas/comunas.shp"

tab_dir <- file.path(root, "output", "tables")
csv_dir <- file.path(root, "output", "figure_data")
fig_dir <- file.path(root, "output", "figures")
dir.create(fig_dir, recursive = TRUE, showWarnings = FALSE)

# ==============================================================================
# 1. Coefficient figures (Figures 2 to 7)
# ==============================================================================

bin_labels <- c(
  "10" = "<= 11",       "12" = "12\u201313", "14" = "14\u201315",
  "16" = "16\u201317",  "18" = "18\u201319", "20" = "20\u201321",
  "22" = "22\u201323",  "24" = "24\u201325", "26" = "26\u201327",
  "28" = "28\u201329",  "30" = "30\u201331", "32" = ">=32"
)
bin_colors <- colorRampPalette(c("#4575b4", "#ffffbf", "#d73027"))(length(bin_labels))

# Reads an esttab table: each tmax_dum row is followed by its standard errors.
# `panels` names the columns, from left to right.
read_estimates <- function(file, panels) {
  raw  <- readLines(file.path(tab_dir, file), warn = FALSE)
  rows <- which(str_detect(raw, "^tmax\\\\_dum"))

  numbers <- function(line) {
    cells <- str_split(line, "&")[[1]][-1]
    as.numeric(str_extract(cells, "-?[0-9]+\\.[0-9]+"))
  }

  est <- lapply(rows, function(i) {
    b  <- numbers(raw[i])
    se <- numbers(raw[i + 1])
    stopifnot(length(b) == length(panels), length(se) == length(panels))
    data.frame(
      bin      = str_match(raw[i], "dum\\\\_([0-9]+)")[, 2],
      panel    = panels,
      estimate = b,
      se       = se
    )
  })

  # Adds the omitted bin (20-21) so that it appears on the axis
  bind_rows(est) |>
    complete(panel = panels, bin = names(bin_labels)) |>
    mutate(
      panel     = factor(panel, levels = panels),
      bin_index = match(bin, names(bin_labels)),
      bin_label = factor(bin_labels[bin], levels = bin_labels),
      lower     = estimate - 1.96 * se,
      upper     = estimate + 1.96 * se
    )
}

plot_estimates <- function(est, out, ylim, show_titles = TRUE) {
  p <- ggplot(est, aes(x = bin_label, y = estimate, fill = bin_index)) +
    geom_col(width = 0.8, na.rm = TRUE) +
    geom_errorbar(aes(ymin = lower, ymax = upper), width = 0.15, color = "black", na.rm = TRUE) +
    geom_hline(yintercept = 0, linetype = "dashed") +
    facet_wrap(~panel, ncol = 3) +
    scale_fill_gradientn(colors = bin_colors, limits = c(1, length(bin_labels)), guide = "none") +
    coord_cartesian(ylim = ylim) +
    labs(x = "Bin", y = "Estimate") +
    theme_minimal(base_size = 14) +
    theme(
      axis.text.x      = element_text(angle = 60, hjust = 1),
      panel.grid.major = element_blank(),
      panel.grid.minor = element_blank()
    )
  if (!show_titles) p <- p + theme(strip.text = element_blank())
  ggsave(file.path(fig_dir, out), p, width = 14, height = 10, dpi = 300, bg = "white")
}

diagnoses  <- c("Respiratory", "Cardiovascular", "Musculoskeletal", "Mental health", "Renal", "Injury")
physicians <- c("No cheating", "No cheating - 1 sick leave", "Cheating")
windows    <- c("Lag 0", "Lags 1-2", "Lags 3-6", "Lags 7-13", "Leads 1-3")

read_estimates("fig1.tex", "All leaves")             |> plot_estimates("fig1.png",  c(-0.1, 0.3), show_titles = FALSE)
read_estimates("y_sick_cat_dum.tex", diagnoses)      |> plot_estimates("fig3.png",  c(-0.1, 0.3))
read_estimates("y_sick_cd.tex", physicians)          |> plot_estimates("fig2.png",  c(-0.2, 0.4))
read_estimates("y_sick_cat_0cd.tex", diagnoses)      |> plot_estimates("ap3.png",   c(-0.1, 0.3))
read_estimates("y_sick_cat_cd.tex", diagnoses)       |> plot_estimates("ap2.png",   c(-0.1, 0.3))
read_estimates("y_sick_daily_lags.tex", windows)     |> plot_estimates("daily.png", c(-0.01, 0.05))

# ==============================================================================
# 2. Descriptive figure (Figure 1)
# ==============================================================================

save_panel <- function(plot, out) {
  ggsave(file.path(fig_dir, out), plot, width = 180, height = 180, units = "mm", bg = "white")
}

# ---- Panels a and b: maps -----------------------------------------------------

com_code <- function(x) str_pad(as.character(x), width = 5, pad = "0")

pob    <- read_csv(file.path(csv_dir, "fig_a.csv"), show_col_types = FALSE) |> mutate(cod_comuna = com_code(cod_comuna))
leaves <- read_csv(file.path(csv_dir, "fig_b.csv"), show_col_types = FALSE) |> mutate(cod_comuna = com_code(cod_comuna))

map_data <- st_read(shp_file, quiet = TRUE) |>
  mutate(cod_comuna = com_code(cod_comuna)) |>
  left_join(left_join(leaves, pob, by = "cod_comuna"), by = "cod_comuna") |>
  mutate(rate = coalesce(1000 * sum / pob, 0)) |>
  st_transform(4326)

fig_a <- ggplot(map_data) +
  geom_sf(aes(fill = pob), color = NA) +
  scale_fill_gradient(low = "green", high = "red", labels = label_number(big.mark = ",", accuracy = 1)) +
  coord_sf(xlim = c(-80, -66)) +
  labs(title = "Number of FONASA workers", fill = NULL) +
  theme_void()
save_panel(fig_a, "fig_a.png")

fig_b <- ggplot(map_data) +
  geom_sf(aes(fill = rate), color = NA) +
  scale_fill_gradient(low = "green", high = "red") +
  coord_sf(xlim = c(-80, -66)) +
  labs(title = "Daily sick leave cases per 1,000 workers", fill = NULL) +
  theme_void()
save_panel(fig_b, "fig_b.png")

# ---- Panels c, d and e: horizontal bars ----------------------------------------

bar_theme <- theme_minimal() +
  theme(plot.title = element_text(hjust = 0.5), panel.grid = element_blank())
bar_scale <- scale_y_continuous(labels = label_number(suffix = "%"), expand = expansion(mult = c(0, 0.1)))
pct_label <- function(x) paste0(round(100 * x, 1), "%")

durations <- c("Over 40 days", "29-40 days", "22-28 days", "15-21 days", "8-14 days", "4-7 days", "1-3 days")
fig_c <- read_csv(file.path(csv_dir, "fig_c.csv"), show_col_types = FALSE) |>
  mutate(cat_days = factor(cat_days, levels = durations)) |>
  ggplot(aes(x = cat_days, y = 100 * percent)) +
  geom_col(fill = "#08306B") +
  geom_text(aes(label = pct_label(percent)), hjust = -0.1, size = 3.5) +
  coord_flip() + bar_scale + bar_theme +
  labs(title = "Sick leave cases by duration (%)", x = NULL, y = NULL)
save_panel(fig_c, "fig_c.png")

weekdays_rev <- c("Sunday", "Saturday", "Friday", "Thursday", "Wednesday", "Tuesday", "Monday")
fig_d <- read_csv(file.path(csv_dir, "fig_d.csv"), show_col_types = FALSE) |>
  mutate(dow = factor(dow, levels = weekdays_rev)) |>
  pivot_longer(c(Start, Emission), names_to = "type", values_to = "percent") |>
  ggplot(aes(x = dow, y = 100 * percent, fill = type)) +
  geom_col(position = position_dodge(width = 0.9)) +
  geom_text(aes(label = pct_label(percent)), position = position_dodge(width = 0.9), hjust = -0.1, size = 3.5) +
  scale_fill_manual(values = c("Start" = "#08306B", "Emission" = "#4292C6")) +
  coord_flip() + bar_scale + bar_theme +
  labs(title = "Sick leave cases by start day (%)", x = NULL, y = NULL, fill = NULL)
save_panel(fig_d, "fig_d.png")

chapters <- c(
  "F00-F99" = "Mental and behavioural disorders (F00-F99)",
  "M00-M99" = "Musculoskeletal system and connective tissue (M00-M99)",
  "J00-J99" = "Diseases of respiratory system (J00-J99)",
  "U00-U99" = "Special/emergency codes (U00-U99)",
  "S00-T98" = "Injury, poisoning and other external causes (S00-T98)",
  "A00-B99" = "Infectious & parasitic diseases (A00-B99)"
)
fig_e <- read_csv(file.path(csv_dir, "fig_e.csv"), show_col_types = FALSE) |>
  slice_max(percent, n = 6) |>
  mutate(
    chapter = coalesce(unname(chapters[res_cod_capitulo_cie10]), res_cod_capitulo_cie10),
    chapter = reorder(chapter, percent)
  ) |>
  ggplot(aes(x = chapter, y = 100 * percent)) +
  geom_col(fill = "#08306B") +
  geom_text(aes(label = pct_label(percent)), hjust = -0.1, size = 3.5) +
  coord_flip() + bar_scale + bar_theme +
  labs(title = "Sick leave cases by top 6 disease groups (%)", x = NULL, y = NULL)
save_panel(fig_e, "fig_e.png")

# ---- Panel f: cases (bars) and mean duration (lines) by age and sex ------------

df_f <- read_csv(file.path(csv_dir, "fig_f.csv"), show_col_types = FALSE) |>
  mutate(
    gender = factor(gender, levels = c(0, 1), labels = c("Female", "Male")),
    age    = paste(str_replace(age, "-", "\u2013"), "years")
  )
scale_factor <- max(df_f$sum, na.rm = TRUE) / max(df_f$dias_otorgados, na.rm = TRUE)
sex_colors   <- c("#08306B", "#4292C6")

fig_f <- ggplot(df_f, aes(x = age)) +
  geom_col(aes(y = sum, fill = gender), position = position_dodge(width = 0.8), width = 0.7) +
  geom_line(aes(y = dias_otorgados * scale_factor, color = gender, group = gender), linewidth = 1) +
  geom_point(aes(y = dias_otorgados * scale_factor, color = gender), size = 2) +
  scale_y_continuous(
    name     = "Annual sick leave cases per 100 workers",
    sec.axis = sec_axis(~ . / scale_factor, breaks = seq(0, 21, by = 4.5), name = "Days per sick leave")
  ) +
  scale_fill_manual(values = sex_colors) +
  scale_color_manual(values = sex_colors) +
  labs(title = "Sick leave by age group and sex", x = NULL, fill = NULL, color = NULL) +
  bar_theme
save_panel(fig_f, "fig_f.png")

# ==============================================================================
# 3. Diagnosis mix by physician percentile (cited in the text, not shown)
# ==============================================================================

mix_labels <- c(ment = "Mental", musc = "Musculoskeletal", resp = "Respiratory", other = "Other")
mix_colors <- c(ment = "#F4A3A3", musc = "#F6D55C", resp = "#5DADE2", other = "grey70")

ap7 <- read_csv(file.path(csv_dir, "physician_mix.csv"), show_col_types = FALSE) |>
  pivot_longer(c(ment, musc, resp, other), names_to = "category", values_to = "share") |>
  mutate(category = factor(category, levels = names(mix_labels))) |>
  ggplot(aes(x = prof_pct, y = share, fill = category)) +
  geom_col(width = 0.9, position = position_stack(reverse = TRUE)) +
  scale_x_continuous(breaks = seq(5, 100, by = 5), limits = c(1, 101)) +
  scale_y_continuous(labels = percent_format(accuracy = 1), expand = c(0, 0)) +
  scale_fill_manual(values = mix_colors, labels = mix_labels) +
  labs(x = "Doctor percentile", y = "Share of sick leave by type", fill = NULL) +
  theme_minimal(base_size = 13) +
  theme(
    panel.grid.major.x = element_blank(),
    panel.grid.minor   = element_blank(),
    axis.text.x        = element_text(angle = 45, hjust = 1)
  )
ggsave(file.path(fig_dir, "ap7.png"), ap7, width = 14, height = 10, dpi = 300, bg = "white")

/*==============================================================================
  Heat and Certified Sickness Absence: Evidence from Chilean Medical Leave Records

  02_analysis.do   Runs every regression in the paper and exports the tables.

  Needs: the datasets written by 01_build_data.do, and
         ssc install reghdfe, ftools, estout

  Writes to $out/tables:
    fig1.tex               estimates plotted in Figure 2
    table1.tex             Table 1
    table2.tex             Table 2
    y_sick_cat_dum.tex     estimates plotted in Figure 3
    y_sick_cd.tex          estimates plotted in Figure 4
    y_sick_cat_0cd.tex     estimates plotted in Figure 5
    y_sick_cat_cd.tex      estimates plotted in Figure 6
    y_sick_daily_lags.tex  Table 3 and estimates plotted in Figure 7
    intext_timing.tex      leaves issued on/after vs. before onset (cited in text)
  The log also reports the sample sizes and shares cited in the text.
==============================================================================*/

clear all
set more off

*==============================================================================*
* 0. Paths and options  (the only block to edit)
*==============================================================================*

global path "C:/Users/black/Documents/GitHub/env-shocks-and-leave-sicks"
global data "$path/remote/data/D_replication"
global out  "$path/replication/output"

* Workers whose commune has no temperature data (about 1% of worker-weeks).
*   1 = keep them with all bins equal to zero, i.e. as if every day had been
*       20-21 C. This is what the current Figures 2 and 3 do (N = 20,027,214).
*   0 = drop them, as Tables 1 and 2 do (N = 19,815,615).
global notemp_as_ref 1

capture mkdir "$out"
capture mkdir "$out/tables"
capture mkdir "$out/logs"

capture log close
log using "$out/logs/02_analysis.log", replace text

global fe    absorb(week cod_comuna reg_month) vce(cluster cod_comuna)
global stars star(* 0.10 ** 0.05 *** 0.01)
global stats stats(N Mean, fmt("%9.0fc" "%9.4fc"))

*==============================================================================*
* 1. Main sample
*==============================================================================*

use "$data/panel_main.dta", clear
drop if inlist(year, 2020, 2021)
merge m:1 cod_comuna week using "$data/climate_week.dta", keep(1 3) nogenerate
if $notemp_as_ref {
	foreach v of varlist tmax_dum_* {
		replace `v' = 0 if `v' == .
	}
}

*--- Figure 2: temperature bins ------------------------------------------------
estimates clear
eststo m1: reghdfe y_dum tmax_dum_*, $fe
gen byte insample = e(sample)
esttab m1 using "$out/tables/fig1.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
	$stars keep(tmax_dum_*) b(%9.4f) se(%9.3f) $stats mtitles("Dummy")

*--- Sample description cited in Section 3.2 -----------------------------------
quietly summarize y_dum if insample
display "Weekly panel: worker-weeks = " %12.0fc r(N) "   mean of outcome (%) = " %6.4f r(mean)
foreach v in benef_enciptado cod_comuna {
	egen byte tag = tag(`v') if insample
	quietly count if tag == 1
	display "Weekly panel: distinct `v' = " %12.0fc r(N)
	drop tag
}

*--- Figure 3: by diagnosis ----------------------------------------------------
estimates clear
local i = 0
foreach v in resp card musc ment ren inj {
	local ++i
	eststo m`i': reghdfe `v' tmax_dum_*, $fe
}
esttab m* using "$out/tables/y_sick_cat_dum.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
	$stars keep(tmax_dum_*) b(%9.4f) se(%9.3f) $stats ///
	mtitles("Respiratory" "Cardiovascular" "Musculoskeletal" "Mental health" "Renal" "Injury")

*--- Cited in the abstract and introduction: issued on/after vs. before onset --
estimates clear
eststo m1: reghdfe y_re  tmax_dum_*, $fe
eststo m2: reghdfe y_ant tmax_dum_*, $fe
esttab m* using "$out/tables/intext_timing.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
	$stars keep(tmax_dum_*) b(%9.4f) se(%9.3f) $stats mtitles("On or after onset" "Before onset")

*--- Table 1: maximum, minimum and their interaction ---------------------------
* Column 1: hottest day of the week (its maximum and its minimum)
* Column 2: warmest night of the week (its minimum and that day's maximum)
foreach v in tmax_max tmax_max_min tmin_max tmin_max_max {
	egen mean_v = mean(`v')
	replace `v' = `v' - mean_v
	drop mean_v
}
estimates clear
eststo m1: reghdfe y_dum c.tmax_max##c.tmax_max_min, $fe
eststo m2: reghdfe y_dum c.tmin_max##c.tmin_max_max, $fe
esttab m* using "$out/tables/table1.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
	$stars b(%9.4f) se(%9.4f) $stats mtitles("Max" "Min") ///
	coeflabels(tmax_max "Tmax, hottest day" tmax_max_min "Tmin, hottest day" ///
		c.tmax_max#c.tmax_max_min "Tmax x Tmin, hottest day" ///
		tmin_max "Tmin, warmest night" tmin_max_max "Tmax, warmest night" ///
		c.tmin_max#c.tmin_max_max "Tmin x Tmax, warmest night" _cons "Constant")

*--- Table 2: early and late week ----------------------------------------------
* Early = Monday to Wednesday, late = Thursday to Sunday.
* Columns 1, 2, 4 and 5 are the four combinations discussed in the text;
* columns 3 and 6 include both halves of the week together.
estimates clear
foreach s in max mean {
	eststo `s'1: reghdfe early_sl early_`s', $fe
	eststo `s'2: reghdfe early_sl late_`s', $fe
	eststo `s'3: reghdfe early_sl early_`s' late_`s', $fe
	eststo `s'4: reghdfe late_sl early_`s', $fe
	eststo `s'5: reghdfe late_sl late_`s', $fe
	eststo `s'6: reghdfe late_sl early_`s' late_`s', $fe
}
esttab max1 max2 max3 max4 max5 max6 using "$out/tables/table2.tex", replace fragment ///
	nonumber booktabs collabels(none) nonotes nogaps nolines $stars b(%9.4f) se(%9.3f) ///
	mtitles("Early" "Early" "Early" "Late" "Late" "Late") ///
	coeflabels(early_max "Tmax - Early" late_max "Tmax - Late" _cons "Constant") stats(N, fmt("%12.0fc")) ///
	prehead("{" "\def\sym#1{\ifmmode^{#1}\else\(^{#1}\)\fi}" "\begin{tabular}{l*{6}{c}}" "\toprule") ///
	posthead("\midrule" "\multicolumn{7}{l}{\textit{Maximum over the days}} \\") ///
	prefoot("\midrule")
esttab mean1 mean2 mean3 mean4 mean5 mean6 using "$out/tables/table2.tex", append fragment ///
	nonumber nomtitles booktabs collabels(none) nonotes nogaps nolines $stars b(%9.4f) se(%9.3f) ///
	coeflabels(early_mean "Tmax - Early" late_mean "Tmax - Late" _cons "Constant") stats(N, fmt("%12.0fc")) ///
	posthead("\midrule" "\multicolumn{7}{l}{\textit{Mean over the days}} \\") ///
	prefoot("\midrule") postfoot("\bottomrule" "\end{tabular}" "}")

*==============================================================================*
* 2. Physician samples
*==============================================================================*

use "$data/panel_physician.dta", clear
drop if inlist(year, 2020, 2021)
merge m:1 cod_comuna week using "$data/climate_week.dta", keep(1 3) keepusing(tmax_dum_*) nogenerate

*--- Figure 4: all leaves, by group --------------------------------------------
estimates clear
eststo m1: reghdfe y_dum tmax_dum_* if group == 2, $fe
eststo m2: reghdfe y_dum tmax_dum_* if group == 0, $fe
eststo m3: reghdfe y_dum tmax_dum_* if group == 1, $fe
esttab m* using "$out/tables/y_sick_cd.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
	$stars keep(tmax_dum_*) b(%9.4f) se(%9.3f) $stats ///
	mtitles("No cheating" "No cheating - 1 sick leave" "Cheating")

*--- Figures 5 and 6: by diagnosis ---------------------------------------------
foreach g in 2 1 {
	local file = cond(`g' == 2, "y_sick_cat_0cd", "y_sick_cat_cd")
	estimates clear
	local i = 0
	foreach v in resp card musc ment ren inj {
		local ++i
		eststo m`i': reghdfe `v' tmax_dum_* if group == `g', $fe
	}
	esttab m* using "$out/tables/`file'.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
		$stars keep(tmax_dum_*) b(%9.4f) se(%9.3f) $stats ///
		mtitles("Respiratory" "Cardiovascular" "Musculoskeletal" "Mental health" "Renal" "Injury")
}

*==============================================================================*
* 3. Appendix A: daily specification on commune-day rates
*
* RECONSTRUCTED from the text of Appendix A: the original code was not found in
* the project folder. Check the output against the published Table 3, where
* N = 616,651 / 615,981 / 614,641 / 612,296 / 615,640.
*==============================================================================*

use cod_comuna date tmax using "$data/climate_day.dta", clear
merge 1:1 cod_comuna date using "$data/commune_day.dta", keep(1 3) nogenerate
xtset cod_comuna date
gen year = year(date)
gen reg_month = 100*month(date) + floor(cod_comuna/1000)

* Daily bins: 10 is "11 or less", 32 is "32 or more", 20-21 is omitted
local bins 10 12 14 16 18 22 24 26 28 30 32
foreach b of local bins {
	gen byte d`b' = inlist(tmax, `b', `b'+1) if tmax != .
}
replace d10 = tmax <= 11 if tmax != .
replace d32 = tmax >= 32 if tmax != .

* Share of days of each window in each bin (missing if any day is missing).
* Windows are days before the leave; negative numbers are days after it.
estimates clear
local i = 0
foreach window in "0" "1/2" "3/6" "7/13" "-3/-1" {
	local ++i
	foreach b of local bins {
		local sum "0"
		local n = 0
		foreach k of numlist `window' {
			if `k' >= 0 local term "L`k'.d`b'"
			else        local term "F`=abs(`k')'.d`b'"
			local sum "`sum' + `term'"
			local ++n
		}
		gen tmax_dum_`b' = (`sum')/`n'
	}
	reghdfe y_day tmax_dum_* if !inlist(year, 2020, 2021) [aw = n_risk], ///
		absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
	gen byte insample = e(sample)
	quietly summarize y_day [aw = n_risk] if insample
	local mean = r(mean)
	estadd scalar Mean = `mean'
	eststo d`i'
	if `i' == 1 {
		quietly summarize n_risk if insample
		display "Daily panel: worker-days = " %14.0fc r(sum)
		egen byte tag = tag(cod_comuna) if insample
		quietly count if tag == 1
		display "Daily panel: communes = " r(N)
		drop tag
	}
	drop tmax_dum_* insample
}
esttab d* using "$out/tables/y_sick_daily_lags.tex", replace nonumber booktabs collabels(none) nonotes nogaps ///
	$stars keep(tmax_dum_*) b(%9.4f) se(%9.4f) $stats ///
	mtitles("Lag 0" "Lags 1-2" "Lags 3-6" "Lags 7-13" "Leads 1-3")

*==============================================================================*
* 4. Shares cited in the text
*==============================================================================*

use resp card musc ment ren inj top1pct using "$data/leaves.dta", clear
gen byte six_groups = resp | card | musc | ment | ren | inj
quietly summarize six_groups
display "Share of leaves in the six diagnosis groups = " %5.3f r(mean)
quietly summarize top1pct
display "Share of leaves issued by top-1% physicians = " %5.3f r(mean)

log close

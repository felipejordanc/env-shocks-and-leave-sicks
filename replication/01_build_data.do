/*==============================================================================
  Heat and Certified Sickness Absence: Evidence from Chilean Medical Leave Records

  01_build_data.do   Builds every dataset used in the paper from the raw files.

  Writes to $data (confidential microdata, never commit):
    atrisk_months.dta     worker x month   formally employed in t and in t-1 to t-3
    worker_commune.dta    worker x year    commune of residence, sex, age group
    leaves.dta            leave            dates, diagnosis group, physician percentile
    panel_main.dta        worker x week    main sample       (Figs 2, 3; Tables 1, 2)
    panel_physician.dta   worker x week    physician samples (Figs 4, 5, 6)
    commune_day.dta       commune x day    daily leave rate  (Appendix A)
    climate_day.dta       commune x day    daily max and min temperature
    climate_week.dta      commune x week   temperature bins and weekly aggregates

  Writes to $out/figure_data (aggregates only):
    fig_a.csv ... fig_f.csv, physician_mix.csv

  Run order: 01_build_data.do -> 02_analysis.do -> 03_figures.R
==============================================================================*/

clear all
set more off
set sortseed 12345      // makes the choice between same-day leaves reproducible

*==============================================================================*
* 0. Paths  (the only block to edit)
*==============================================================================*

global path "C:/Users/black/Documents/GitHub/env-shocks-and-leave-sicks"

* Raw inputs
global raw_leaves  "$path/remote/data/A_raw/sick leaves/T8314.csv"
global raw_pop     "$path/remote/data/A_raw/population"
global raw_sii     "C:/Users/black/Documents/Plantillas personalizadas de Office/OneDrive_6_7-11-2025_0_100/LT8696_TEST_999_20250710"
global raw_climate "E:/Sick leave/microdatos_manzana/Centroide"
global raw_com21   "C:/Users/black/Dropbox/codigo_comunas.dta"                          // key: comuna
global raw_com22   "C:/Users/black/Dropbox/GSL/Bases intermedias/codigo_comunas.dta"    // key: comuna_beneficiario

* Outputs
global data "$path/remote/data/D_replication"
global out  "$path/replication/output"

capture mkdir "$data"
capture mkdir "$out"
capture mkdir "$out/figure_data"
capture mkdir "$out/logs"

capture log close
log using "$out/logs/01_build_data.log", replace text

*==============================================================================*
* 1. Formal employment (SII): months at risk and main worker sample
*==============================================================================*

local files : dir "$raw_sii" files "*.txt"
local n = 0
foreach f of local files {
	local ++n
	import delimited "$raw_sii/`f'", varnames(1) clear
	rename codigo_cotizante benef_enciptado
	tostring periodo_renta, replace
	gen month = monthly(substr(periodo_renta,1,4) + "m" + substr(periodo_renta,5,2), "YM")
	format month %tm
	drop if month < tm(2017m9)
	keep benef_enciptado month
	duplicates drop benef_enciptado month, force
	tempfile e_`n'
	save `e_`n''
}
use `e_1', clear
forvalues y = 2/`n' {
	append using `e_`y''
}
duplicates drop benef_enciptado month, force
compress

* All workers ever seen in SII: pool for the comparison group in section 5
preserve
keep benef_enciptado
duplicates drop benef_enciptado, force
tempfile workers_sii
save `workers_sii'
restore

* At risk: employed in the month and in each of the three previous months
* (done in ten blocks of workers to limit memory use)
preserve
duplicates drop benef_enciptado, force
xtile pct_id = benef_enciptado, nq(10)
drop month
tempfile pct
save `pct'
restore
merge m:1 benef_enciptado using `pct', nogenerate
forvalues i = 1/10 {
	preserve
	keep if pct_id == `i'
	gen present = 1
	fillin benef_enciptado month
	bysort benef_enciptado (month): gen n_months = present + present[_n-1] + present[_n-2] + present[_n-3]
	keep if n_months == 4
	keep benef_enciptado month
	tempfile pct_`i'
	save `pct_`i''
	restore
}
use `pct_1', clear
forvalues i = 2/10 {
	append using `pct_`i''
}
duplicates drop benef_enciptado month, force
drop if month == tm(2017m12)
save "$data/atrisk_months.dta", replace

* Main sample: 0.02% of at-risk workers in each month, pooled over months
set seed 12345
sample 0.02, by(month)
duplicates drop benef_enciptado, force
keep benef_enciptado
tempfile sample_main
save `sample_main'

*==============================================================================*
* 2. FONASA population files: commune of residence, sex and age group
*==============================================================================*

foreach y in 2018 2019 2020 {
	import delimited "$raw_pop/Base Beneficiarios/Data Poblacion `y'.csv", clear varnames(1)
	gen sex = sexo_cor == "HOMBRE"
	keep benef_enciptado cod_comuna_pernat sex edad_tramo
	gen year = `y'
	tempfile b_`y'
	save `b_`y''
}
foreach y in 2022 2023 2024 {
	import delimited "$raw_pop/Base Beneficiarios/Data Poblacion `y'.csv", clear varnames(1)
	rename código_beneficiario benef_enciptado
	gen sex = sexo == "Hombre"
	keep benef_enciptado comuna_beneficiario sex edad_tramo
	merge m:1 comuna_beneficiario using "$raw_com22", update keep(3) nogenerate
	keep benef_enciptado cod_comuna_pernat sex edad_tramo
	gen year = `y'
	tempfile b_`y'
	save `b_`y''
}
import delimited "$raw_pop/Benef_FNS_2021/Benef_FNS_2021.txt", clear varnames(1)
rename id_asegurado benef_enciptado
merge m:1 comuna using "$raw_com21", update keep(3) nogenerate
gen sex = sexo == "HOMBRE"
gen edad_tramo = string(floor(edad/10))         // 2021 reports age in years: "2" = 20 to 29
keep benef_enciptado cod_comuna_pernat sex edad_tramo
gen year = 2021
tempfile b_2021
save `b_2021'

use `b_2018', clear
forvalues y = 2019/2024 {
	append using `b_`y''
}
rename cod_comuna_pernat cod_comuna

* Sex and age group are fixed at the first year in which the person is observed
bysort benef_enciptado (year): gen gender = sex[1]          // 1 = male
bysort benef_enciptado (year): gen edad_1 = edad_tramo[1]
gen str5 age = ""
replace age = "20-29" if inlist(edad_1, "20 a 29 años", "20 a 24 años", "25 a 29 años", "2")
replace age = "30-39" if inlist(edad_1, "30 a 39 años", "30 a 34 años", "35 a 39 años", "3")
replace age = "40-49" if inlist(edad_1, "40 a 49 años", "40 a 44 años", "45 a 49 años", "4")
replace age = "50-59" if inlist(edad_1, "50 a 59 años", "50 a 54 años", "55 a 59 años", "5")
keep benef_enciptado year cod_comuna gender age
compress
save "$data/worker_commune.dta", replace

*==============================================================================*
* 3. Medical leaves
*==============================================================================*

import delimited "$raw_leaves", clear varnames(1)
rename encripbi_rut_traba benef_enciptado
gen date  = daily(fecha_emision, "DMY")         // date of issue
gen onset = daily(fecha_desde, "DMY")           // first day of incapacity
format date onset %td
gen delta = date - onset

* Diagnosis groups (ICD-10)
gen byte resp = res_cod_capitulo_cie10 == "J00-J99"
gen byte card = res_cod_capitulo_cie10 == "I00-I99"
gen byte musc = res_cod_capitulo_cie10 == "M00-M99"
gen byte ment = res_cod_capitulo_cie10 == "F00-F99"
gen num = real(substr(res_diagnostico_cie10, 2, .)) if res_cod_capitulo_cie10 == "N00-N99"
gen byte ren  = res_diagnostico_cie10 == "E86" | num < 20       // N00-N19 and E86
gen byte inj  = res_cod_capitulo_cie10 == "S00-T98"

* Physicians ranked by number of leaves issued over the whole period
preserve
gen n_leaves = 1
collapse (sum) n_leaves, by(rut_prof_encriptado)
egen rank_prof = rank(n_leaves)
egen p99 = pctile(rank_prof), p(99)
gen byte top1pct = rank_prof >= p99
xtile prof_pct = rank_prof, nq(100)
keep rut_prof_encriptado top1pct prof_pct
tempfile physicians
save `physicians'
restore
merge m:1 rut_prof_encriptado using `physicians', nogenerate

keep benef_enciptado date onset delta dias_otorgados cod_tipo_licencia ///
	res_cod_capitulo_cie10 resp card musc ment ren inj top1pct prof_pct
compress
save "$data/leaves.dta", replace

*==============================================================================*
* 4. Data behind Figure 1 (panels a-f) and the physician mix cited in the text
*==============================================================================*

* Panel a: persons per commune (commune in the first year observed)
use benef_enciptado year cod_comuna using "$data/worker_commune.dta", clear
sort benef_enciptado year
collapse (first) cod_comuna, by(benef_enciptado)
gen pob = 1
collapse (sum) pob, by(cod_comuna)
export delimited "$out/figure_data/fig_a.csv", replace

* Persons by sex and age group: denominator of panel f
use benef_enciptado gender age using "$data/worker_commune.dta", clear
keep if age != ""
duplicates drop benef_enciptado, force
gen total = 1
collapse (sum) total, by(gender age)
tempfile total
save `total'

use benef_enciptado date onset res_cod_capitulo_cie10 dias_otorgados using "$data/leaves.dta", clear
gen year = year(date)
merge m:1 benef_enciptado year using "$data/worker_commune.dta", keep(3) nogenerate
duplicates drop

* Panel b: mean daily number of leaves per commune
preserve
gen sum = 1
collapse (sum) sum, by(cod_comuna date)
fillin cod_comuna date
replace sum = 0 if sum == .
collapse (mean) sum, by(cod_comuna)
export delimited "$out/figure_data/fig_b.csv", replace
restore

* Panel c: distribution of leaves by duration
preserve
gen cat_days = "1-3 days"
replace cat_days = "4-7 days"     if inrange(dias_otorgados, 4, 7)
replace cat_days = "8-14 days"    if inrange(dias_otorgados, 8, 14)
replace cat_days = "15-21 days"   if inrange(dias_otorgados, 15, 21)
replace cat_days = "22-28 days"   if inrange(dias_otorgados, 22, 28)
replace cat_days = "29-40 days"   if inrange(dias_otorgados, 29, 40)
replace cat_days = "Over 40 days" if dias_otorgados > 40
contract cat_days, freq(sum)
egen total = total(sum)
gen percent = sum/total
keep cat_days percent
export delimited "$out/figure_data/fig_c.csv", replace
restore

* Panel d: distribution of leaves by weekday of issue and of onset
label define dowlbl 0 "Sunday" 1 "Monday" 2 "Tuesday" 3 "Wednesday" 4 "Thursday" 5 "Friday" 6 "Saturday"
local N = _N
preserve
gen dow = dow(date)
contract dow, freq(Emission)
tempfile issue
save `issue'
restore
preserve
gen dow = dow(onset)
contract dow, freq(Start)
merge 1:1 dow using `issue', nogenerate
label values dow dowlbl
replace Start    = Start/`N'
replace Emission = Emission/`N'
export delimited "$out/figure_data/fig_d.csv", replace
restore

* Panel e: distribution of leaves by ICD-10 chapter
preserve
contract res_cod_capitulo_cie10, freq(sum)
egen total = total(sum)
gen percent = sum/total
keep res_cod_capitulo_cie10 percent
export delimited "$out/figure_data/fig_e.csv", replace
restore

* Panel f: leaves per 100 persons and mean duration, by sex and age group
keep if age != ""
gen sum = 1
collapse (sum) sum (mean) dias_otorgados, by(gender age year)
collapse (mean) sum dias_otorgados, by(gender age)
merge 1:1 gender age using `total', nogenerate
replace sum = 100*sum/total
export delimited "$out/figure_data/fig_f.csv", replace

* Diagnosis mix by physician percentile (Introduction and Section 5.5)
use resp musc ment prof_pct using "$data/leaves.dta", clear
gen byte other = !resp & !musc & !ment
collapse (mean) ment musc resp other, by(prof_pct)
export delimited "$out/figure_data/physician_mix.csv", replace

*==============================================================================*
* 5. Worker samples for the physician split
*      group 1: majority of leaves issued by top-1% physicians      (130,000)
*      group 0: at least one leave, majority from other physicians  (130,000)
*      group 2: SII workers outside group 1's population, not already drawn;
*               includes workers who never take a leave             (130,000)
*==============================================================================*

use benef_enciptado top1pct using "$data/leaves.dta", clear
collapse (mean) top1pct, by(benef_enciptado)
replace top1pct = top1pct >= 0.5

preserve
keep if top1pct == 1
keep benef_enciptado
tempfile only_top
save `only_top'
restore

set seed 12345
sample 130000, count by(top1pct)
tempfile sample_takers
save `sample_takers'
forvalues g = 0/1 {
	use `sample_takers', clear
	keep if top1pct == `g'
	keep benef_enciptado
	tempfile sample_`g'
	save `sample_`g''
}

use `workers_sii', clear
merge 1:1 benef_enciptado using `only_top', keep(1) nogenerate
merge 1:1 benef_enciptado using `sample_takers', keep(1) nogenerate
keep benef_enciptado
set seed 1234
sample 130000, count
tempfile sample_2
save `sample_2'

*==============================================================================*
* 6. Diagnosis and within-week timing outcomes, by worker-week
*==============================================================================*

use `sample_main', clear
forvalues g = 0/2 {
	append using `sample_`g''
}
duplicates drop benef_enciptado, force
tempfile all_workers
save `all_workers'

use benef_enciptado date delta resp card musc ment ren inj using "$data/leaves.dta", clear
merge m:1 benef_enciptado using `all_workers', keep(3) nogenerate
keep if inrange(delta, -7, 7)
gen week = wofd(date)
gen byte early_sl = inlist(dow(date), 1, 2, 3)            // issued Monday to Wednesday
gen byte late_sl  = inlist(dow(date), 4, 5, 6, 0)         // issued Thursday to Sunday
collapse (max) resp card musc ment ren inj early_sl late_sl, by(benef_enciptado week)
tempfile types
save `types'

*==============================================================================*
* 7. Worker panels
*==============================================================================*

/* build_panel turns a list of workers into a worker x week panel for 2018-2024.

   y_dum = 100 if the worker starts a leave in the week, 0 if not, and missing if
     (i)   the worker is not at risk (not employed, or commune unknown), or
     (ii)  every day of the week belongs to a leave that started earlier.
   A leave counts if it was issued within 7 days of onset and lasts under 30 days.
   It is dated by its day of issue.
   Weeks are Stata weeks (wofd): week 1 is 1-7 January, whatever the weekday.       */

capture program drop build_panel
program define build_panel
	syntax, workers(string) types(string) weekly(string) [daily(string)]

	* a. Leaves that count
	use benef_enciptado date delta dias_otorgados cod_tipo_licencia using "$data/leaves.dta", clear
	merge m:1 benef_enciptado using "`workers'", keep(3) nogenerate
	keep if inrange(delta, -7, 7)
	duplicates drop benef_enciptado date, force
	keep if dias_otorgados < 30
	gen byte reactive = delta >= 0
	drop delta
	tempfile sick
	save `sick'

	* b. Worker x day calendar
	clear
	set obs `=mdy(12,31,2024) - mdy(1,1,2018) + 1'
	gen date = mdy(1,1,2018) + _n - 1
	format date %td
	tempfile dates
	save `dates'
	use "`workers'", clear
	cross using `dates'
	merge 1:1 benef_enciptado date using `sick', keep(1 3) nogenerate
	gen byte start = cod_tipo_licencia != .
	gen enddate = date + dias_otorgados - 1 if dias_otorgados != .
	bysort benef_enciptado (date): replace enddate = enddate[_n-1] ///
		if enddate[_n-1] > date[_n-1] & enddate[_n-1] != . & enddate == .
	gen byte ongoing = enddate != . & start == 0          // on a leave that started earlier
	drop cod_tipo_licencia dias_otorgados enddate

	* c. At risk: employed, with a known commune of residence
	gen month = mofd(date)
	merge m:1 benef_enciptado month using "$data/atrisk_months.dta", keep(1 3)
	gen byte atrisk = _merge == 3
	drop _merge month
	gen year = year(date)
	merge m:1 benef_enciptado year using "$data/worker_commune.dta", keep(1 3) keepusing(cod_comuna) nogenerate
	replace atrisk = 0 if cod_comuna == .
	compress

	* d. Optional commune x day rate (Appendix A)
	if "`daily'" != "" {
		preserve
		keep if atrisk == 1 & ongoing == 0
		gen n_risk = 1
		collapse (mean) y_day = start (sum) n_risk, by(cod_comuna date)
		replace y_day = 100*y_day
		save "`daily'", replace
		restore
	}

	* e. Collapse to weeks
	gen week = wofd(date)
	format week %tw
	gen byte days      = 1
	gen byte start_re  = start == 1 & reactive == 1
	gen byte start_ant = start == 1 & reactive == 0
	collapse (max) start start_re start_ant cod_comuna year (sum) days ongoing atrisk, by(benef_enciptado week)
	gen y_dum = 100*start     if atrisk > 0 & ongoing < days
	gen y_re  = 100*start_re  if y_dum != .               // issued on or after onset
	gen y_ant = 100*start_ant if y_dum != .               // issued before onset
	gen reg_month = 100*month(dofw(week)) + floor(cod_comuna/1000)
	drop start start_re start_ant days ongoing atrisk

	* f. Outcomes by diagnosis and by part of the week
	merge 1:1 benef_enciptado week using "`types'", keep(1 3) nogenerate
	foreach v of varlist resp card musc ment ren inj early_sl late_sl {
		replace `v' = 0 if `v' == .
		replace `v' = 100*`v'
		replace `v' = . if y_dum == .
	}
	compress
	save "`weekly'", replace
end

* Main sample. Weeks with a missing outcome are kept: they enter the means used
* to centre the temperatures in Table 1.
build_panel, workers("`sample_main'") types("`types'") ///
	weekly("$data/panel_main.dta") daily("$data/commune_day.dta")

* Physician samples
forvalues g = 0/2 {
	tempfile panel_`g'
	build_panel, workers("`sample_`g''") types("`types'") weekly("`panel_`g''")
	drop y_re y_ant early_sl late_sl
	drop if y_dum == .
	gen byte group = `g'
	save "`panel_`g''", replace
}
use `panel_0', clear
append using `panel_1'
append using `panel_2'
label define group 0 "Leave-takers, other physicians" 1 "High-volume physicians" 2 "Not high-volume"
label values group group
save "$data/panel_physician.dta", replace

*==============================================================================*
* 8. Temperature
*==============================================================================*

* Commune x day: population-weighted mean over census blocks and rural entities
foreach v in tmax tmin {
	import delimited "$raw_climate/`v'_rural.csv", varnames(1) clear
	drop if inlist(entity, 16180, 16437, 16578, 27600, 28120, 28197) | inrange(entity, 16692, 16703)
	gen shp = "ru"
	tempfile rural
	save `rural'
	import delimited "$raw_climate/`v'_manzana.csv", varnames(1) clear
	drop if inrange(entity, 91858, 91870) | inrange(entity, 92890, 92914) | inlist(entity, 91928, 92103, 92492, 92505)
	gen shp = "ma"
	append using `rural'
	rename date date2
	gen date = daily(date2, "YMD")
	format date %td

	preserve
	duplicates drop entity shp, force
	collapse (sum) total_pop = total_pers, by(cod_comuna)
	tempfile pop
	save `pop'
	restore
	merge m:1 cod_comuna using `pop', nogenerate
	gen pob_w = total_pers/total_pop
	replace value = value*pob_w
	collapse (sum) `v' = value, by(cod_comuna date)
	replace `v' = round(`v')
	tempfile clim_`v'
	save `clim_`v''
}
use `clim_tmax', clear
merge 1:1 cod_comuna date using `clim_tmin', nogenerate
compress
save "$data/climate_day.dta", replace

* Commune x week
gen week = wofd(date)
format week %tw

* Share of days in each 2-degree bin of maximum temperature. 20-21 is omitted.
* tmax_dum_10_11 is "11 or less" and tmax_dum_32_33 is "32 or more".
foreach b of numlist 12(2)18 22(2)30 {
	gen byte tmax_dum_`b'_`=`b'+1' = inlist(tmax, `b', `b'+1) if tmax != .
}
gen byte tmax_dum_32_33 = tmax >= 32 if tmax != .
gen byte tmax_dum_10_11 = tmax <= 11 if tmax != .

* Maximum temperature by weekday (Table 2)
local d = 0
foreach day in sun mon tue wed thu fri sat {
	gen `day'_tmax = tmax if dow(date) == `d'
	local ++d
}

* Hottest day of the week and warmest night of the week (Table 1)
bysort cod_comuna week: egen hottest = max(tmax)
bysort cod_comuna week: egen warmest = max(tmin)
gen tmax_max_min = tmin if tmax == hottest         // minimum on the hottest day
gen tmin_max_max = tmax if tmin == warmest         // maximum on the day of the warmest night

collapse (mean) tmax_dum_* (max) sun_tmax-sat_tmax tmax_max = tmax tmin_max = tmin ///
	tmax_max_min tmin_max_max, by(cod_comuna week)

egen early_max  = rowmax(mon_tmax tue_tmax wed_tmax)
egen late_max   = rowmax(thu_tmax fri_tmax sat_tmax sun_tmax)
egen early_mean = rowmean(mon_tmax tue_tmax wed_tmax)
egen late_mean  = rowmean(thu_tmax fri_tmax sat_tmax sun_tmax)
drop sun_tmax-sat_tmax
compress
save "$data/climate_week.dta", replace

log close

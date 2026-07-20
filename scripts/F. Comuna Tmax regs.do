*********************************************
* Purpose: diagnostic event study
*
* Date: 25/03/2026
*
* Author: Matías Black
*********************************************
clear all

************************************************
*                0. Key Macros                 *
************************************************

*Folder globals

di "current user: `c(username)'"
if "`c(username)'" == "black"{
	global path "C:/Users/black/Documents/GitHub/env-shocks-and-leave-sicks"
}



	global rawdata "$path/remote/data/A_raw"
	global usedata "$path/remote/data/B_intermediate"
	global final "$path/remote/data/C_final"
	global graphs "$path/graphs"
	global tables "$path/tables"
	
************************************************
*       1. Regressions                 *
************************************************
import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
gen date = daily(fecha_emision, "DMY")
format date %td
gen year = year(date)
bysort rut_prof_encriptado: gen obs_id_year = _N
preserve
collapse (mean) obs_id_year, by(rut_prof_encriptado)
egen rank_prof = rank(obs_id_year)
egen cutoff = pctile(rank_prof), p(99)
gen top1pct = rank_prof >= cutoff
keep rut_prof_encriptado top1pct
tempfile top1
save `top1'
restore
merge n:1 rut_prof_encriptado using `top1', nogenerate
rename encripbi_rut_traba benef_enciptado


gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
duplicates drop benef_enciptado date, force // Cambiar a keep max
gen reactive = delta>=0
label define deltal 1 "Reactive" 0 "Anticipated"
label values reactive deltal
keep if dias_otorgados <30


gen resp = res_cod_capitulo_cie10 == "J00-J99"
gen card = res_cod_capitulo_cie10 == "I00-I99"
gen infec = res_cod_capitulo_cie10 == "A00-B99"
gen musc = res_cod_capitulo_cie10 == "M00-M99"
gen ment = res_cod_capitulo_cie10 == "F00-F99"
gen num = real(substr(res_diagnostico_cie10, 2, .)) if res_cod_capitulo_cie10 == "N00-N99"
gen ren = res_diagnostico_cie10 == "E86" | num <20
gen dig = res_cod_capitulo_cie10 == "K00-K93"
gen inj = res_cod_capitulo_cie10 == "S00-T98"
gen anticipated = reactive == 0
gen sick1_7 = dias_otorgados <= 7
gen sick8_14 = dias_otorgados <= 14 & dias_otorgados >= 8
gen sick15_20 = dias_otorgados <= 20 & dias_otorgados >= 15
gen sick21_30 = dias_otorgados >= 21

drop num
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
drop if cod_comuna == 0 | cod_comuna == .
gen y_dum = 1
merge n:1 benef_enciptado year using "$usedata/Population.dta", keep(1 3) nogenerate  keepusing(edad_tramo sex)
gen age_20_29 = 1 if edad_tramo == "20 a 29 años"
gen age_30_39 = 1 if edad_tramo == "30 a 39 años"
gen age_40_49 = 1 if edad_tramo == "40 a 49 años"
gen age_50_59 = 1 if edad_tramo == "50 a 59 años"

collapse (sum) y_dum top1pct reactive resp card infec musc ment ren dig inj anticipated sick1_7 sick8_14 sick15_20 sick21_30, by(cod_comuna date)
save "$usedata/Sick_comuna_data.dta", replace
merge n:1 cod_comuna date using "$usedata/tmax_w.dta", nogenerate
fillin cod_comuna date
sort cod_comuna date
foreach m in y_dum top1pct reactive resp card infec musc ment ren dig inj anticipated sick1_7 sick8_14 sick15_20 sick21_30{
	replace `m' = 0 if `m' == .
}
gen month = month(dofw(date))
gen reg = floor(cod_comuna/1000)
gen reg_month= month*100 + reg
save "$usedata/Sick_comuna_reg.dta", replace
use "$usedata/Sick_comuna_reg.dta", clear
xtset cod_comuna date
bys cod_comuna: egen p95_tmax_com = pctile(tmax), p(95)
bys cod_comuna (date): gen heatwave_3d_95_com = tmax >= p95_tmax_com & L.tmax >= p95_tmax_com & L2.tmax >= p95_tmax_com
gen cutoff_95 = tmax - p95_tmax_com
replace cutoff_95 = 0 if cutoff_95 <0
bysort cod_comuna (date): gen lag_95 = cutoff_95 + cutoff_95[_n-1] + cutoff_95[_n-2]+ cutoff_95[_n-3]+ cutoff_95[_n-4]+ cutoff_95[_n-5]+ cutoff_95[_n-6]
bysort cod_comuna (date): gen lead_95 = cutoff_95 + cutoff_95[_n+1] + cutoff_95[_n+2]+ cutoff_95[_n+3]+ cutoff_95[_n+4]+ cutoff_95[_n+5]+ cutoff_95[_n+6]
gen cutoff_30 = tmax - 30
replace cutoff_30 = 0 if cutoff_30 <0
bysort cod_comuna (date): gen lag_30 = cutoff_30 + cutoff_30[_n-1] + cutoff_30[_n-2]+ cutoff_30[_n-3]+ cutoff_30[_n-4]+ cutoff_30[_n-5]+ cutoff_30[_n-6]
bysort cod_comuna (date): gen lead_30 = cutoff_30 + cutoff_30[_n+1] + cutoff_30[_n+2]+ cutoff_30[_n+3]+ cutoff_30[_n+4]+ cutoff_30[_n+5]+ cutoff_30[_n+6]
replace cutoff_30 = 1 if cutoff_30 >1
gen com_month= month*1000000 + cod_comuna
gen week = week(date)
gen year = year(date)

gen week_year = yw(year, week)
format week_year %tw
gen dow = dow(date)
gen doy = doy(date)
merge n:1 cod_comuna using "$usedata/com_pob.dta", keep(1 3)
replace y_dum = (y_dum/pob)*1000

gen tmax_dum_9 = tmax <10
gen tmax_dum_34 = tmax >33 & tmax != .
gen tmax_mean = tmax

forvalues i=5/16{
	gen tmax_dum_`=`i'*2'_`=`i'*2+1' = 0
	replace tmax_dum_`=`i'*2'_`=`i'*2+1' = 1 if tmax == `i'*2 | tmax == `i'*2 + 1
}
drop tmax_dum_20_21

estimates clear
eststo model0p: reghdfe y_dum tmax_dum* [aw=pob], absorb(month reg) vce(cluster reg)

eststo model0p: reghdfe y_dum tmax [aw=pob], absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model1p: reghdfe y_dum heatwave_3d_95_com [aw=pob],  absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model2p: reghdfe y_dum lag_95 [aw=pob], absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model3p: reghdfe y_dum lead_95 [aw=pob], absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model4p: reghdfe y_dum lag_30 [aw=pob], absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model5p: reghdfe y_dum lead_30 [aw=pob], absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model6p: reghdfe y_dum cutoff_30 [aw=pob], absorb(date cod_comuna reg_month) vce(cluster reg)
eststo model7p: reghdfe y_dum cutoff_30 [aw=pob], absorb(com_month week_year dow) vce(cluster reg)





esttab model* using "${tables}/y_sick_iza.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes

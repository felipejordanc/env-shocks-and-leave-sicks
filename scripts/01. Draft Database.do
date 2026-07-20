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
*       1. Random sample                       *
************************************************
local mydir "C:\Users\black\Documents\Plantillas personalizadas de Office\OneDrive_6_7-11-2025_0_100\LT8696_TEST_999_20250710\"
local files : dir "`mydir'" files "*.txt"
local i = 1
foreach f of local files {
	import delimited "`mydir'\`f'", varnames(1) clear
	rename codigo_cotizante benef_enciptado
	tostring periodo_renta, replace
	replace periodo_renta = substr(periodo_renta,1,4) + "m" + substr(periodo_renta,5,2)
	gen date = monthly(periodo_renta, "YM")
	format date %tm
	drop if date < tm(2017m9)
	drop periodo_renta
	duplicates drop benef_enciptado date, force
	keep benef_enciptado date
	tempfile e_`i'
	save `e_`i''
	local ++i
}
use `e_1'
forvalues y = 2/1000{
	append using `e_`y''
}
duplicates drop benef_enciptado date, force
compress

preserve 
duplicates drop benef_enciptado, force
xtile pct_id = benef_enciptado, nq(10)
drop date
tempfile pct
save `pct'
restore
merge n:1 benef_enciptado using `pct', nogenerate
forvalues i=1/10{
	preserve
	keep if pct_id == `i'
	gen present = 1
	fillin benef_enciptado date
	bysort benef_enciptado (date): gen lic_cond = present + present[_n-1] + present[_n-2] + present[_n-3]
	replace lic_cond = lic_cond == 4
	keep if lic_cond == 1
	drop present _fillin lic_cond
	tempfile pct_`i'
	save `pct_`i''
	restore
}
use `pct_1', clear
forvalues y = 2/10{
	append using `pct_`y''
}
duplicates drop benef_enciptado date, force
drop if date == tm(2017m12)
save "$usedata/benef_sampleyear_cond.dta", replace
set seed 12345
sample 0.02, by(date)
duplicates drop benef_enciptado, force
keep benef_enciptado
save "$usedata/benef_sample1.dta", replace

************************************************
*         2. Sick leave data         *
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
merge n:1 benef_enciptado using "$usedata/benef_sample1.dta", nogenerate keep(3)
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
duplicates drop benef_enciptado date, force // Cambiar a keep max
keep benef_enciptado date dias_otorgados cod_tipo_licencia top1pct delta lic_cod_previsional res_categoria_cie10 resp
gen reactive = delta>=0
label define deltal 1 "Reactive" 0 "Anticipated"
label values reactive deltal
keep if dias_otorgados <30
save "$usedata/Sick.dta", replace
************************************************
*         3. ID Comuna         *
************************************************
foreach y in 2018 2019 2020{
	import delimited "$rawdata/population/Base Beneficiarios/Data Poblacion `y'.csv", clear varnames(1) 
	keep benef_enciptado cod_comuna_pernat 
	gen year = `y'
	tempfile b_`y'
	save `b_`y''
}


foreach y in 2022 2023 2024{
	import delimited "$rawdata/population/Base Beneficiarios/Data Poblacion `y'.csv", clear varnames(1) 
	rename código_beneficiario benef_enciptado
	merge n:1 comuna_beneficiario using "C:\Users\black\Dropbox\GSL\Bases intermedias\codigo_comunas.dta", update nogenerate keep(3)
	keep benef_enciptado cod_comuna_pernat
	gen year = `y'
	tempfile b_`y'
	save `b_`y''
}
import delimited "$rawdata/population/Benef_FNS_2021\Benef_FNS_2021.txt", clear varnames(1)
rename id_asegurado benef_enciptado
merge n:1 comuna using "C:\Users\black\Dropbox\codigo_comunas.dta", update nogenerate keep(3)
gen year = 2021
keep benef_enciptado cod_comuna_pernat year
tempfile b_2021
save `b_2021'

use `b_2018'
foreach y in 2019 2020 2021 2022 2023 2024{
	append using `b_`y''
}
rename cod_comuna_pernat cod_comuna
save "$usedata/id_com.dta", replace


************************************************
*         4. Sick leave panel data         *
************************************************

clear all
set obs 1
gen date = mdy(1,1,2018)
format date %td
gen enddate = mdy(12,31,2024)
format enddate %td
expand enddate - date + 1
replace date = date[1] + _n +-1
drop enddate
tempfile dates
save `dates'

use "$usedata/benef_sample1.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
merge 1:1 benef_enciptado date using "$usedata/Sick.dta", keepusing(cod_tipo_licencia dias_otorgados delta reactive resp) nogenerate keep(1 3)
replace cod_tipo_licencia = cod_tipo_licencia !=.
compress
rename cod_tipo_licencia leave
gen enddate = .
replace enddate = date + dias_otorgados - 1 if dias_otorgados != .
bysort benef_enciptado (date): replace enddate = enddate[_n-1] if enddate[_n-1] > date[_n-1] & enddate[_n-1] != . & enddate == .
gen leave2 = leave
replace leave2 = . if enddate != . & leave != 1
replace leave = 1 if enddate != . & leave != 1


drop enddate dias_otorgados
rename date date_td
gen date = mofd(date_td)
format date %tm
merge n:1 benef_enciptado date using "$usedata/benef_sampleyear_cond.dta", keep(1 3) 
gen cond = _merge == 3
drop _merge pct_id date
rename date_td date
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
gen leave3 = leave
gen leave_re = leave if reactive ==1
gen leave_ant = leave  if reactive ==0
replace leave2 = leave2 == .
gen leave_resp = leave if resp ==1

gen week = wofd(date)
format week %tw
drop id delta year reactive
gen suma = 1
compress
preserve
gen month = month(date)
gen reg = floor(cod_comuna/1000)
gen reg_month= month*100 + reg
replace leave =  . if leave2 == 1
rename leave y_dum
replace cond = 0 if cod_comuna == .
replace y_dum = . if cond == 0


replace leave_re = y_dum if leave_re == . & y_dum != 1
replace leave_ant = y_dum if leave_ant == . & y_dum != 1
replace leave_re = 0 if leave_re == . & y_dum == 1
replace leave_ant = 0 if leave_ant == . & y_dum == 1
replace leave_resp = y_dum if leave_resp == . & y_dum != 1
replace leave_resp = 0 if leave_resp == . & y_dum == 1

rename leave_re y_re
rename leave_ant y_ant
rename leave_resp y_resp
replace y_dum = y_dum*100
replace y_re = y_re*100
replace y_resp = y_resp*100
replace y_ant = y_ant*100
gen year = year(date)
drop month reg suma leave2 cond week leave3 resp
compress
save "$usedata/reg_d.dta", replace
restore
collapse (max) leave3 leave_re leave_ant leave_resp cod_comuna (sum) suma leave leave2 cond, by(benef_enciptado week)
rename week date
gen month = month(dofw(date))
gen reg = floor(cod_comuna/1000)
gen reg_month= month*100 + reg
rename leave3 y_dum
replace cond = 0 if cod_comuna == .
replace y_dum = . if cond == 0
replace y_dum = . if leave2 == suma
replace y_dum = 0 if leave2 == leave & leave <suma & cond != 0



replace leave = leave/suma
replace leave = y_dum if y_dum != 1
replace leave_re = y_dum if leave_re == . & y_dum != 1
replace leave_ant = y_dum if leave_ant == . & y_dum != 1
replace leave_re = 0 if leave_re == . & y_dum == 1
replace leave_ant = 0 if leave_ant == . & y_dum == 1
replace leave_resp = y_dum if leave_resp == . & y_dum != 1
replace leave_resp = 0 if leave_resp == . & y_dum == 1

rename leave y_spn
rename leave_re y_re
rename leave_ant y_ant
rename leave_resp y_resp
replace y_dum = y_dum*100
replace y_spn = y_spn*100
replace y_re = y_re*100
replace y_resp = y_resp*100
replace y_ant = y_ant*100
gen year = year(dofw(date))
drop month reg suma leave2 cond
compress
save "$usedata/reg_w.dta", replace
************************************************
*       1. Regressions                 *
************************************************

foreach v in tmax tmin pr{
	import delimited "E:\Sick leave\microdatos_manzana\Centroide/`v'_rural.csv", varnames(1) clear
	drop if entity == 16180 |entity == 16437 |entity == 16578 |entity == 16692 |entity == 16693 |entity == 16694 |entity == 16695 |entity == 16696 |entity == 16697 |entity == 16698 |entity == 16699 |entity == 16700 |entity == 16701 |entity == 16702 |entity == 16703 |entity == 27600 |entity == 28120 |entity == 28197 
	gen shp = "ru"
	tempfile rur
	save `rur'
	import delimited "E:\Sick leave\microdatos_manzana\Centroide/`v'_manzana.csv", varnames(1) clear
	drop if entity >= 91858 & entity <= 91870
	drop if entity >= 92890 & entity <= 92914
	drop if entity == 91928 | entity == 92103 | entity == 92492 | entity == 92505
	gen shp = "ma"
	append using `rur'
	rename date date2
	gen date = daily(date2, "YMD")
	format date %td
	preserve
	duplicates drop entity shp, force
	collapse (sum) total_pers, by(cod_comuna)
	rename total_pers total_pop
	tempfile com
	save `com'
	restore
	merge m:1 cod_comuna using `com', nogenerate
	gen pob_w = total_pers/total_pop
	replace value = value*pob_w
	collapse (sum) value, by(date cod_comuna)
	save "$usedata/climate_`v'.dta", replace
	clear all
}

***************************************

use "$usedata/climate_tmax.dta", clear
rename value tmax
merge 1:1 cod_comuna date using "$usedata/climate_tmin.dta"
rename value tmin
collapse (max) tmax (min) tmin, by(cod_comuna date)
replace tmax = round(tmax)
replace tmin = round(tmin)


gen week = wofd(date)
format week %tw
compress
gen tmax_dum_9 = tmax <10
gen tmax_dum_34 = tmax >33 & tmax != .
gen tmax_mean = tmax

forvalues i=5/16{
	gen tmax_dum_`=`i'*2'_`=`i'*2+1' = 0
	replace tmax_dum_`=`i'*2'_`=`i'*2+1' = 1 if tmax == `i'*2 | tmax == `i'*2 + 1
}
gen suma = 1
gen dow = dow(date)
gen monday_tmax    = tmax if dow == 1
gen tuesday_tmax   = tmax if dow == 2
gen wednesday_tmax = tmax if dow == 3
gen thursday_tmax  = tmax if dow == 4
gen friday_tmax   = tmax if dow == 5
gen saturday_tmax  = tmax if dow == 6
gen sunday_tmax    = tmax if  dow == 0

compress
collapse (sum) tmax_dum* suma (max) tmax monday_tmax-sunday_tmax (mean) tmax_mean, by(cod_comuna week)
forvalues i=5/16{
	replace tmax_dum_`=`i'*2'_`=`i'*2+1' = tmax_dum_`=`i'*2'_`=`i'*2+1'/suma
}
drop tmax_dum_20_21
replace tmax_dum_9 = tmax_dum_9/ suma
replace tmax_dum_34 = tmax_dum_34/suma
compress
rename week date
save "$usedata/tmax_com.dta", replace







































************************************************
*       1. Regressions                 *
************************************************
use "$usedata/tmax_w.dta", clear
gen week = wofd(date)
format week %tw
bysort cod_comuna week: egen tmax_max = max(tmax)
bysort cod_comuna week: egen tmin_max = max(tmin)
bysort cod_comuna week: egen tmax_max_min = max(tmin) if tmax_max == tmax
bysort cod_comuna week: egen tmin_max_max = max(tmax) if tmin_max == tmin
collapse (max) tmax_max tmin_max tmax_max_min tmin_max_max, by(cod_comuna week)
rename week date
save "$usedata/tmax_interact.dta", replace


import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
gen date = daily(fecha_emision, "DMY")
format date %td
gen year = year(date)
bysort rut_prof_encriptado: gen obs_id_year = _N
preserve
collapse (mean) obs_id_year, by(rut_prof_encriptado)
egen rank_prof = rank(obs_id_year)
egen cutoff = xtile(rank_prof), nq(100)
gen top1pct = rank_prof >= cutoff
keep rut_prof_encriptado cutoff
tempfile top1
save `top1'
restore
merge n:1 rut_prof_encriptado using `top1', nogenerate
gen ment = res_cod_capitulo_cie10 == "F00-F99"
gen musc = res_cod_capitulo_cie10 == "M00-M99"
gen resp = res_cod_capitulo_cie10 == "J00-J99"
gen otro = ment != 1 & musc != 1 & resp != 1
bysort rut_trab_encriptado rut_prof_encriptado: gen n = _n
replace n = n == 1
gen clust = dias_otorgados == 7 | dias_otorgados == 11 | dias_otorgados == 14 | dias_otorgados == 21 | dias_otorgados == 30
collapse (mean) ment musc resp otro clust n, by(cutoff)
sort cutoff

* Create missing cutoff values
tsset cutoff
tsfill, full
save "$usedata/doctpct.dta", replace

twoway bar ment cutoff, ///
    barwidth(.8) ///
    xlabel(0(5)100) ytitle("% of mental health SL") xtitle("Doctors by percentile")

graph bar ment ,over(cutoff) ytitle("% of mental health SL")
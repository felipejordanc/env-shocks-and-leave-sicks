*********************************************
* Purpose: Sick leave database
*
* Date: 05/08/2025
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
*       1. Climate raw database                *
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


************************************************
*      2. Climate monthly database             *
************************************************
set maxvar 32000
use "$usedata/climate_tmax.dta", clear
rename date date_td
gen date = mofd(date_td)
format date %tm
collapse (max) value, by(cod_comuna date)
replace value = round(value)
save "$usedata/tmax_reg.dta", replace

************************************************
*      3. Climate daily database             *
************************************************

use "$usedata/climate_tmax.dta", clear
rename value tmax
merge 1:1 cod_comuna date using "$usedata/climate_tmin.dta"
rename value tmin
collapse (max) tmax (min) tmin, by(cod_comuna date)
replace tmax = round(tmax)
replace tmin = round(tmin)

save "$usedata/tmax_w.dta", replace
************************************************
*      4. Climate bin database             *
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

use "$usedata/sample_id.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
compress
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
merge n:1 cod_comuna date using "$usedata/tmax_w.dta", keep(1 3) nogenerate
gen week = wofd(date)
format week %tw
compress
preserve
gen tmin_dum_0 = tmin <0
gen tmin_dum_20 = tmin >19 & tmin != .
gen tmin_mean = tmin
forvalues i=0/9{
	gen tmin_dum_`=`i'*2'_`=`i'*2+1' = 0
	replace tmin_dum_`=`i'*2'_`=`i'*2+1' = 1 if tmin == `i'*2 | tmin == `i'*2 + 1
}
gen suma = 1
compress
collapse (sum) tmin_dum* suma (min) tmin (mean) tmin_mean, by(benef_enciptado week)
forvalues i=0/9{
	replace tmin_dum_`=`i'*2'_`=`i'*2+1' = tmin_dum_`=`i'*2'_`=`i'*2+1'/suma 
}
drop tmin_dum_8_9

replace tmin_dum_0 = tmin_dum_0/ suma
replace tmin_dum_20 = tmin_dum_20/suma
drop suma
compress
rename week date
save "$usedata/tmin_dum.dta", replace
restore
preserve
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
collapse (sum) tmax_dum* suma (max) tmax monday_tmax-sunday_tmax (mean) tmax_mean, by(benef_enciptado week)
forvalues i=5/16{
	replace tmax_dum_`=`i'*2'_`=`i'*2+1' = tmax_dum_`=`i'*2'_`=`i'*2+1'/suma
}
drop tmax_dum_20_21
replace tmax_dum_9 = tmax_dum_9/ suma
replace tmax_dum_34 = tmax_dum_34/suma
compress
rename week date
save "$usedata/tmax_dum.dta", replace
restore

xtset benef_enciptado date
bys cod_comuna: egen p90_tmax = pctile(tmax), p(90)
bys cod_comuna: egen p95_tmax = pctile(tmax), p(95)
bys cod_comuna: egen p97_tmax = pctile(tmax), p(97)
bys cod_comuna: egen p99_tmax = pctile(tmax), p(99)

bys benef_enciptado (date): gen heatwave_3d_90 = tmax >= p90_tmax & L.tmax >= p90_tmax & L2.tmax >= p90_tmax
bys benef_enciptado (date): gen heatwave_2d_90 = tmax >= p90_tmax & L.tmax >= p90_tmax 
bys benef_enciptado (date): gen heatwave_3d_95 = tmax >= p95_tmax & L.tmax >= p95_tmax & L2.tmax >= p95_tmax
bys benef_enciptado (date): gen heatwave_2d_95 = tmax >= p95_tmax & L.tmax >= p95_tmax 
bys benef_enciptado (date): gen heatwave_3d_97 = tmax >= p97_tmax & L.tmax >= p97_tmax & L2.tmax >= p97_tmax
bys benef_enciptado (date): gen heatwave_2d_97 = tmax >= p97_tmax & L.tmax >= p97_tmax 
bys benef_enciptado (date): gen heatwave_3d_99 = tmax >= p99_tmax & L.tmax >= p99_tmax & L2.tmax >= p99_tmax
bys benef_enciptado (date): gen heatwave_2d_99 = tmax >= p99_tmax & L.tmax >= p99_tmax 
drop p9*
compress
collapse  (max) heatwave* , by(benef_enciptado week)
rename week date
save "$usedata/tmax_heatwave.dta", replace



use "$usedata/reg_w.dta", clear

drop if year == 2020 | year == 2021
xtset benef_enciptado date
merge n:1 benef_enciptado date using "$usedata/tmax_heatwave.dta", keep(1 3) nogenerate

estimates clear
eststo model0p: reghdfe y_dum heatwave_2d_90, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum heatwave_3d_90, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum heatwave_2d_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum heatwave_3d_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum heatwave_2d_97, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum heatwave_3d_97, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_dum heatwave_2d_99, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_dum heatwave_3d_99, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick_heatwave.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("2D - 32C" "3D - 32C" "2D - 35C" "3D - 35C" "2D - 90%" "3D - 90%" "2D - 95%" "3D - 95%") nonotes









gen tmax_dum_9 = tmax <10
gen tmax_dum_34 = tmax >33 & tmax != .
gen tmax_mean = tmax

forvalues i=5/16{
	gen tmax_dum_`=`i'*2'_`=`i'*2+1' = 0
	replace tmax_dum_`=`i'*2'_`=`i'*2+1' = 1 if tmax == `i'*2 | tmax == `i'*2 + 1
}
gen suma = 1
compress
collapse (sum) tmax_dum* suma (max) tmax (mean) tmax_mean, by(benef_enciptado week)




gen year = year(dofw(week))
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
merge n:1 cod_comuna using "$usedata/3rds_graph_com.dta", nogenerate
gen tmax_dum_20_21=0
forvalues i=5/16{
	replace tmax_dum_`=`i'*2'_`=`i'*2+1' = tmax_dum_`=`i'*2'_`=`i'*2+1'*suma
}
drop tmax_dum_20_21
replace tmax_dum_9 = tmax_dum_9* suma
replace tmax_dum_34 = tmax_dum_34*suma
gen suma2 = 1
compress
collapse (sum) tmax_dum* suma2 ,by(tmax_3rd)
forvalues i=5/16{
	format tmax_dum_`=`i'*2'_`=`i'*2+1' %12.0f
}


merge n:1 cod_comuna using "$usedata/3rds_graph_com.dta", nogenerate
gen tmin_dum_0 = tmin <0
gen tmin_dum_20 = tmin >19 & tmin != .
gen tmin_mean = tmin
forvalues i=0/9{
	gen tmin_dum_`=`i'*2'_`=`i'*2+1' = 0
	replace tmin_dum_`=`i'*2'_`=`i'*2+1' = 1 if tmin == `i'*2 | tmin == `i'*2 + 1
}
gen suma = 1
compress
collapse (sum) tmin_dum* suma , by(tmax_3rd)


forvalues i=0/9{
	format tmin_dum_`=`i'*2'_`=`i'*2+1' %12.0f
}



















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

use "$usedata/benef_temp.dta", clear
foreach n in 1 2 3{
	preserve
	keep if comtype == `n'
	cross using `dates'
	sort benef_enciptado date
	compress
	gen year = year(date)
	merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
	merge n:1 cod_comuna date using "$usedata/tmax_w.dta", keep(1 3) nogenerate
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
	compress
	collapse (sum) tmax_dum* suma (max) tmax (mean) tmax_mean, by(benef_enciptado week)
	forvalues i=5/16{
		replace tmax_dum_`=`i'*2'_`=`i'*2+1' = tmax_dum_`=`i'*2'_`=`i'*2+1'/suma
	}
	drop tmax_dum_20_21
	replace tmax_dum_9 = tmax_dum_9/ suma
	replace tmax_dum_34 = tmax_dum_34/suma
	compress
	rename week date
	tempfile b_`n'
	save `b_`n''
	restore
}

use `b_1'
append using `b_2'
append using `b_3'
drop suma 
save "$usedata/tmax_dum2.dta", replace



************************************************
*      2. Climate monthly database             *
************************************************
import delimited "$rawdata/Heat_temp/ERA5_tot.csv", clear varnames(1)
replace value = value -273.15
replace band = band-3
drop if band <1
gen double datetime = dhms(daily("01jan2018","DMY"), 0, 0, 0) + (band - 1)*3600000
format datetime %tc
gen date = dofc(datetime)
format date %td
gen hour  = hh(datetime)
gen tmax = value
gen tmean = value
gen tre24 =1 if value >=24
gen tre26 =1 if value >= 26
gen tre28 =1 if value >= 28
gen tre30 =1 if value >= 30
gen tre32 =1 if value >= 32
gen work_tmean = value if hour >= 8 & hour <= 18
gen nonwork_tmean = value if work_tmean == .
collapse (sum) tre* (mean) tmean work_tmean nonwork_tmean (max) tmax, by(comuna date)
rename comuna cod_comuna
rename tmax tmax_hour
merge 1:1 cod_comuna date using "$usedata/tmax_w.dta", keepusing(tmax)
gen delta = tmax - tmax_hour
save "$usedata/tmax_hour.dta", replace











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

use "$usedata/sample_id.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
compress
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
merge n:1 cod_comuna date using "$usedata/tmax_hour.dta", keep(1 3) nogenerate
gen week = wofd(date)
format week %tw
compress
preserve

gen suma = 1
compress
collapse (sum) tre* (mean) tmean work_tmean nonwork_tmean (max) tmax, by(benef_enciptado week)

rename week date
save "$usedata/tmax_dumhour.dta", replace


************************************************
*      4. daily rolling            *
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

use "$usedata/sample_id.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
compress
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
merge n:1 cod_comuna date using "$usedata/tmax_w.dta", keep(1 3) nogenerate
compress
gen cutoff_30 = tmax - 30
replace cutoff_30 = 0 if cutoff_30 <0
gen cutoff_28 = tmax - 28
replace cutoff_28 = 0 if cutoff_28 <0
bysort benef_enciptado (date): gen lag_30 = cutoff_30 + cutoff_30[_n-1] + cutoff_30[_n-2]+ cutoff_30[_n-3]+ cutoff_30[_n-4]+ cutoff_30[_n-5]+ cutoff_30[_n-6]
bysort benef_enciptado (date): gen lead_30 = cutoff_30 + cutoff_30[_n+1] + cutoff_30[_n+2]+ cutoff_30[_n+3]+ cutoff_30[_n+4]+ cutoff_30[_n+5]+ cutoff_30[_n+6]
bysort benef_enciptado (date): gen lag_28 = cutoff_28 + cutoff_28[_n-1] + cutoff_28[_n-2]+ cutoff_28[_n-3]+ cutoff_28[_n-4]+ cutoff_28[_n-5]+ cutoff_28[_n-6]
bysort benef_enciptado (date): gen lead_28 = cutoff_28 + cutoff_28[_n+1] + cutoff_28[_n+2]+ cutoff_28[_n+3]+ cutoff_28[_n+4]+ cutoff_28[_n+5]+ cutoff_28[_n+6]
drop id_all year cod_comuna cutoff*
compress
save "$usedata/tmax_cutoff.dta", replace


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
collapse (mean) top1pct, by(benef_enciptado)
replace top1pct = top1pct >= 0.5
sample 130000, count by(top1pct)
save "$usedata/sample_cd.dta", replace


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

use "$usedata/sample_id.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
compress
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
use "$usedata/tmax_w.dta", clear
gen week = wofd(date)
format week %tw
compress
preserve
gen tmin_dum_0 = tmin <0
gen tmin_dum_20 = tmin >19 & tmin != .
gen tmin_mean = tmin
forvalues i=0/9{
	gen tmin_dum_`=`i'*2'_`=`i'*2+1' = 0
	replace tmin_dum_`=`i'*2'_`=`i'*2+1' = 1 if tmin == `i'*2 | tmin == `i'*2 + 1
}
gen suma = 1
compress
collapse (sum) tmin_dum* suma (min) tmin (mean) tmin_mean, by(benef_enciptado week)
forvalues i=0/9{
	replace tmin_dum_`=`i'*2'_`=`i'*2+1' = tmin_dum_`=`i'*2'_`=`i'*2+1'/suma 
}
drop tmin_dum_8_9

replace tmin_dum_0 = tmin_dum_0/ suma
replace tmin_dum_20 = tmin_dum_20/suma
drop suma
compress
rename week date
save "$usedata/tmin_dum.dta", replace
restore
preserve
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

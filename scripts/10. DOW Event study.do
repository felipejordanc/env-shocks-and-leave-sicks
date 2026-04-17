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
use "$usedata/reg_w.dta", clear

drop if year == 2020 | year == 2021
xtset benef_enciptado date
merge n:1 benef_enciptado date using "$usedata/tmax_dum.dta", keep(1 3) nogenerate keepusing(tmax tmax_mean)
merge n:1 benef_enciptado date using "$usedata/tmin_dum.dta", keep(1 3) nogenerate keepusing(tmin tmin_mean)
merge n:1 benef_enciptado date using "$usedata/sick_day.dta", keep(1 3) nogenerate 

foreach v of varlist monday-sunday {
	replace `v' = 0 if `v' == .
	replace `v' = . if y_dum == .
    replace `v' = `v'*100
}
egen weekday = rowtotal(monday-friday)
replace weekday = 100 if weekday > 100 & weekday <501
egen weekend = rowtotal(saturday sunday)
replace weekend = 100 if weekend > 100 & weekend <501
replace weekday = . if y_dum == .
replace weekend = . if y_dum == .

estimates clear

eststo model0p: reghdfe monday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe tuesday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe wednesday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe thursday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe friday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe saturday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe sunday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe weekday tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model8p: reghdfe weekend tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_day.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Monday" "Tuesday" "Wednesday" "Thursday"  "Friday" "Saturday"  "Sunday"  "Weekday"  "Weekend") nonotes
estimates clear
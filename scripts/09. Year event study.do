*********************************************
* Purpose: lag event study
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

merge n:1 benef_enciptado date using "$usedata/tmax_dum.dta", keep(1 3) nogenerate keepusing(tmax tmax_mean)
merge n:1 benef_enciptado date using "$usedata/tmin_dum.dta", keep(1 3) nogenerate keepusing(tmin tmin_mean)
xtset benef_enciptado date


estimates clear
eststo model0p: reghdfe y_dum tmax if year == 2018, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax if year == 2019, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax if year == 2020, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax if year == 2021, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tmax if year == 2022, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum tmax if year == 2023, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_dum tmax if year == 2024, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_year.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("2018" "2019" "2020" "2021" "2022" "2023" "2024") nonotes

gen datemonth = month(dofw(date))
gen summer = inlist(datemonth, 12, 1, 2)
gen autumn = inlist(datemonth, 3, 4, 5)
gen winter = inlist(datemonth, 6, 7, 8)
gen spring = inlist(datemonth, 9, 10, 11)
gen spring_summer = inlist(datemonth, 9, 10, 11, 12, 1, 2)
gen autumn_winter = inlist(datemonth, 3, 4, 5, 6, 7, 8)
estimates clear
eststo model0p: reghdfe y_dum tmax if summer == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax if autumn == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax if winter == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax if spring == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tmax if spring_summer == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum tmax if autumn_winter == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_season.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Summer" "Autumn" "Winter" "Spring" "Spring-Summer" "Autumn-Winter") nonotes
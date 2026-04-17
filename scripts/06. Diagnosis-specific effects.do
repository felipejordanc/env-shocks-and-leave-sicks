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
merge n:1 benef_enciptado date using "$usedata/sick_cat.dta", keep(1 3) nogenerate 

foreach v of varlist resp-dig {
	replace `v' = 0 if `v' == .
	replace `v' = . if y_dum == .
    replace `v' = `v'*100
}

estimates clear

eststo model0p: reghdfe resp tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe card tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe infec tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe musc tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe ment tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe ren tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe dig tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_cat.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Respiratory" "Cardiovascular" "Infections" "Musculoskeletal"  "Mental health" "Renal" "Dogestive" ) nonotes
estimates clear

eststo model0p: reghdfe resp tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe card tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe infec tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe musc tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe ment tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe ren tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe dig tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_cat_mean.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Respiratory" "Cardiovascular" "Infections" "Musculoskeletal"  "Mental health" "Renal" "Dogestive" ) nonotes

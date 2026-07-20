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

use "$usedata/reg_cd.dta", clear

merge n:1 cod_comuna date using "$usedata/tmax_com.dta", keep(1 3) nogenerate
merge n:1 benef_enciptado date using "$usedata/tmin_dum.dta", keep(1 3) nogenerate keepusing(tmin tmin_mean)
merge n:1 benef_enciptado date using "$usedata/sick_cat_cd.dta", keep(1 3) nogenerate 
compress
foreach v of varlist resp-inj {
	replace `v' = 0 if `v' == .
	replace `v' = . if y_dum == .
    replace `v' = `v'*100
}
drop if year == 2020 | year == 2021
xtset benef_enciptado date


estimates clear
eststo model0p: reghdfe y_dum tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick_cd.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("2018" "2019" "2020" "2021" "2022" "2023" "2024") nonotes
estimates clear

eststo model0p: reghdfe resp tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe card tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe musc tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe ment tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe ren tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe inj tmax_dum* if top1pct == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_cat_nocd.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Respiratory" "Cardiovascular" "Musculoskeletal" "Mental health" "Renal" "Injury" ) nonotes

eststo cdmodel0p: reghdfe resp tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo cdmodel1p: reghdfe card tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo cdmodel2p: reghdfe musc tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo cdmodel3p: reghdfe ment tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo cdmodel4p: reghdfe ren tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo cdmodel5p: reghdfe inj tmax_dum* if top1pct == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab cdmodel* using "${tables}/y_sick_cat_cd.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Respiratory" "Cardiovascular" "Musculoskeletal" "Mental health" "Renal" "Injury" ) nonotes

esttab model0p cdmodel0p model2p cdmodel2p model3p cdmodel3p using "${tables}/y_sick_cat_cdall.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("No Cheating - Respiratory" "Cheating - Respiratory" "No Cheating - Musculoskeletal" "Cheating - Musculoskeletal" "No Cheating - Mental health" "Cheating - Mental health") nonotes
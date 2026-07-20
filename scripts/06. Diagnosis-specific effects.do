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
merge n:1 benef_enciptado date using "$usedata/tmax_dum.dta", keep(1 3) nogenerate 
merge n:1 benef_enciptado date using "$usedata/sick_cat.dta", keep(1 3) nogenerate 

foreach v of varlist resp-inj {
	replace `v' = 0 if `v' == .
	replace `v' = . if y_dum == .
    replace `v' = `v'*100
}
egen dup = rowtotal( tmax_dum_32_33 tmax_dum_34)
drop tmax_dum_32_33 tmax_dum_34
rename dup tmax_dum_32_33
egen dup = rowtotal( tmax_dum_10_11 tmax_dum_9)
drop tmax_dum_10_11 tmax_dum_9
rename dup tmax_dum_10_11
estimates clear

eststo model0p: reghdfe resp tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe card tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe musc tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe ment tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe ren tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe inj tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_cat.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Respiratory" "Cardiovascular" "Musculoskeletal"  "Mental health" "Renal" "Injury" ) nonotes
estimates clear

eststo model0p: reghdfe resp tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe card tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe musc tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe ment tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe ren tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe inj tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_cat_dum.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) keep(tmax_dum*) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Respiratory" "Cardiovascular" "Musculoskeletal"  "Mental health" "Renal" "Injury") nonotes

gen days_11 = y_dum
gen days_7 = y_dum
gen days_15 = y_dum
gen days_21 = y_dum
gen days_30 = y_dum
replace days_11 = 0 if y_dum == 100 & dias_otorgados == 1
replace days_7 = 0 if y_dum == 100 & dias_otorgados == 7
replace days_15 = 0 if y_dum == 100 & dias_otorgados == 15
replace days_21 = 0 if y_dum == 100 & dias_otorgados == 21
replace days_30 = 0 if y_dum == 100 & dias_otorgados == 30

eststo model0p: reghdfe days_7 tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe days_11 tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe days_15 tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe days_21 tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe days_30 tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_cat_days.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("7" "11" "15" "21" "30" ) nonotes
estimates clear

eststo model0p: reghdfe days_7 tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe days_11 tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe days_15 tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe days_21 tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe days_30 tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_cat_dum_days.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) keep(tmax_dum*) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("7" "11" "15" "21" "30" ) nonotes




preserve
estimates clear
foreach v of varlist y_dum y_spn y_re y_ant {
	replace `v' = 0 if top1pct == 1
}
eststo model0p: reghdfe y_dum tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_spn tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_re tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_ant tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_notop1.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) keep(tmax_dum*) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Reactive" "Anticipated" ) nonotes
restore
estimates clear
foreach v of varlist y_dum y_spn y_re y_ant {
	replace `v' = 0 if top1pct == 0
}
eststo model0p: reghdfe y_dum tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_spn tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_re tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_ant tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_top1.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) keep(tmax_dum*) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Reactive" "Anticipated" ) nonotes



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
merge n:1 benef_enciptado date using "$usedata/tmin_dum.dta", keep(1 3) nogenerate keepusing(tmin tmin_mean)
merge n:1 benef_enciptado year using "$usedata/Population.dta", keep(1 3) nogenerate  keepusing(edad_tramo sex)


estimates clear
eststo model0p: reghdfe y_dum tmax if edad_tramo == "20 a 29 años" | edad_tramo == "30 a 39 años", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax if edad_tramo == "40 a 49 años" | edad_tramo == "50 a 59 años" , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax if edad_tramo == "20 a 29 años" | edad_tramo == "30 a 39 años" | edad_tramo == "40 a 49 años" | edad_tramo == "50 a 59 años" , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax if edad_tramo == "60 a 69 años" | edad_tramo == "70 a 79 años" | edad_tramo == "80 a más años", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tmin if edad_tramo == "20 a 29 años" | edad_tramo == "30 a 39 años", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum tmin if edad_tramo == "40 a 49 años" | edad_tramo == "50 a 59 años" , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_dum tmin if edad_tramo == "20 a 29 años" | edad_tramo == "30 a 39 años" | edad_tramo == "40 a 49 años" | edad_tramo == "50 a 59 años" , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_dum tmin if edad_tramo == "60 a 69 años" | edad_tramo == "70 a 79 años" | edad_tramo == "80 a más años", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick_age.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("20-40" "40-60" "20-60" "60+" "20-40" "40-60" "20-60" "60+") nonotes
estimates clear

eststo model0p: reghdfe y_dum tmax_dum* if edad_tramo == "20 a 29 años", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax_dum* if edad_tramo == "30 a 39 años" , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax_dum* if edad_tramo == "40 a 49 años" | edad_tramo == "50 a 59 años" , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax_dum* if edad_tramo == "60 a 69 años" | edad_tramo == "70 a 79 años" | edad_tramo == "80 a más años", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick_age_dum.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  keep(tmax_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("20-30" "30-40" "40-60" "60+" ) nonotes
estimates clear

eststo model0p: reghdfe y_dum tmax if sex == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax if sex == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmin if sex == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmin if sex == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_spn tmax if sex == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_spn tmax if sex == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_spn tmin if sex == 0, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_spn tmin if sex == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)


esttab model* using "${tables}/y_sick_gen.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("20-40" "40-60" "20-60" "60+" "20-40" "40-60" "20-60" "60+") nonotes
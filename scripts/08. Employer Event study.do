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
merge n:1 benef_enciptado date using "$usedata/tmax_dum.dta", keep(1 3) nogenerate
merge n:1 benef_enciptado date using "$usedata/tmin_dum.dta", keep(1 3) nogenerate keepusing(tmin tmin_mean)
rename date week
gen date = mofd(dofw(week))
format date %tm
merge n:1 benef_enciptado date using "$usedata/Employer.dta", keep(1 3) nogenerate  keepusing(monto_renta_imponible_pesos actividad_economica)
drop date
rename week date
bysort benef_enciptado: egen mean_income = mean(monto_renta_imponible_pesos)
xtile income_q = mean_income, nq(5)
merge n:1 actividad_economica using "C:\Users\black\Downloads\cod_emp_act_refined.dta", nogenerate

xtset benef_enciptado date

estimates clear
eststo model0p: reghdfe y_dum tmax_dum* if income_q == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax_dum* if income_q == 2, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax_dum* if income_q == 3, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax_dum* if income_q == 4, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tmax_dum* if income_q == 5, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_quint_dum.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(tmax_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Q1" "Q2" "Q3" "Q4" "Q5") nonotes

estimates clear
eststo model0p: reghdfe y_dum tmax if indoor_outdoor == "indoor", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax if indoor_outdoor == "outdoor", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmin if indoor_outdoor == "indoor", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmin if indoor_outdoor == "outdoor", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick_inout.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Indoor" "Outdoor" "Indoor" "Outdoor") nonotes

estimates clear
eststo model0p: reghdfe y_dum tmax if general_category_en == "agriculture", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax if general_category_en == "construction", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax if general_category_en == "financial_services", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax if general_category_en == "health", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tmax if general_category_en == "manufacturing", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum tmax if general_category_en == "mining", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_dum tmax if general_category_en == "retail", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_dum tmax if general_category_en == "transport", absorb(date cod_comuna reg_month) vce(cluster cod_comuna)






esttab model* using "${tables}/y_sick_industry.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("agriculture" "construction" "financial_services" "health" "manufacturing" "mining" "retail" "transport") nonotes
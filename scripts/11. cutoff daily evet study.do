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
use "$usedata/reg_d.dta", clear

drop if year == 2020 | year == 2021
xtset benef_enciptado date
merge n:1 benef_enciptado date using "$usedata/tmax_cutoff.dta", keep(1 3) nogenerate
merge n:1 cod_comuna year using "$usedata/tmax_pct.dta", keep(1 3) nogenerate
gen cutoff_95 = tmax - p95_tmax
replace cutoff_95 = 0 if cutoff_95 <0
bysort benef_enciptado (date): gen lag_95 = cutoff_95 + cutoff_95[_n-1] + cutoff_95[_n-2]+ cutoff_95[_n-3]+ cutoff_95[_n-4]+ cutoff_95[_n-5]+ cutoff_95[_n-6]
bysort benef_enciptado (date): gen lead_95 = cutoff_95 + cutoff_95[_n+1] + cutoff_95[_n+2]+ cutoff_95[_n+3]+ cutoff_95[_n+4]+ cutoff_95[_n+5]+ cutoff_95[_n+6]
bys cod_comuna: egen p95_tmax_com = pctile(tmax), p(95)
bys benef_enciptado (date): gen heatwave_3d_95_com = tmax >= p95_tmax_com & L.tmax >= p95_tmax_com & L2.tmax >= p95_tmax_com
bys benef_enciptado (date): gen heatwave_3d_95 = tmax >= p95_tmax & L.tmax >= p95_tmax & L2.tmax >= p95_tmax
compress
gen heatwave_3d_95_lag = heatwave_3d_95 == 1 | L.heatwave_3d_95 == 1 | L2.heatwave_3d_95 == 1 | L3.heatwave_3d_95 == 1 | L4.heatwave_3d_95 == 1 | L5.heatwave_3d_95 == 1 | L6.heatwave_3d_95 == 1
gen heatwave_3d_95_com_lag = heatwave_3d_95_com == 1 | L.heatwave_3d_95_com == 1 | L2.heatwave_3d_95_com == 1 | L3.heatwave_3d_95_com == 1 | L4.heatwave_3d_95_com == 1 | L5.heatwave_3d_95_com == 1 | L6.heatwave_3d_95_com == 1
gen heatwave_3d_95_cum = heatwave_3d_95   + L.heatwave_3d_95   + L2.heatwave_3d_95   + L3.heatwave_3d_95   + L4.heatwave_3d_95   + L5.heatwave_3d_95   + L6.heatwave_3d_95  
gen heatwave_3d_95_com_cum = heatwave_3d_95_com   + L.heatwave_3d_95_com   + L2.heatwave_3d_95_com   + L3.heatwave_3d_95_com   + L4.heatwave_3d_95_com   + L5.heatwave_3d_95_com   + L6.heatwave_3d_95_com  
estimates clear

eststo model0p: reghdfe y_dum lag_28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum lead_28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_re lag_28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_re lead_28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_ant lag_28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_ant lead_28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_28cut.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes
estimates clear
eststo model0p: reghdfe y_dum lag_30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum lead_30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_re lag_30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_re lead_30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_ant lag_30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_ant lead_30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_30cut.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes

eststo model0p: reghdfe y_dum lag_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum lead_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_re lag_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_re lead_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_ant lag_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_ant lead_95, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_95cut.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Reactive" "Reactive") nonotes


estimates clear

eststo model0p: reghdfe y_dum lag_28, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum lead_28, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum lag_30, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum lead_30, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum lag_95, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum lead_95, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_28cut_ind.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("28" "28" "30" "30" "95" "95") nonotes

eststo model0p: reghdfe y_dum heatwave_3d_95_com, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum heatwave_3d_95_com_lag, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum heatwave_3d_95_com_cum, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)


esttab model* using "${tables}/y_sick_heat.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes
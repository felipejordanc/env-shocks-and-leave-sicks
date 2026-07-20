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
*       1. Regressions                 *
************************************************

clear all
set obs 1
gen start = ym(2018, 1)
gen end   = ym(2024,12)
format start %tm
format end   %tm
expand end - start + 1
replace start = start[1] + _n - 1
rename start date
drop end
format date %tm
tempfile dates
save `dates'

use "$usedata/benef_sample1.dta", clear
cross using `dates'
sort benef_enciptado date
merge 1:1 benef_enciptado date using "$usedata/Employer.dta", keepusing(codigo_empleador) nogenerate
replace codigo_empleador = codigo_empleador !=.
gen year = year(dofm(date))
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
merge n:1 cod_comuna date using "$usedata/tmax_reg.dta", keep(1 3) nogenerate
gen dum_9 = value <10
gen dum_38 = value >37

forvalues i=5/18{
	gen dum_`=`i'*2'_`=`i'*2+1' = 0
	replace dum_`=`i'*2'_`=`i'*2+1' = 1 if value == `i'*2 | value == `i'*2 + 1
}
drop dum_20_21
forvalues i=1/3{
	gen y_`i' = 0
	bysort benef_enciptado (date): replace y_`i' = 1 if codigo_empleador[_n+`i'] == 1
}
gen month = month(dofm(date))
gen reg = floor(cod_comuna/1000)
gen reg_month= month*100 + reg
save "$usedata/reg.dta", replace
use "$usedata/reg.dta", clear
xtset benef_enciptado date
forvalues i=1/3{
	replace y_`i' = 100 if y_`i' == 1
}

estimates clear
compress
eststo model1: reghdfe y_1 dum* if codigo_empleador == 1, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model2: reghdfe y_2 dum* if codigo_empleador == 1, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
eststo model3: reghdfe y_3 dum* if codigo_empleador == 1, absorb(date cod_comuna reg_month benef_enciptado) vce(cluster cod_comuna)
esttab model1 model2 model3 using "${tables}/y_tot_ cond.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("t+1" "t+2" "t+3") nonotes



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
merge 1:1 benef_enciptado date using "$usedata/Sick.dta", keepusing(cod_tipo_licencia dias_otorgados delta reactive resp) nogenerate keep(1 3)
replace cod_tipo_licencia = cod_tipo_licencia !=.
save "$usedata/temp.dta", replace
use "$usedata/temp.dta", clear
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
use "$usedata/reg_w.dta", clear

drop if year == 2020 | year == 2021
xtset benef_enciptado date
merge n:1 benef_enciptado date using "$usedata/tmax_dumhour.dta", keep(1 3) nogenerate

estimates clear
eststo model0p: reghdfe y_dum tre24, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tre26, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tre28, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tre30, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum tre32, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_dum work_tmean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_dum nonwork_tmean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model8p: reghdfe y_dum tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model9p: reghdfe y_dum tmean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick_wwwww.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Dummy" "Dummy" "Dummy" "Dummy" "Dummy" "Dummy" "Dummy" ) nonotes

foreach m in work_tmean nonwork_tmean{
	egen `m'_m = mean(`m')
	replace `m' = `m' - `m'_m
	drop `m'_m
}
eststo model2p: reghdfe y_dum c.work_tmean##c.nonwork_tmean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)


esttab model2p using "${tables}/y_sick_w_v_intwww.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes








estimates clear
eststo model0p: reghdfe y_dum tmin_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_spn tmin_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_re tmin_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_ant tmin_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
esttab model* using "${tables}/y_sick_w_min.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(tmin_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Reactive" "Anticipated") nonotes
estimates clear
eststo model2p: reghdfe y_dum c.tmax##c.tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_spn tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_spn tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_re tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_re tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model8p: reghdfe y_ant tmax, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model9p: reghdfe y_ant tmax_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
esttab model* using "${tables}/y_sick_w_v.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes

eststo model2p: reghdfe y_dum tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_spn tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_spn tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_re tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe y_re tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model8p: reghdfe y_ant tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model9p: reghdfe y_ant tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
esttab model* using "${tables}/y_sick_w_v_min.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes
preserve
foreach m in tmax tmin tmax_mean tmin_mean{
	egen `m'_m = mean(`m')
	replace `m' = `m' - `m'_m
	drop `m'_m
}
eststo model2p: reghdfe y_dum c.tmax##c.tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_spn c.tmax##c.tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_re c.tmax##c.tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_ant c.tmax##c.tmin, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)

esttab model* using "${tables}/y_sick_w_v_int.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes

eststo model2p: reghdfe y_dum c.tmax_mean##c.tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_spn c.tmax_mean##c.tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_re c.tmax_mean##c.tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_ant c.tmax_mean##c.tmin_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)

esttab model* using "${tables}/y_sick_w_v_min_int.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Reactive" "Reactive" "Anticipated" "Anticipated") nonotes

restore
estimates clear
merge n:1 cod_comuna using "$usedata/3rds_graph_com.dta", nogenerate
preserve
egen tmax_dum_10 = rowtotal(tmax_dum_10_11 tmax_dum_9)
egen tmax_dum_30 = rowtotal(tmax_dum_30_31 tmax_dum_32_33 tmax_dum_34)
drop tmax_dum_30_31 tmax_dum_32_33 tmax_dum_34 tmax_dum_10_11 tmax_dum_9
eststo model1p: reghdfe y_dum tmax_dum* if tmax_3rd == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



eststo model2p: reghdfe y_dum tmax_dum* if tmax_3rd == 2, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)



eststo model3p: reghdfe y_dum tmax_dum* if tmax_3rd == 3, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
esttab model* using "${tables}/income_tmax_3.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(tmax_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Low Income_Cold") nonotes
restore

estimates clear

local p = 1
forvalues i = 1/3{
	forvalues q=1/3{
		eststo model`p'p: reghdfe y_dum tmax_dum* if com_inc_3rd == `i' & tmax_3rd == `q', absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
		local ++p
	}
}
esttab model* using "${tables}/income_tmax_graph2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(tmax_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Low Income_Cold" "Low Income_Temperate" "Low Income_Hot" "Middle Income_Cold" "Middle Income_Temperate" "Middle Income_Hot" "High Income_Cold" "High Income_Temperate" "High Income_Hot") nonotes



drop tmax_dum* tmin_dum*





************************************
*              Pollution           *
************************************

merge n:1 benef_enciptado date using "$usedata/pollution_merge2.dta", keep(1 3) keepusing(medianMP10 medianMP25 meanMP10 meanMP25 maxMP10 maxMP25 MP10ex_max MP25ex_max meanMP10_max meanMP25_max maxMP10_mean maxMP25_mean) nogenerate
estimates clear
gen daily = dofw(date)
format daily %td
gen ym = mofd(daily)
format ym %tm
eststo model0p: reghdfe  y_dum  medianMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe  y_dum medianMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


eststo model3p: reghdfe  y_spn medianMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe  y_spn medianMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)

eststo model6p: reghdfe  y_resp medianMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe  y_resp medianMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


esttab model* using "${tables}/y_sick0_pol_tot_median_tmax2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps  b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy"  "Spain" "Spain" "Respiratory" "Respiratory" ) nonotes
estimates clear

eststo model0p: reghdfe  y_dum meanMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe  y_dum meanMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model2p: reghdfe  y_dum maxMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe  y_dum maxMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model4p: reghdfe  y_spn meanMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe  y_spn meanMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model6p: reghdfe  y_spn maxMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe  y_spn maxMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)

eststo model8p: reghdfe  y_resp meanMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model9p: reghdfe  y_resp meanMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model10p: reghdfe  y_resp maxMP10 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model11p: reghdfe  y_resp maxMP25 tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick0_pol_tot_tmax2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Dummy" "Dummy"  "Spain" "Spain" "Spain" "Spain" "Respiratory" "Respiratory" "Respiratory" "Respiratory") nonotes
estimates clear

eststo model0p: reghdfe  y_dum meanMP10_max tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe  y_dum meanMP25_max tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model2p: reghdfe  y_dum maxMP10_mean tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe  y_dum maxMP25_mean tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model4p: reghdfe  y_spn meanMP10_max tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe  y_spn meanMP25_max tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model6p: reghdfe  y_spn maxMP10_mean tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe  y_spn maxMP25_mean tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)

eststo model8p: reghdfe  y_resp meanMP10_max tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model9p: reghdfe  y_resp meanMP25_max tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model10p: reghdfe  y_resp maxMP10_mean tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model11p: reghdfe  y_resp maxMP25_mean tmax_mean, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick0_pol_tot_tmax_alt2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Dummy" "Dummy"  "Spain" "Spain" "Spain" "Spain" "Respiratory" "Respiratory" "Respiratory" "Respiratory") nonotes
estimates clear

eststo model0p: reghdfe  y_dum medianMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe  y_dum medianMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe  y_dum medianMP10 medianMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


eststo model3p: reghdfe  y_spn medianMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe  y_spn medianMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe  y_spn medianMP10 medianMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)

eststo model6p: reghdfe  y_resp medianMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe  y_resp medianMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model8p: reghdfe  y_resp medianMP10 medianMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick0_pol_tot_median2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(median*) b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Dummy" "Spain" "Spain" "Spain" "Respiratory" "Respiratory" "Respiratory") nonotes
estimates clear

eststo model0p: reghdfe  y_dum meanMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe  y_dum meanMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe  y_dum meanMP10 meanMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model6p: reghdfe  y_dum maxMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model7p: reghdfe  y_dum maxMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model8p: reghdfe  y_dum maxMP10 maxMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model3p: reghdfe  y_spn meanMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe  y_spn meanMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe  y_spn meanMP10 meanMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model9p: reghdfe  y_spn maxMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model10p: reghdfe  y_spn maxMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model11p: reghdfe  y_spn maxMP10 maxMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)

eststo model12p: reghdfe  y_resp meanMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model13p: reghdfe  y_resp meanMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model14p: reghdfe  y_resp meanMP10 meanMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model15p: reghdfe  y_resp maxMP10, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model16p: reghdfe  y_resp maxMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
eststo model17p: reghdfe  y_resp maxMP10 maxMP25, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



esttab model* using "${tables}/y_sick0_pol_tot2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(max* mean*) b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Dummy" "Dummy" "Dummy" "Dummy" "Spain" "Spain" "Spain" "Spain" "Spain" "Spain" "Respiratory" "Respiratory" "Respiratory" "Respiratory" "Respiratory" "Respiratory") nonotes
estimates clear





eststo model1p: reghdfe  y_dum MP10ex_max, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


eststo model2p: reghdfe  y_spn MP10ex_max, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


eststo model3p: reghdfe  y_resp MP10ex_max, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)



eststo model5p: reghdfe  y_dum MP25ex_max, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


eststo model6p: reghdfe  y_spn MP25ex_max, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)


eststo model7p: reghdfe  y_resp MP25ex_max, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick0_pol_tot_fe2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Respiratory" "Dummy" "Spain" "Respiratory") nonotes

estimates clear
local q = 1
foreach n in medianMP10 medianMP25 meanMP10 meanMP25 maxMP10 maxMP25{
	xtile pct_id = `n', nq(10)
	forvalues i=1/10{
		gen dum_`i' = 0 if pct_id != .
		replace dum_`i' = 1 if pct_id ==`i'
	}
	drop dum_1
	eststo modelp_`q': reghdfe  y_resp dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
	drop dum_* pct_id
	local ++q
}





esttab model* using "${tables}/y_sick0_pol_tot_dum2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(dum*) b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("maxMP10" "maxMP10_mean" "maxMP25" "maxMP25_mean" "meanMP10" "meanMP10_max" "meanMP25" "meanMP25_max" "medianMP10" "medianMP25" "medianMP10_max" "medianMP25_max") nonotes 

estimates clear
local q = 1
foreach n in medianMP10 medianMP25 meanMP10 meanMP25 maxMP10 maxMP25{
	xtile pct_id = `n', nq(10)
	forvalues i=1/10{
		gen dum_`i' = 0 if pct_id != .
		replace dum_`i' = 1 if pct_id ==`i'
	}
	drop dum_1
	eststo modelp_`q': reghdfe  y_resp dum*, absorb(ym cod_comuna reg_month) vce(cluster cod_comuna)
	drop dum_* pct_id
	local ++q
}





esttab model* using "${tables}/y_sick0_pol_tot_dum_ym2.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(dum*) b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("maxMP10" "maxMP10_mean" "maxMP25" "maxMP25_mean" "meanMP10" "meanMP10_max" "meanMP25" "meanMP25_max" "medianMP10" "medianMP25" "medianMP10_max" "medianMP25_max") nonotes 



************************************
*              Pollution           *
************************************
use "$usedata/reg_w.dta", clear
drop if year == 2020 | year == 2021
gen reg = floor(cod_comuna/1000)
merge n:1 date reg using "$usedata/em_states.dta", keep(1 3) nogenerate
merge n:1 benef_enciptado date using "$usedata/tmin_dum.dta", keep(1 3) nogenerate keepusing(tmin_mean)

gen month  = month(dofw(date))
xtset benef_enciptado date

foreach v in mean_state max_state pre_emerg alert{
	estimates clear
	local i = 1
	foreach y in y_dum y_spn y_resp{
		eststo model`=`i'*2-1'p: reghdfe `y' ///
			`v' tmin_mean ///
			, absorb(benef_enciptado month year) ///
			  vce(cluster date)
			  
		eststo model`=`i'*2'p: reghdfe `y' ///
			`v' ///
			, absorb(benef_enciptado month year) ///
			  vce(cluster date)
		local ++i
	}
	esttab model* using "${tables}/y_sick0_`v'.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Respiratory" "Respiratory") nonotes
}

estimates clear
local i = 1
foreach y in y_dum y_spn y_resp{
	eststo model`=`i'*2-1'p: reghdfe `y' ///
		alert pre_emerg tmin_mean ///
		, absorb(benef_enciptado month year) ///
		  vce(cluster date)
		  
	eststo model`=`i'*2'p: reghdfe `y' ///
		alert pre_emerg ///
		, absorb(benef_enciptado month year) ///
		  vce(cluster date)
	local ++i
}
esttab model* using "${tables}/y_sick0_both.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Dummy" "Spain" "Spain" "Respiratory" "Respiratory") nonotes

xtset benef_enciptado date



forvalues k = 0/3 {
    gen alerta_l`k' = L`k'.alert
}

reghdfe y_resp ///
    alerta_l0 alerta_l1 alerta_l2 alerta_l3 ///
    , absorb(benef_enciptado month year) ///
      vce(cluster date)
lincom alerta_l0 + alerta_l1 + alerta_l2 + alerta_l3

************************************
*              Pollution           *
************************************
use "$usedata/reg_w.dta", clear
drop if year == 2020 | year == 2021
gen reg = floor(cod_comuna/1000)
merge n:1 benef_enciptado date using "$usedata/pollution_merge.dta", keep(1 3) keepusing(medianMP10 medianMP25 meanMP10 meanMP25 maxMP10 maxMP25 MP10ex_max MP25ex_max) nogenerate
merge n:1 benef_enciptado date using "$usedata/tmax_dum.dta", keep(1 3) nogenerate keepusing(tmax_mean)
gen daily = dofw(date)
format daily %td
gen ym = mofd(daily)
format ym %tm
gen biweek = round(date/2)
format biweek %tw
foreach f in date biweek ym{
	estimates clear
	eststo model1p: reghdfe y_dum ///
    meanMP10 tmax_mean ///
    , absorb(reg_month cod_comuna `f') ///
      vce(cluster cod_comuna)
		  
	eststo model2p: reghdfe y_spn ///
		meanMP10 tmax_mean ///
		, absorb(reg_month cod_comuna `f') ///
		  vce(cluster cod_comuna)
	eststo model3p: reghdfe y_resp ///
		meanMP10 tmax_mean ///
		, absorb(reg_month cod_comuna `f') ///
		  vce(cluster cod_comuna)
	esttab model* using "${tables}/y_sick_`f'.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Respiratory") nonotes
	estimates clear
	eststo model1p: reghdfe y_dum ///
    meanMP10 tmax_mean ///
    , absorb(reg_month cod_comuna `f' benef_enciptado) ///
      vce(cluster cod_comuna)
		  
	eststo model2p: reghdfe y_spn ///
		meanMP10 tmax_mean ///
		, absorb(reg_month cod_comuna `f' benef_enciptado) ///
		  vce(cluster cod_comuna)
	eststo model3p: reghdfe y_resp ///
		meanMP10 tmax_mean ///
		, absorb(reg_month cod_comuna `f' benef_enciptado) ///
		  vce(cluster cod_comuna)
	esttab model* using "${tables}/y_sick_`f'_id.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Respiratory") nonotes
}


gen logpol = log(meanMP10)
gen logsl = log(y_resp)

eststo model1p: reghdfe y_resp ///
    meanMP10 tmax_mean ///
    , absorb(reg_month cod_comuna date) ///
      vce(cluster cod_comuna)
	  
eststo model2p: reghdfe y_resp ///
    logpol tmax_mean ///
    , absorb(reg_month cod_comuna date) ///
      vce(cluster cod_comuna)


eststo model3p: reghdfe logsl ///
    meanMP10 tmax_mean ///
    , absorb(reg_month cod_comuna date) ///
      vce(cluster cod_comuna)
  
eststo model4p: reghdfe logsl ///
    logpol tmax_mean ///
    , absorb(reg_month cod_comuna date) ///
      vce(cluster cod_comuna) 
  
esttab model* using "${tables}/y_sick_log.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.5f) se(%9.4f) stats(N max,fmt("%9.0fc" "%9.4fc")) mtitles("Dummy" "Spain" "Respiratory") nonotes
  
use "$usedata/pollution_input.dta", clear
gen reg = floor(cod_comuna/1000)
keep if reg == 1
keep cod_comuna date meanMP10 meanMP25
xtset cod_comuna date
predict resid_poll, resid
summ resid_poll

bysort cod_comuna :  egen max = max(meanMP10)
drop if max == .
drop max
reshape wide meanMP10 meanMP25, i(date) j(cod_comuna)
correlate meanMP25*
matrix C = r(C)
  mata:
C = st_matrix("C")
n = rows(C)
sum_off = sum(C) - n        // subtract diagonal (all ones)
avg_off = sum_off / (n*(n-1))
avg_off
end
  
  
  
  
  
  
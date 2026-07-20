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

eststo model0p: reghdfe monday tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe tuesday tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe wednesday tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe thursday tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe friday tmax_dum*, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_day_dum.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") keep(tmax_dum*) nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Monday" "Tuesday" "Wednesday" "Thursday"  "Friday") nonotes



gen datemonth = month(dofw(date))
gen summer = inlist(datemonth, 12, 1, 2)
gen autumn = inlist(datemonth, 3, 4, 5)
gen winter = inlist(datemonth, 6, 7, 8)
gen spring = inlist(datemonth, 9, 10, 11)
gen spring_summer = inlist(datemonth, 9, 10, 11, 12, 1, 2)
gen autumn_winter = inlist(datemonth, 3, 4, 5, 6, 7, 8)
estimates clear
eststo model0p: reghdfe y_dum tmax_dum* if summer == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax_dum* if autumn == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax_dum* if winter == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax_dum* if spring == 1, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)






esttab model* using "${tables}/y_sick_season_dum.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(tmax_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Summer" "Autumn" "Winter" "Spring" "Spring-Summer" "Autumn-Winter") nonotes
estimates clear
eststo model0p: reghdfe y_dum tmax_dum* if year == 2018, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe y_dum tmax_dum* if year == 2019, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe y_dum tmax_dum* if year == 2020, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe y_dum tmax_dum* if year == 2021, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe y_dum tmax_dum* if year == 2022, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe y_dum tmax_dum* if year == 2023, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model6p: reghdfe y_dum tmax_dum* if year == 2024, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)




esttab model* using "${tables}/y_sick_year_dum.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps keep(tmax_dum*) b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("2018" "2019" "2020" "2021" "2022" "2023" "2024") nonotes
egen early_wd_sl = rowmax(monday tuesday)
egen late_wd_sl = rowmax(wednesday thursday friday)
egen early_we_sl = rowmax(monday tuesday wednesday)
egen late_we_sl = rowmax(thursday friday saturday sunday)

egen early_wd = rowmax(monday_tmax tuesday_tmax)
egen late_wd = rowmax(wednesday_tmax thursday_tmax friday_tmax)
egen early_we = rowmax(monday_tmax tuesday_tmax wednesday_tmax)
egen late_we = rowmax(thursday_tmax friday_tmax saturday_tmax sunday_tmax)

egen early_wd_mean = rowmean(monday_tmax tuesday_tmax)
egen late_wd_mean = rowmean(wednesday_tmax thursday_tmax friday_tmax)
egen early_we_mean = rowmean(monday_tmax tuesday_tmax wednesday_tmax)
egen late_we_mean = rowmean(thursday_tmax friday_tmax saturday_tmax sunday_tmax)
foreach v of varlist monday_tmax-sunday_tmax {
	replace `v' = `v' - 30 if `v' != .
	replace `v' = 0 if `v' < 0

}
egen early_wd_total = rowtotal(monday_tmax tuesday_tmax)
egen late_wd_total = rowtotal(wednesday_tmax thursday_tmax friday_tmax)
egen early_we_total = rowtotal(monday_tmax tuesday_tmax wednesday_tmax)
egen late_we_total = rowtotal(thursday_tmax friday_tmax saturday_tmax sunday_tmax)
replace early_wd_total = . if early_wd == .
replace early_we_total = . if early_we == .
replace late_wd_total = . if late_wd == .
replace late_we_total = . if late_we == .



estimates clear
eststo model0p: reghdfe early_wd_sl early_wd, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe early_wd_sl late_wd, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe early_wd_sl early_wd late_wd , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe late_wd_sl early_wd, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe late_wd_sl late_wd, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe late_wd_sl early_wd late_wd, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_earlylate_wd.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Early" "Early" "Early" "Late" "Late" "Late") nonotes
estimates clear
eststo model0p: reghdfe early_we_sl early_we, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe early_we_sl late_we, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe early_we_sl early_we late_we , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe late_we_sl early_we, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe late_we_sl late_we, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe late_we_sl early_we late_we, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_earlylate_we.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Early" "Early" "Early" "Late" "Late" "Late") nonotes

estimates clear
eststo model0p: reghdfe early_wd_sl early_wd_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe early_wd_sl late_wd_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe early_wd_sl early_wd_mean late_wd_mean , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe late_wd_sl early_wd_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe late_wd_sl late_wd_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe late_wd_sl early_wd_mean late_wd_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_earlylate_wd_mean.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Early" "Early" "Early" "Late" "Late" "Late") nonotes
estimates clear
eststo model0p: reghdfe early_we_sl early_we_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe early_we_sl late_we_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe early_we_sl early_we_mean late_we_mean , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe late_we_sl early_we_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe late_we_sl late_we_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe late_we_sl early_we_mean late_we_mean, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_earlylate_we_mean.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Early" "Early" "Early" "Late" "Late" "Late") nonotes

estimates clear
eststo model0p: reghdfe early_wd_sl early_wd_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe early_wd_sl late_wd_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe early_wd_sl early_wd_total late_wd_total , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe late_wd_sl early_wd_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe late_wd_sl late_wd_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe late_wd_sl early_wd_total late_wd_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)








esttab model* using "${tables}/y_sick_earlylate_wd_total.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Early" "Early" "Early" "Late" "Late" "Late") nonotes
estimates clear
eststo model0p: reghdfe early_we_sl early_we_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model1p: reghdfe early_we_sl late_we_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model2p: reghdfe early_we_sl early_we_total late_we_total , absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model3p: reghdfe late_we_sl early_we_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model4p: reghdfe late_we_sl late_we_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)
eststo model5p: reghdfe late_we_sl early_we_total late_we_total, absorb(date cod_comuna reg_month) vce(cluster cod_comuna)





esttab model* using "${tables}/y_sick_earlylate_we_total.tex",replace nonumber booktabs collabels(none) star(* 0.10 ** 0.05 *** 0.01) varlabels(_cons "Constant") nogaps b(%9.4f) se(%9.3f) stats(N Mean,fmt("%9.0fc" "%9.4fc")) mtitles("Early" "Early" "Early" "Late" "Late" "Late") nonotes




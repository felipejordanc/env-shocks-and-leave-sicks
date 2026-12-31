use "$usedata/benef_sampleyear_cond.dta", replace
set seed 12345
sample 0.5, by(date)
duplicates drop benef_enciptado, force
keep benef_enciptado
save "$usedata/benef_sample2.dta", replace

************************************************
*         2. Sick leave data         *
************************************************
import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
gen date = daily(fecha_emision, "DMY")
format date %td
gen year = year(date)
bysort rut_prof_encriptado: gen obs_id_year = _N
preserve
collapse (mean) obs_id_year, by(rut_prof_encriptado)
egen rank_prof = rank(obs_id_year)
egen cutoff = pctile(rank_prof), p(99)
gen top1pct = rank_prof >= cutoff
keep rut_prof_encriptado top1pct
tempfile top1
save `top1'
restore
merge n:1 rut_prof_encriptado using `top1', nogenerate
rename encripbi_rut_traba benef_enciptado
merge n:1 benef_enciptado using "$usedata/benef_sample2.dta", nogenerate keep(3)
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
duplicates drop benef_enciptado date, force // Cambiar a keep max
keep benef_enciptado date dias_otorgados cod_tipo_licencia top1pct delta lic_cod_previsional res_categoria_cie10 resp
gen reactive = delta>=0
label define deltal 1 "Reactive" 0 "Anticipated"
label values reactive deltal
keep if dias_otorgados <30
gen suma = 1
gen dow = dow(date)
gen week = wofd(date)
format week %tw
collapse (max) suma dow dias_otorgados, by (benef_enciptado week)
replace dow = 7 if dow == 0
gen remainder = dias_otorgados - (7 - dow) - 1
replace remainder = 0 if remainder < 0
replace remainder = floor(remainder/7)
drop suma dow dias_otorgados
rename week date
save "$usedata/Sick2.dta", replace

************************************************
*         2. Sick leave data         *
************************************************
use "$usedata/benef_sampleyear_cond.dta"
************************************************
*         4. Sick leave panel data         *
************************************************

clear all
set obs 1
gen date = wofd(mdy(1,1,2018))
format date %tw
gen endweek = wofd(mdy(12,31,2024))
expand endweek - date + 1
replace date = date[1] + _n - 1
drop endweek
tempfile dates
save `dates'


use "$usedata/benef_sample2.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
save "$usedata/tempp.dta", replace
use "$usedata/tempp.dta", clear
merge 1:1 benef_enciptado date using "$usedata/Sick2.dta", keepusing(remainder) nogenerate keep(1 3)
gen enddate = .
replace enddate = date + remainder if remainder != .
bysort benef_enciptado (date): replace enddate = enddate[_n-1] if enddate[_n-1] > date[_n-1] & enddate[_n-1] != . & enddate == .
replace remainder = 1 if remainder >= 0 & remainder != . & enddate != .
replace remainder = 0 if enddate == .
compress
drop enddate
save "$usedata/tempp.dta", replace
use "$usedata/tempp.dta", clear



rename date date_td
gen date = mofd(dofw(date))
format date %tm
merge n:1 benef_enciptado date using "$usedata/benef_sampleyear_cond.dta", keep(1 3) 
gen cond = _merge == 3
drop _merge pct_id date
rename date_td date
gen year = year(dofw(date))
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
compress
save "$usedata/tempp.dta", replace
use "$usedata/tempp.dta", clear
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
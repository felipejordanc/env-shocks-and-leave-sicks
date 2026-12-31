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
collapse (mean) top1pct, by(benef_enciptado)
replace top1pct = top1pct >= 0.5
set seed 12345
sample 130000, count by(top1pct)
save "$usedata/sample_cd.dta", replace

import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
rename encripbi_rut_traba benef_enciptado
merge n:1 benef_enciptado using "$usedata/sample_cd.dta", nogenerate keep(3)
gen date = daily(fecha_emision, "DMY")
format date %td
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen year = year(date)
bysort rut_prof_encriptado year: gen obs_id_year = _N
bysort year: egen cutoff = pctile(obs_id_year), p(99)
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
duplicates drop benef_enciptado date, force // Cambiar a keep max
keep benef_enciptado date dias_otorgados cod_tipo_licencia top1pct delta lic_cod_previsional res_categoria_cie10 resp
gen reactive = delta>=0
label define deltal 1 "Reactive" 0 "Anticipated"
label values reactive deltal
keep if dias_otorgados <30
save "$usedata/Sick_cd.dta", replace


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

use "$usedata/sample_cd.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
merge 1:1 benef_enciptado date using "$usedata/Sick_cd.dta", keepusing(cod_tipo_licencia dias_otorgados delta reactive resp) nogenerate keep(1 3)
replace cod_tipo_licencia = cod_tipo_licencia !=.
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
drop delta year reactive
gen suma = 1
compress
collapse (max) leave3 leave_re leave_ant leave_resp cod_comuna (sum) suma leave leave2 cond (mean) top1pct, by(benef_enciptado week)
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
save "$usedata/reg_cd.dta", replace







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
merge n:1 benef_enciptado using "$usedata/sample_cd.dta", nogenerate keep(3)


gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
gen card = res_cod_capitulo_cie10 == "I00-I99"
gen infec = res_cod_capitulo_cie10 == "A00-B99"
gen musc = res_cod_capitulo_cie10 == "M00-M99"
gen ment = res_cod_capitulo_cie10 == "F00-F99"
gen num = real(substr(res_diagnostico_cie10, 2, .)) if res_cod_capitulo_cie10 == "N00-N99"
gen ren = res_diagnostico_cie10 == "E86" | num <20
gen dig = res_cod_capitulo_cie10 == "K00-K93"
gen inj = res_cod_capitulo_cie10 == "S00-T98"

drop num
gen week = wofd(date)
format week %tw
collapse (max) resp-inj top1pct dias_otorgados, by(benef_enciptado week)
rename week date
save "$usedata/Sick_cat_cd.dta", replace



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
collapse (mean) top1pct, by(benef_enciptado)
replace top1pct = top1pct >= 0.5
keep if top1pct == 1
save "$usedata/sample_onlycd.dta", replace
use "$usedata/benef_sampleyear.dta", clear
duplicates drop benef_enciptado, force
merge 1:1 benef_enciptado using "$usedata/sample_onlycd.dta", keep(1) nogenerate
merge 1:1 benef_enciptado using "$usedata/sample_cd.dta", keep(1) nogenerate

drop date top1pct
set seed 1234
sample 130000, count 

save "$usedata/sample_0cd.dta", replace
import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
rename encripbi_rut_traba benef_enciptado
merge n:1 benef_enciptado using "$usedata/sample_0cd.dta", nogenerate keep(3)
gen date = daily(fecha_emision, "DMY")
format date %td
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen year = year(date)
bysort rut_prof_encriptado year: gen obs_id_year = _N
bysort year: egen cutoff = pctile(obs_id_year), p(99)
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
duplicates drop benef_enciptado date, force // Cambiar a keep max
keep benef_enciptado date dias_otorgados cod_tipo_licencia delta lic_cod_previsional res_categoria_cie10 resp
gen reactive = delta>=0
label define deltal 1 "Reactive" 0 "Anticipated"
label values reactive deltal
keep if dias_otorgados <30
save "$usedata/Sick_0cd.dta", replace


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

use "$usedata/sample_0cd.dta", clear
set seed 12345
*sample 80
cross using `dates'
sort benef_enciptado date
merge 1:1 benef_enciptado date using "$usedata/Sick_0cd.dta", keepusing(cod_tipo_licencia dias_otorgados delta reactive resp) nogenerate keep(1 3)
replace cod_tipo_licencia = cod_tipo_licencia !=.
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
drop delta year reactive
gen suma = 1
compress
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
save "$usedata/reg_0cd.dta", replace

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
merge n:1 benef_enciptado using "$usedata/sample_0cd.dta", nogenerate keep(3)


gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
gen card = res_cod_capitulo_cie10 == "I00-I99"
gen infec = res_cod_capitulo_cie10 == "A00-B99"
gen musc = res_cod_capitulo_cie10 == "M00-M99"
gen ment = res_cod_capitulo_cie10 == "F00-F99"
gen num = real(substr(res_diagnostico_cie10, 2, .)) if res_cod_capitulo_cie10 == "N00-N99"
gen ren = res_diagnostico_cie10 == "E86" | num <20
gen dig = res_cod_capitulo_cie10 == "K00-K93"
gen inj = res_cod_capitulo_cie10 == "S00-T98"

drop num
gen week = wofd(date)
format week %tw
collapse (max) resp-inj top1pct dias_otorgados, by(benef_enciptado week)
rename week date
save "$usedata/Sick_cat_0cd.dta", replace
append using "$usedata/Sick_cat_cd.dta"
save "$usedata/Sick_cat_0cd.dta", replace

import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
gen date = daily(fecha_emision, "DMY")
format date %td
gen year = year(date)
bysort rut_prof_encriptado: gen obs_id_year = _N
preserve
collapse (mean) obs_id_year, by(rut_prof_encriptado)
egen rank_prof = rank(obs_id_year)
egen top1pct = xtile(rank_prof), nq(100)
keep rut_prof_encriptado top1pct
tempfile top1
save `top1'
restore
merge n:1 rut_prof_encriptado using `top1', nogenerate
rename encripbi_rut_traba benef_enciptado
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen reactive = delta>=0
collapse (mean) reactive, by(top1pct)
save "$usedata/docreact.dta", replace

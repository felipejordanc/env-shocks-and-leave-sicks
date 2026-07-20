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
import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
gen date = daily(fecha_emision, "DMY")
format date %td
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
rename encripbi_rut_traba benef_enciptado
keep benef_enciptado date date2 res_cod_capitulo_cie10 dias_otorgados
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/benef_comuna.dta", keep(3) nogenerate
duplicates drop
save "$usedata/main_fig.dta", replace
use "$usedata/main_fig.dta", clear

preserve
keep cod_comuna date
gen sum = 1
fillin cod_comuna date
replace sum = 0 if sum == .
collapse (sum) sum , by(cod_comuna date)
collapse (mean) sum , by(cod_comuna)


export delimited "$usedata/fig_b.csv", replace
restore

preserve
gen cat_days = "1-3 days"
replace cat_days = "4-7 days" if dias_otorgados >= 4 & dias_otorgados <=7
replace cat_days = "8-14 days" if dias_otorgados >= 8 & dias_otorgados <=14
replace cat_days = "15-21 days" if dias_otorgados >= 15 & dias_otorgados <=21
replace cat_days = "22-28 days" if dias_otorgados >= 22 & dias_otorgados <=28
replace cat_days = "29-40 days" if dias_otorgados >= 29 & dias_otorgados <=40
replace cat_days = "Over 40 days" if dias_otorgados > 40
gen sum = 1
egen total = total(sum)
collapse (sum) sum (mean)total, by(cat_days)
gen percent = sum/total
drop sum total
export delimited "$usedata/fig_c.csv", replace
restore

preserve
gen sum = 1
egen total = total(sum)
collapse (sum) sum (mean)total, by(res_cod_capitulo_cie10)
gen percent = sum/total
drop sum total
export delimited "$usedata/fig_e.csv", replace
restore

preserve
use "$usedata/benef_comuna.dta", clear
keep if age == "20 a 29 años" | age == "30 a 39 años" | age == "40 a 49 años" | age == "50 a 59 años"
gen sum = 1
bysort benef_enciptado: gen id=_n
keep if id == 1
collapse (sum) sum , by(gender age)
rename sum total
tempfile total
save `total'
restore

preserve
keep if age == "20 a 29 años" | age == "30 a 39 años" | age == "40 a 49 años" | age == "50 a 59 años"
gen sum = 1
collapse (sum) sum (mean)dias_otorgados, by(gender age year)
collapse (mean) dias_otorgados sum, by(gender age)
merge 1:1 gender age using `total', nogen
replace sum = (sum/total)*100

export delimited "$usedata/fig_f.csv", replace
restore

gen dow1 = dow(date)
gen dow2 = dow(date2)

label define dowlbl 0 "Sunday" 1 "Monday" 2 "Tuesday" 3 "Wednesday" 4 "Thursday" 5 "Friday" 6 "Saturday"
label values dow1 dowlbl
label values dow2 dowlbl
preserve
contract dow1, freq(Emission)
rename dow1 dow
tempfile dow1
save `dow1'
restore
contract dow2, freq(Start)
rename dow2 dow
merge 1:1 dow using `dow1', nogen
replace Start = Start/32603752
replace Emission = Emission/32603752


export delimited "$usedata/fig_d.csv", replace

use "$usedata/benef_comuna.dta", clear
collapse (first) cod_comuna, by(benef_enciptado)
gen pob = 1
collapse (sum) pob, by(cod_comuna)
save "$usedata/com_pob.dta", replace
export delimited "$usedata/fig_a.csv", replace


use "$usedata/tmax_w.dta", clear
gen year = year(date)
collapse (max) tmax, by(cod_comuna year)
export delimited "$usedata/fig_g.csv", replace

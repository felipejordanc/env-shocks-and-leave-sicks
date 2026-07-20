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
*       1. Random sample                       *
************************************************
local mydir "C:\Users\black\Documents\Plantillas personalizadas de Office\OneDrive_6_7-11-2025_0_100\LT8696_TEST_999_20250710\"
local files : dir "`mydir'" files "*.txt"
local i = 1
foreach f of local files {
	import delimited "`mydir'\`f'", varnames(1) clear
	rename codigo_cotizante benef_enciptado
	tostring periodo_renta, replace
	replace periodo_renta = substr(periodo_renta,1,4) + "m" + substr(periodo_renta,5,2)
	gen date = monthly(periodo_renta, "YM")
	format date %tm
	drop if date < tm(2017m9)
	drop periodo_renta
	duplicates drop benef_enciptado date, force
	keep benef_enciptado date
	tempfile e_`i'
	save `e_`i''
	local ++i
}
use `e_1'
forvalues y = 2/1000{
	append using `e_`y''
}
duplicates drop benef_enciptado date, force
compress

save "$usedata/benef_sampleyear.dta", replace // This one has to be deleted when making the replication file, it is just a checkpoint
preserve 
duplicates drop benef_enciptado, force
keep benef_enciptado
save "$usedata/benef_sample.dta", replace // This one has to be deleted when making the replication file, it is just a checkpoint

preserve 
duplicates drop benef_enciptado, force
xtile pct_id = benef_enciptado, nq(10)
drop date
tempfile pct
save `pct'
restore
merge n:1 benef_enciptado using `pct', nogenerate
forvalues i=1/10{
	preserve
	local i = 2
	keep if pct_id == `i'
	gen present = 1
	fillin benef_enciptado date
	bysort benef_enciptado (date): gen lic_cond = present + present[_n-1] + present[_n-2] + present[_n-3]
	replace lic_cond = lic_cond == 4
	keep if lic_cond == 1
	drop present _fillin lic_cond
	tempfile pct_`i'
	save `pct_`i''
	restore
}
use `pct_1', clear
forvalues y = 2/10{
	append using `pct_`y''
}
duplicates drop benef_enciptado date, force
drop if date == tm(2017m12)
set seed 12345
sample 0.02, by(date)
duplicates drop benef_enciptado, force
save "$usedata/benef_pct.dta", replace
keep benef_enciptado
save "$usedata/benef_sample1.dta", replace

************************************************
*         2. Population data cleaning          *
************************************************
foreach y in 2018 2019 2020{
	import delimited "$rawdata/population/Base Beneficiarios/Data Poblacion `y'.csv", clear varnames(1) 
	merge 1:1 benef_enciptado using "$usedata/benef_sample1.dta", nogenerate keep(3)
	gen sex = sexo_cor == "HOMBRE"
	gen carga = titular_carga == "CARGA"
	gen foreign = nacionalidad_cor == "EXTRANJERA"
	keep benef_enciptado edad_tramo cod_comuna_pernat tramo desc_tipo_asegurado densidad tramo_renta sex carga foreign
	gen year = `y'
	tempfile b_`y'
	save `b_`y''
}


foreach y in 2022 2023 2024{
	import delimited "$rawdata/population/Base Beneficiarios/Data Poblacion `y'.csv", clear varnames(1) 
	rename código_beneficiario benef_enciptado
	merge 1:1 benef_enciptado using "$usedata/benef_sample1.dta", nogenerate keep(3)
	gen sex = sexo == "Hombre"
	gen carga = titular_carga == "Carga"
	gen foreign = nacionalidad == "Extranjera"
	merge n:1 comuna_beneficiario using "C:\Users\black\Dropbox\GSL\Bases intermedias\codigo_comunas.dta", update nogenerate keep(3)
	rename tramo_fonasa tramo
	rename tipo_asegurado desc_tipo_asegurado
	keep benef_enciptado edad_tramo cod_comuna_pernat tramo desc_tipo_asegurado tramo_renta sex carga foreign
	gen year = `y'
	tempfile b_`y'
	save `b_`y''
}
import delimited "$rawdata/population/Benef_FNS_2021\Benef_FNS_2021.txt", clear varnames(1)
rename id_asegurado benef_enciptado
merge 1:1 benef_enciptado using "$usedata/benef_sample1.dta", nogenerate keep(3)
merge n:1 comuna using "C:\Users\black\Dropbox\codigo_comunas.dta", update nogenerate keep(3)
rename grupo tramo
rename tipo_trabajador desc_tipo_asegurado
rename tramo_ingreso tramo_renta
gen sex = sexo == "HOMBRE"
gen carga = titular_carga == "CARGA"
gen year = 2021
rename edad edad_tramo
tostring edad_tramo, replace
drop año fec fecha_nacimiento sexo titular_carga id_titular comuna mto_cotiz_mes comuna_beneficiario
tempfile b_2021
save `b_2021'

use `b_2018'
foreach y in 2019 2020 2021 2022 2023 2024{
	append using `b_`y''
}
replace edad_tramo = "0 a 9 años" if edad_tramo == "00 a 02 años" | edad_tramo == "00 a 4 años" | edad_tramo == "03 a 04 años" | edad_tramo == "05 a 09 años" 
replace edad_tramo = "10 a 19 años" if edad_tramo == "10 a 14 años" | edad_tramo == "15 a 19 años" 
replace edad_tramo = "20 a 29 años" if edad_tramo == "20 a 24 años" | edad_tramo == "25 a 29 años"
replace edad_tramo = "30 a 39 años" if edad_tramo == "30 a 34 años" | edad_tramo == "35 a 39 años" 
replace edad_tramo = "40 a 49 años" if edad_tramo == "40 a 44 años" | edad_tramo == "45 a 49 años" 
replace edad_tramo = "50 a 59 años" if edad_tramo == "50 a 54 años" | edad_tramo == "55 a 59 años" 
replace edad_tramo = "60 a 69 años" if edad_tramo == "60 a 64 años" | edad_tramo == "65 a 69 años" 
replace edad_tramo = "70 a 79 años" if edad_tramo == "70 a 74 años" | edad_tramo == "75 a 79 años" 
replace edad_tramo = "80 a más años" if edad_tramo == "80 a 84 años" | edad_tramo == "85 a 89 años" | edad_tramo == "90 a 94 años" | edad_tramo == "95 a 99 años" | edad_tramo == "Más de 99 años" 
replace edad_tramo = "NA" if edad_tramo == "S.I." | edad_tramo == "Sin información" 
replace desc_tipo_asegurado = "Carente" if desc_tipo_asegurado == "CARENTE"
replace desc_tipo_asegurado = "Desconocido" if desc_tipo_asegurado == "DESCONOCIDO"
replace desc_tipo_asegurado = "Pensionado" if desc_tipo_asegurado == "PENSIONADO"
replace desc_tipo_asegurado = "Trabajador Dependiente" if desc_tipo_asegurado == "TRABAJADOR DEPENDIENTE"
replace desc_tipo_asegurado = "Trabajador Independiente" if desc_tipo_asegurado == "TRABAJADOR INDEPENDIENTE"

save "$usedata/Population.dta", replace

************************************************
*         3. Employer data cleaning          *
************************************************
local mydir "C:\Users\black\Documents\Plantillas personalizadas de Office\OneDrive_6_7-11-2025_0_100\LT8696_TEST_999_20250710\"
local files : dir "`mydir'" files "*.txt"
local i = 1
foreach f of local files {
	import delimited "`mydir'\`f'", varnames(1) clear
	rename codigo_cotizante benef_enciptado
	merge n:1 benef_enciptado using "$usedata/benef_sample1.dta", nogenerate keep(3)
	tostring periodo_renta, replace
	replace periodo_renta = substr(periodo_renta,1,4) + "m" + substr(periodo_renta,5,2)
	gen date = monthly(periodo_renta, "YM")
	format date %tm
	drop if date < tm(2018m1)
	drop periodo_renta
	tempfile e_`i'
	save `e_`i''
	local ++i
}
use `e_1'
forvalues y = 2/1000{
	append using `e_`y''
}
save "$usedata/Employer.dta", replace
bysort benef_enciptado date: gen n = _n
gen year = year(dofm(date))
bysort benef_enciptado year: egen mode_emp = mode(codigo_empleador)
bysort benef_enciptado date: gen match = codigo_empleador == mode_emp
sort benef_enciptado date match monto_renta_imponible_pesos
collapse(sum) monto_renta_imponible_pesos (max) n (lastnm) codigo_empleador actividad_economica, by(benef_enciptado date)
save "$usedata/Employer.dta", replace
************************************************
*         4. Sick leave data cleaning          *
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
merge n:1 benef_enciptado using "$usedata/benef_sample1.dta", nogenerate keep(3)
save "$usedata/Sick_sample.dta", replace


gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen resp = res_cod_capitulo_cie10 == "J00-J99"
preserve
duplicates drop benef_enciptado date, force // Cambiar a keep max
keep benef_enciptado date dias_otorgados cod_tipo_licencia top1pct delta lic_cod_previsional res_categoria_cie10 resp
gen reactive = delta>=0
label define deltal 1 "Reactive" 0 "Anticipated"
label values reactive deltal
keep if dias_otorgados <30
save "$usedata/Sick.dta", replace
restore
drop date
rename date2 date
duplicates drop benef_enciptado date, force // Cambiar a keep max
keep benef_enciptado date dias_otorgados cod_tipo_licencia top1pct delta lic_cod_previsional res_categoria_cie10
save "$usedata/Sick2.dta", replace
************************************************
*         5. Firm size        *
************************************************
local mydir "C:\Users\black\Documents\Plantillas personalizadas de Office\OneDrive_6_7-11-2025_0_100\LT8696_TEST_999_20250710\"
local files : dir "`mydir'" files "*.txt"
local i = 1
foreach f of local files {
	import delimited "`mydir'\`f'", varnames(1) clear
	tostring periodo_renta, replace
	replace periodo_renta = substr(periodo_renta,1,4) + "m" + substr(periodo_renta,5,2)
	gen date = monthly(periodo_renta, "YM")
	format date %tm
	drop if date < tm(2018m1)
	gen year = year(dofm(date))
	keep codigo_cotizante codigo_empleador year
	duplicates drop codigo_cotizante codigo_empleador year, force
	tempfile e_`i'
	save `e_`i''
	local ++i
}
use `e_1'
forvalues y = 2/1000{
	append using `e_`y''
}
duplicates drop codigo_cotizante codigo_empleador year, force
gen suma = 1
collapse (sum) suma, by(codigo_empleador year)
gen fsize = 1
replace fsize = 2 if suma >=50 & suma <= 199
replace fsize = 3 if suma >=200
label define lab 1 "Small" 2 "Medium" 3 "Large"
label value fsize lab
drop suma
save "$usedata/firm_size.dta", replace


************************************************
*       1. Random sample                       *
************************************************

use "$usedata/Employer.dta", clear
bysort benef_enciptado: egen total = total(monto_renta_imponible_pesos)
xtile income_3rd = total, nq(3)
keep benef_enciptado income_3rd
duplicates drop benef_enciptado, force
save "$usedata/3rds_graph.dta", replace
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
compress
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/id_com.dta", keep(1 3) nogenerate
merge n:1 cod_comuna date using "$usedata/tmax_w.dta", keep(1 3) nogenerate
rename date date2
gen date= mofd(date2)
format date %tm
merge n:1 benef_enciptado date using "$usedata/Employer.dta", keep(1 3) nogenerate keepusing(monto_renta_imponible_pesos)
drop date
rename date2 date
collapse (mean) tmin tmax monto_renta_imponible_pesos, by(cod_comuna date)
bysort cod_comuna: egen meantmin = mean(tmin)
bysort cod_comuna: egen meantmax = mean(tmax)
bysort cod_comuna: egen meaning = mean(monto_renta_imponible_pesos)
xtile com_inc_3rd = meaning, nq(3)
xtile tmax_3rd = meantmax, nq(3)
xtile tmin_3rd = meantmin, nq(3)
keep cod_comuna com_inc_3rd tmax_3rd tmin_3rd
duplicates drop cod_comuna, force
save "$usedata/3rds_graph_com.dta", replace


************************************************
*         4. Sick leave data cleaning          *
************************************************
import delimited "$rawdata/sick leaves\T8314.csv", clear varnames(1)
gen date = daily(fecha_emision, "DMY")
format date %td
gen resp = res_cod_capitulo_cie10 == "J00-J99"
gen suma = 1
rename encripbi_rut_traba benef_enciptado
keep benef_enciptado date resp suma
gen year = year(date)
merge n:1 benef_enciptado year using "$usedata/benef_comuna.dta", keep(3) nogenerate
collapse (sum) suma resp, by(cod_comuna date)
save "$usedata/Sick_tot.dta", replace
merge 1:1 cod_comuna date using "$usedata/pollution_input.dta", keepusing(meanMP10 meanMP25) keep(1 3)

save "$usedata/poll_corr.dta", replace

************************************************
*         4. Sick leave data cleaning          *
************************************************
use "$usedata/Sick_sample.dta", clear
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
save "$usedata/Sick_cat.dta", replace


************************************************
*         5. Firm size        *
************************************************
local mydir "C:\Users\black\Documents\Plantillas personalizadas de Office\OneDrive_6_7-11-2025_0_100\LT8696_TEST_999_20250710\"
local files : dir "`mydir'" files "*.txt"
local i = 1
foreach f of local files {
	import delimited "`mydir'\`f'", varnames(1) clear
	keep codigo_empleador actividad_economica
	duplicates drop codigo_empleador actividad_economica, force
	tempfile e_`i'
	save `e_`i''
	local ++i
}
use `e_1'
forvalues y = 2/1000{
	append using `e_`y''
}
duplicates drop codigo_empleador actividad_economica, force
save "$usedata/cod_emp_act.dta", replace
merge n:1 actividad_economica using "C:\Users\black\Downloads\cod_emp_act_refined.dta", nogenerate

************************************************
*         4. Sick leave data cleaning          *
************************************************
use "$usedata/Sick_sample.dta", clear

gen date = daily(fecha_emision, "DMY")
format date %td
gen date2 = daily(fecha_desde, "DMY")
format date2 %td
gen year = year(date)
gen delta = date - date2
keep if delta <= 7 & delta >= -7
gen dow = dow(date)
gen monday    = (dow == 1)
gen tuesday   = (dow == 2)
gen wednesday = (dow == 3)
gen thursday  = (dow == 4)
gen friday    = (dow == 5)
gen saturday  = (dow == 6)
gen sunday    = (dow == 0)
gen week = wofd(date)
format week %tw
collapse (max) monday-sunday , by(benef_enciptado week)
rename week date

save "$usedata/Sick_day.dta", replace


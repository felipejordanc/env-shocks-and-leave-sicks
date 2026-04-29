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
save "$usedata/main_fig.dta", replace


save "$usedata/poll_corr.dta", replace
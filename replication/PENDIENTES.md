# Pendientes antes de publicar

Nota interna: borrar este archivo antes de compartir el paquete. No se pudo ejecutar Stata ni R al armarlo, y no se tuvo acceso a las bases. Las cifras citadas salen de los `.tex` de `tables/`.

## 1. Comprobar al correr

- [ ] **Los N coinciden con los del README.** Es la prueba de que las muestras aleatorias son las mismas.
- [ ] **Los coeficientes coinciden** con los `.tex` de la carpeta `tables/` original. Los archivos de las Figuras 2 a 6 y la Tabla 3 tienen el mismo nombre en ambas carpetas.
- [ ] **Muestra de médicos (Figuras 4 y 6).** `sample_cd.dta` se creaba en dos códigos: en `C. Climate data.do` sin semilla y en `E. CD data.do` con semilla 12345. El paquete usa la de E. Si la base que generó las figuras salió de C, esa muestra no se puede recrear y habría que guardar la lista de trabajadores o rehacer las figuras.
- [ ] **Licencias del mismo trabajador emitidas el mismo día.** El código original se quedaba con una al azar (tu comentario dice "Cambiar a keep max"). El paquete mantiene la regla y fija la semilla del orden, así que puede haber diferencias mínimas.
- [ ] **Tabla 3 y Figura 7.** No está el código original: ni en la carpeta, ni en git, ni en los notebooks. La sección 3 de `02_analysis.do` lo reconstruye a partir del Apéndice A. Si aparece el original, reemplazarla.
- [ ] **Formato de las Tablas 1 y 2.** El paper usa `draft/table1` y `draft/table2`, que no están en la carpeta. Los números salen del código; las etiquetas y columnas pueden diferir de las suyas.

## 2. Decisiones que pueden cambiar resultados

El paquete replica lo que hace el código actual. Nada de esto está corregido.

1. **Trabajadores sin dato de temperatura (Figuras 2 y 3).** Son 211.599 semanas-trabajador (1,1%) que quedan con todos los bins en cero, es decir, como si hubieran tenido una semana de 20-21 °C. Las Tablas 1 y 2 sí las excluyen. Se corrige con `global notemp_as_ref 0` en `02_analysis.do`.
2. **Las semanas no van de lunes a domingo (Tabla 2).** `wofd()` parte la semana 1 el 1 de enero. De los años usados, solo 2018 y 2024 parten en lunes; 2019 parte en martes, 2022 en sábado y 2023 en domingo. En 2019 el lunes de cada "semana" es posterior al jueves-domingo, y en 2022 el sábado y el domingo son anteriores al lunes. El "placebo" de la sección 5.3 no es prospectivo en esos años.
3. **Licencias de 30 días o más.** Se excluyen de la variable principal, pero no de las variables por diagnóstico (Figuras 3, 5 y 6) ni de la Tabla 2. Se nota en los niveles: las tasas de inicio y fin de semana suman cerca de 1,23%, contra 0,98% de la variable agregada. La Figura 3 no es una descomposición de la Figura 2.

## 3. El texto dice una cosa y el código hace otra

| Paper | Código |
|---|---|
| El inicio se define por el primer día de incapacidad (3.2) | Usa la fecha de emisión (`fecha_emision`) |
| El panel incluye a todos los trabajadores FONASA (3.2) | Muestra aleatoria: 0,02% de los trabajadores de cada mes. Para médicos, tres muestras de 130.000 |
| No menciona estos filtros | Licencias emitidas a 7 días o menos del inicio y de menos de 30 días; trabajador con 4 meses seguidos de cotizaciones |
| No dice que el panel semanal excluye 2020 y 2021 | Los excluye |
| Ecuaciones (1) y (2) con efecto fijo de trabajador (alpha_i) | Efectos fijos de semana, comuna y región-mes; ninguno de trabajador |
| Renal = N00-N39 | N00-N19 más E86 |
| Tabla 1, columna 2 = promedios semanales | La noche más cálida de la semana y la máxima de ese día. El párrafo siguiente del paper sí lo describe así |
| Figura 1, a, b y f: "workers" | El denominador son todos los beneficiarios FONASA, incluidas cargas y pensionados |

## 4. El texto no calza con las estimaciones guardadas

- **Figura 2.** El texto dice que el mayor efecto está en >32 °C. En `fig1.tex` está en 30-31 °C (0,1009 contra 0,0924). Los "4%" y "5%" de los bins de 22 a 27 °C son 5,3% y 6,6% sobre una media de 0,98.
- **Figura 2, nota.** Dice N = 19.815.615; la estimación tiene 20.027.214.
- **Figura 3.** El texto dice cerca de 0,07 para respiratorias en el bin más frío; la tabla dice 0,0516.
- **Tabla 2, promedios.** El texto dice que se mantiene la misma asimetría. Pero las licencias de inicio de semana responden a la temperatura promedio del fin de semana (0,0033, significativo al 5%), y ese es el coeficiente más alto de los cuatro.
- **Figura 4.** El texto habla de dos submuestras; la figura tiene tres paneles, rotulados "No cheating", "No cheating - 1 sick leave" y "Cheating".

## 5. Afirmaciones sin tabla ni figura en el paper

- El resumen y la introducción dicen que la respuesta se concentra en licencias emitidas en o después del inicio de la enfermedad. El paquete lo estima en `intext_timing.tex`.
- La introducción y la sección 5.5 citan la mezcla de diagnósticos por médico ("más de 40%" salud mental). El paquete genera la figura como `ap7.png`.
- Los "N" y "X" por completar de la sección 3.2 quedan en `02_analysis.log`.

## 6. LaTeX

- Líneas 189 y 464: dice `\\delta_{rm}` y debe ser `\delta_{rm}`. Así como está, corta la línea y no imprime el símbolo.

## 7. Qué quedó fuera

Todo lo que no aparece en el paper: contaminación, `pr`, olas de calor, rezagos semanales, edad, sexo, ingreso, industria, estación, año, día de la semana, cortes de 28/30/p95, regresiones por comuna (`y_sick_iza`), `ap4`, `ap6`, `ap8`, `ap9` y `fig_g`. Los códigos originales siguen intactos en `scripts/`.

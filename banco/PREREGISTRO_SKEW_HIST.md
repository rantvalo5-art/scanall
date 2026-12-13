# PREREGISTRO — la prima del radar, hacia atrás, con la implícita de Deribit

> Escrito el **2026-12-11**, **antes de bajar un solo dato**. No se bajó ningún trade de
> opciones de las barras que decide esto, ni ningún precio posterior a ellas. Lo único que
> se tocó de Deribit fue un **conteo de trades** por día y por mes para saber desde cuándo hay
> historial (§1.2).
>
> Es la **versión histórica** de la pregunta de `PREREGISTRO_SKEW.md` §3. Aquél la contesta
> hacia adelante y, con el diseño que tiene, tarda **~1,7-2 años** (§1.1). Éste la contesta
> con ~22 meses que ya pasaron. **No reemplaza al forward**: el forward sigue corriendo igual,
> con sus reglas, y los dos no se mezclan nunca (§6).
>
> Resultados **debajo de la línea**.

---

## 1. Por qué ahora y por qué así

### 1.1 El forward no va a poder decidir en un plazo útil

Medido el 2026-12-06 sin mirar ningún precio del test (`medir_prima.py` ensayado en seco con
precios falsos, y la dispersión estimada con dato **fuera** de la ventana del test):

| componente de la dispersión por barra (elegido − no elegido) | sd |
|---|---|
| movimiento a 4h, radar real **antes** del 2026-10-08 (37 barras) | 0,49 % |
| movimiento a 4h, historia 2024-01 → 2026-07 (BTC/ETH/SOL, 5.658 barras) | 0,84 % |
| **prima + costo** de las fotos del forward (dato de entrada, no de resultado) | **1,34 %** |

La prima domina, y no por el radar: el forward paga la prima **hasta el vencimiento** (de 0,1
a 4 días según la foto) y cobra solo el movimiento de 4h, y SOL cuesta ~1,7× BTC. Con las ~100
barras útiles que tiene a n = 200 apareados, el MDE es ±0,40-0,44 % contra un costo de
0,104 %: la compuerta (C) dice **"no se pudo medir"** y hacen falta ~1.500-1.800 barras útiles.

### 1.2 El dato histórico existe, desde una fecha fija

`history.deribit.com` (`public/get_last_trades_by_currency_and_time`) sirve **cada trade** de
opciones con su `iv`, el `index_price` y el instrumento. Sondeado el 2026-12-06 y el 12-11:

- **Arranca el 2024-11-21.** El 11-20 y todo lo anterior vuelven vacíos. Cinco días después
  el borde no se movió: no es una ventana móvil, no hay apuro.
- **Volumen** (trades en 2h, el día 15 de cada mes): BTC 200-2.800, ETH 140-2.100, SOL
  (`SOL_USDC-*`) **14-175**.
- Deribit DVOL (IV a 30 días) existe para BTC/ETH pero **no para SOL**, y Binance Vision tiene
  resúmenes de opciones solo de may-oct 2023. **No se usan.**

Lo que **no** hay: bid/ask histórico. Por eso este test mide contra la **implícita**, no contra
una prima pagada (§2.3), y el costo es un supuesto fijo (§2.5).

---

## 2. Diseño — fijado acá, un solo brazo

### 2.1 Las barras

- **Cada 4h**, alineadas a 00/04/08/12/16/20 UTC. `paso = horizonte = 4h`: no se solapan.
- **Período:** desde el lunes **2024-11-25 00:00** (primera semana ISO completa con historial
  de Deribit y con la hora previa cubierta) hasta la barra del **2026-10-07 16:00**, cuyo
  horizonte termina a las 20:00, antes de que arranque el forward (2026-10-08). **Ni un
  minuto del forward entra acá.**

### 2.2 El elegido — el radar, sin tocar

- `n_surge` = trades de la **última vela de 1h cerrada** antes de la barra / mediana de 168h,
  la misma definición que `radar/radar.py` (`features`) y `banco/ranking.py`.
- **Elegido** = top-8 por `n_surge` re-rankeado dentro de los 46 de `deriv46` (`UNIVERSO_PRE`),
  exactamente como `radar/medir.py` y `opciones/medir_prima.py`.
- **Universo de medición:** BTC, ETH y SOL, el mismo del forward (`PREREGISTRO_SKEW.md`,
  decisión del 2026-10-23). **No elegido:** los otros de los tres en esa barra.
- Velas: Binance spot 1h (las de `banco/.kline_cache` donde estén; el resto, del mirror).

### 2.3 La implícita en la barra — solo con lo que había ANTES

Para cada moneda y barra `t`:

```
trades = opciones de la moneda (BTC-*, ETH-*, SOL_USDC-*) operadas en [t − 60 min, t)
         con vencimiento − t en [8h, 8 días]
         y |ln(strike / index_price)| ≤ 0,025          (cerca del dinero)
IV(t)  = mediana de `iv` de esos trades, si son ≥ 3;  si no, la moneda no tiene IV en t
```

- **Solo trades anteriores a `t`.** Un trade posterior ya sabe parte del movimiento.
- El rango de vencimientos excluye lo que vence antes de las 4h (8h de piso) y lo que ya es
  otra cosa (8 días de techo). La mediana absorbe que unos trades se hagan al bid y otros al
  ask.
- **No se interpola el smile, no se rellena una IV faltante.** Sin IV no hay fila (§5).

### 2.4 La medida

```
|r|      = |S(t + 4h) / S(t) − 1| · 100          (Binance spot, close del minuto que contiene t)
p4       = 100 · √(2/π) · IV · √(4 / 8760)       (lo que vale un straddle ATM por 4h a esa IV)
exceso   = |r| − p4                               (en % del subyacente)
```

`p4` es el valor esperado de |r| si el mercado acierta la volatilidad: **la prima justa a 4h**.
Medir contra `p4` en vez de contra la prima pagada saca el ruido del vencimiento de §1.1 por
construcción.

**Una barra es útil** si tiene al menos un elegido y un no elegido de los tres, los dos con IV.
Por barra:

```
d(t) = media(exceso de los elegidos) − media(exceso de los no elegidos)
```

### 2.5 El costo

**0,104 % ida y vuelta**, la mediana medida en vivo en el forward (`straddle_pct × spread_iv /
iv_atm`, piso 2 % de la prima). En `d(t)` se cancela, porque los dos grupos lo pagan; solo
entra en la compuerta (O) de §3, que es la que dice si hay plata.

### 2.6 La unidad independiente: la semana ISO

Media de `d(t)` dentro de cada semana; cada semana pesa uno. Son **~98 semanas**. Nunca se usa
el t sobre barras sueltas: el `n_surge` y la volatilidad están autocorrelacionados de una barra
a la siguiente (factor 4,24 en `radar/medir.py`).

---

## 3. Las compuertas, en orden y con corte

### (C) POTENCIA — antes de mirar ningún signo

```
MDE = 2,8 · sd_semanal(d) / √(n_semanas)
```

> Si **MDE > 0,104 %** (el costo), el veredicto es **"no se pudo medir"**, y como el dato
> histórico no crece, **no se reabre**.

**La cuenta a priori:** con sd por barra ~0,9-1,1 % (§1.1, ya sin el ruido del vencimiento) y
~15 barras útiles por semana, la sd semanal ronda **0,25 %**, y con 98 semanas **MDE ≈ 0,07 %**:
pasaría, pero con poco margen. Si la tasa de barras útiles sale mucho más baja (por los huecos de
IV en SOL), puede no pasar.

### (P) LA PREMISA — el filo de magnitud en estos tres nombres

`d|r|(t)` = la misma resta de §2.4 pero con `|r|` solo, sin `p4`. Su media semanal tiene que
superar **su propio MDE**. Si no, el radar no separa magnitud en BTC/ETH/SOL en este período, y
**el signo no se mira**: falla la idea, no el dato.

### (S) EL SIGNO — ¿el radar elige lo que se mueve MÁS DE LO QUE COBRA la opción?

Las cuatro tienen que pasar:

| compuerta | umbral |
|---|---|
| 1. media semanal de `d` | **> 0**, con p de bloques < 0,025 (una cola, bloques semanales, 5.000 reps) |
| 2. semanas con media > 0 | **≥ 60 %** |
| 3. sin la mejor semana | media **> 0** |
| 4. sin la moneda que más aporta | media **> 0** (se recalcula sacando BTC, ETH o SOL, la que más sume) |

### (O) OPERABLE — recién si (S) pasa: ¿hay plata?

(S) dice que el radar elige mejor que no elegir. No dice que comprar el straddle gane: si la
implícita viene cara, los dos grupos pierden y el elegido pierde menos. Para decir "se puede
hacer plata" además tiene que pasar:

| compuerta | umbral |
|---|---|
| media semanal de `exceso − 0,104` **de los elegidos** | **> 0**, p de bloques < 0,025 |
| semanas con esa media > 0 | **≥ 60 %** |

Se reporta, **descriptivo y sin compuerta**: barras útiles por moneda y por año, cobertura de IV
por moneda, `exceso` medio de elegidos y no elegidos, y el resultado con costo 0,20 %.

---

## 4. FUGA DECLARADA — lo que ya sé antes de correr

1. **El radar replica en vivo** la magnitud sobre los 46 (+0,364/barra el 2026-12-05, 71 % del
   +0,511). La premisa (P) no es ciega en general; sí lo es para BTC/ETH/SOL solos.
2. **`n_surge` se eligió mirando 2021-10 → 2026-07**, que incluye 20 de los 22 meses de este
   test. La selección **de magnitud** está vista en este período. Lo que **nunca** se miró es
   la pregunta de este documento: magnitud **contra la implícita**.
3. **Corrida 8** cerró "el straddle rinde" como apuesta al **nivel** de la volatilidad
   (`PREREGISTRO_SKEW.md` §3). Y fuera del repo es conocido que la implícita suele venir por
   encima de la realizada (prima de riesgo de volatilidad). Ninguna de las dos cosas se midió
   acá para opciones de días, pero las dos empujan (O) hacia abajo: es la razón principal del
   prior bajo.
4. Las estadísticas de §1.1 y los conteos de §1.2. **Ninguna IV de Deribit ni ningún movimiento
   posterior a una barra de este test.**

---

## 5. Lo que este preregistro NO autoriza

- **Barrer** el rango de vencimientos, la ventana de 60 min, la banda de 0,025, el mínimo de 3
  trades ni el horizonte. Es un solo brazo. Si no da, la familia **"straddle sobre el radar"**
  se cierra en histórico; no se busca otra combinación.
- **Agregar monedas** (XRP, DOGE, BNB…): no están en Deribit con historial y no están en el
  forward.
- **Tocar el radar**: ni `n_surge`, ni `k`, ni el universo de 46.
- **Rellenar** una IV faltante, interpolar el smile, o usar DVOL donde falten trades.
- **Mirar el forward** (≥ 2026-10-08) para "confirmar" este resultado. Son pruebas separadas y
  cada una se lee con su regla.
- **Reinterpretar un negativo** como "entonces vender straddles cuando el radar no elige": es
  otra hipótesis, con otro preregistro.

---

## 6. La relación con el forward

| | forward (`PREREGISTRO_SKEW.md`) | histórico (este) |
|---|---|---|
| período | ≥ 2026-10-08 | 2024-11-25 → 2026-10-07 |
| contra qué | la prima **pagada** (foto OKX), a intrínseco | la **implícita** de Deribit llevada a 4h |
| costo | el libro de cada foto | 0,104 % fijo |
| estado | corre solo, (C) casi seguro "no se pudo medir" en dic-2026 | este documento |

**Si el histórico pasa (S) y (O):** no es un negocio todavía. El forward se sigue juntando como
confirmación, y antes de cualquier plata hace falta un paper trading con fills reales: los
supuestos de §2.3 (comprar a la IV mediana) y §2.5 (costo fijo) son optimistas.

**Si el histórico no pasa:** se cierra la familia en histórico. El forward **no se apaga** por
esto (cuesta ~0 y tiene su propia regla), pero su resultado pasa a ser confirmación de un cierre.

---

## 7. Lo que hay que construir, y el costo

- `banco/skew_hist.py`, con dos modos:
  - `--contar`: barras, elegidos de los tres y **trades de opciones por ventana**, sin ninguna
    IV ni ningún precio posterior. Es lo único que se corre antes de (C).
  - completo: (C) → (P) → (S) → (O), con cortes, como `medir_prima.py`.
- **Descarga:** solo las ventanas de 60 min antes de cada barra, 3 monedas × ~4.100 barras ≈
  **12.000 requests** a Deribit (BTC en horas cargadas pide paginar). Caché en
  `banco/.deribit_cache/`, fuera de git.
- El código se escribe y se prueba con datos **sintéticos** primero, como en el LIBRO.

## 8. La expectativa honesta

**Lo más probable es que cierre**, y por (O): aunque el radar elija lo que más se mueve, la
implícita de las opciones cortas suele venir cara, y además el `n_surge` alto (volumen que
explota) es justo lo que los market makers ven y cotizan. Que (S) pase y (O) no sería el
resultado más informativo: *"el radar sabe, pero el mercado de opciones ya lo sabe también"*.

---

# ────────────────── RESULTADOS (debajo de esta línea) ──────────────────

## Corrida única — 2026-12-13, `banco/skew_hist.py` tal como quedó mergeado en #78

**Veredicto: (P), LA PREMISA FALLA. El signo no se miró.**

Antes, el 2026-12-12, corrió `--contar` (sin IV ni precios): 1.427 barras útiles en 98 semanas.

| | |
|---|---|
| barras con ranking | 4.091 / 4.091 (mediana 38 pares de los 46) |
| veces elegida | BTC 1.088 · ETH 880 · SOL 847 |
| barras con IV | BTC 4.088 · ETH 4.062 · **SOL 2.315** (56,6 %) |
| **(C)** barras útiles / semanas | 1.427 / 98 |
| **(C)** sd semanal de d | 0,1883 % |
| **(C)** MDE | **0,0533 %** ≤ 0,104 % → **pasa**: el dato alcanzaba para medir |
| **(P)** d\|r\| media semanal | **−0,0093 %** |
| **(P)** su MDE | 0,0688 % → **no pasa** |

**Lectura (la de §3, sin agregar nada):** en BTC/ETH/SOL, en 2024-11 → 2026-10, que el radar
eligiera a una de las tres no la hizo moverse más en 4h que las otras dos de la misma barra.
La diferencia es ~0, con potencia de sobra para ver una del tamaño del costo. **Falla la idea,
no el dato.** Por §3 no se calculó el exceso contra la implícita, ni (S) ni (O).

**Consecuencias, según §5 y §6:**
- Se **cierra en histórico la familia "straddle sobre el radar"**. No se busca otra combinación
  (otras monedas, otro horizonte, otra ventana).
- Esto **no contradice** que el radar replique sobre los 46 (§4.1). Esa separación viene de los
  nombres chicos; entre los tres grandes, que se mueven juntos, no aparece.
- El forward (`PREREGISTRO_SKEW.md`) **no se apaga**: sigue con su regla. Pero su premisa (P) ya
  tiene un cierre histórico en contra, y su resultado pasa a ser confirmación.

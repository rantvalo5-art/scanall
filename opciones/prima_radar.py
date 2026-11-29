"""
Guarda lo que COSTABA el straddle corto cada vez que el radar mira. Hoy n = 0.

EL AGUJERO QUE TAPA, dicho sin vueltas. El unico hallazgo vivo del repo es que se puede
predecir MAGNITUD (38 rankings sobreviven los cuatro regimenes; el radar acaba de
replicar en vivo). Y no se puede cobrar: magnitud no dice direccion, y el instrumento
que paga por movimiento sin direccion es un STRADDLE. Lo que falta para cerrar ese
circuito no es otra familia de predictores — es el PRECIO del straddle en el momento en
que el radar dispara, que es justo el dato que se evapora cada 4 horas.

Medido el 2026-09-19 sobre 23 dias de `radar_runs` (752 elegidos, 94 barras):

    universo desplegado (169 simbolos)    3 de 752 = 0,4% tienen opciones listadas
    universo de calibracion (los 46)     75 de 752 = 10,0%

El 10% es exactamente la tasa base (5 de 46), o sea que el radar NO elige preferentemente
nombres con opciones — pero 75 eventos en 23 dias sobre BTC/ETH/SOL/XRP/DOGE es una tasa
medible. El 0,4% del universo desplegado es, ademas, un segundo argumento independiente
—y mas barato que el de los costos— de por que esa cola no es un negocio: no tiene
instrumento.

LA CADENCIA NO ES CAPRICHO. Corre cada 2h para aparearse con las barras del radar
(`.github/workflows/radar.yml`, que intenta cada 2h y de-solapa a 4h al medir). Una foto
diaria no sirve: la pregunta es que costaba la opcion EN ESA BARRA, no ese dia.

LO QUE ESTO **NO** ES. No es una hipotesis lista para contestar. Es el dato que hace
falta para poder preguntar, dentro de meses, si cuando el radar dice "esto se va a mover
mas" se mueve mas de lo que la opcion YA cobraba. La compuerta de potencia y la regla de
cuando se puede mirar estan en `banco/PREREGISTRO_SKEW.md`, escritas antes de la primera
fila. Y vale la advertencia de siempre: esto NO autoriza a tocar el radar. Esta corriendo
un forward test preregistrado.

    py -3.13 -u prima_radar.py            # esto corre el cron
    py -3.13 -u prima_radar.py --ver      # imprime y NO escribe
    py -3.13 -u prima_radar.py --aviso    # ademas avisa el straddle por Telegram

Sale a `opciones/prima_radar/<MONEDA>.csv`, una fila por corrida y venue.

EL AVISO (`--aviso`, 2026-11-28, SIN VALIDAR). Si la corrida del radar que acaba de
terminar puso BTC/ETH/SOL en su top-8 dentro de los 46 (la MISMA seleccion que mide la
compuerta: `medir_prima.elegir`), manda por Telegram que straddle comprar, cuanto cuesta,
desde donde gana y a que hora salir. No cambia nada de lo que se guarda ni de lo que se
mide, y no muestra pnl. Va marcado SIN VALIDAR hasta la compuerta de PREREGISTRO_SKEW, y
aunque la pase eso dice que el radar elige bien, no que comprar el straddle gane.
"""
import argparse
import os
import re
import sys

import pandas as pd

import cadena

HERE = os.path.dirname(os.path.abspath(__file__))
SALIDA = os.path.join(HERE, "prima_radar")

COLS = ["ts", "moneda", "venue", "vence", "dias", "iv_atm", "straddle_pct",
        "spread_iv", "iv_atm_30d", "subyacente", "n"]

# La ventana del vencimiento CORTO. El horizonte del radar es 4h, asi que lo que
# interesa es lo mas pegado a hoy que exista; el piso de 0,08 dias (~2h) evita el
# vencimiento que expira dentro de minutos, donde el mark deja de ser un precio.
CORTO_MIN, CORTO_MAX = 0.08, 5.0


def foto(C, venue):
    """IV ATM y prima del straddle del vencimiento mas corto, mas la IV a 30d de contexto.

    El straddle sale en % del subyacente —(call + put) / spot— que es la unidad en la
    que se compara contra el camino que mide el radar.

    Bybit sirve `markPrice` directo. OKX no sirve precio en `opt-summary`, y por eso la
    columna estuvo vacia hasta el 2026-10-07 — con el agregado de que el 403 de Bybit
    desde los runners dejaba al cron guardando filas SIN la unica columna por la que
    existe. Ahora el precio de OKX sale del bid y el ask vivos de `/market/tickers`
    (`cadena._okx_precios`), que siguen siendo lo que se paga y no un Black-Scholes
    propio. Lo que no se hace es poolear: `okx` (settle en moneda, libro angosto) y
    `okx_um` (settle en USD, libro 60-115% de ancho) son dos venues separados.
    """
    V = C[C.venue == venue]
    if V.empty:
        return None
    W = V[(V.dias >= CORTO_MIN) & (V.dias <= CORTO_MAX)]
    if W.empty:
        return None
    # EL MAS CORTO QUE TENGA LIBRO, no el mas corto a secas. Hasta el 2026-11-10 se
    # tomaba el primero y, si sus ATM no tenian bid y ask, la fila salia con
    # `straddle_pct` vacio: el 11% de las filas desde el 1-nov, todas en `okx_um` y casi
    # todas con el vencimiento a menos de un dia. BTC y ETH no perdian nada porque
    # `medir_prima` cae a `okx`, pero SOL no tiene familia inversa en OKX (ver
    # `cadena.OKX_FAM`) y ese disparo se perdia entero. Saltar al siguiente vencimiento
    # se decide por el libro EN EL MOMENTO DE LA FOTO, antes del disparo y sin mirar
    # ningun resultado; `medir_prima` liquida en min(4h, vencimiento), asi que un
    # vencimiento mas largo no cambia que se mide. Si ninguno tiene libro, se guarda el
    # mas corto como antes (la IV sola sigue sirviendo de contexto).
    elegido = None
    for vence in W.sort_values("dias", kind="mergesort")["vence"].unique():
        E = W[W.vence == vence]
        call = cadena._cerca(E[E.tipo == "C"], +0.50, tol=0.15)
        put = cadena._cerca(E[E.tipo == "P"], -0.50, tol=0.15)
        if call is None or put is None:
            continue
        if elegido is None:
            elegido = (vence, E, call, put)
        if call.mark == call.mark and put.mark == put.mark:
            elegido = (vence, E, call, put)
            break
    if elegido is None:
        return None
    vence, E, call, put = elegido

    spot = float(E["subyacente"].median())
    prima = float(call.mark + put.mark)
    # El ancho del libro EN PUNTOS DE IV, promediado entre las dos patas. Se guarda
    # ahora y no se estima despues: es lo que hay que descontarle al resultado para
    # que sea ejecutable, y en el momento de medir ya no va a existir. La corrida 8
    # midio que cruzar cuesta 1-2% de la prima; esto permite cobrarlo por barra en vez
    # de aplicar esa constante a todo.
    anchos = [float(x.iv_ask - x.iv_bid) for x in (call, put)
              if x.iv_ask == x.iv_ask and x.iv_bid == x.iv_bid and x.iv_bid > 0]
    largo = cadena.rr25(C, venue)           # la misma cadena, vencimiento ~30d
    return dict(vence=pd.Timestamp(vence).strftime("%Y-%m-%d"),
                dias=round(float(E["dias"].iloc[0]), 3),
                iv_atm=round(float((call.iv + put.iv) / 2), 4),
                spread_iv=round(sum(anchos) / len(anchos), 4) if anchos else float("nan"),
                straddle_pct=round(100 * prima / spot, 4) if prima == prima and spot > 0
                else float("nan"),
                iv_atm_30d=largo["iv_atm"] if largo else float("nan"),
                subyacente=round(spot, 6), n=int(len(E)))


def guardar(moneda, filas):
    """Append idempotente por (ts, venue). Lo viejo no se pisa."""
    os.makedirs(SALIDA, exist_ok=True)
    p = os.path.join(SALIDA, f"{moneda}.csv")
    nuevo = pd.DataFrame(filas, columns=COLS)
    viejo = pd.read_csv(p, parse_dates=["ts"]) if os.path.exists(p) else None
    todo = nuevo if viejo is None or viejo.empty else \
        pd.concat([viejo, nuevo], ignore_index=True)
    # El CSV se escribe con la `Z`, asi que al releerlo `parse_dates` devuelve una
    # columna tz-aware, mientras que la fila nueva llega naive (ver `main`). Sin el
    # `utc=True` el concat de las dos revienta con "Cannot mix tz-aware with tz-naive"
    # y el colector se moria en toda corrida menos la que crea el archivo.
    todo["ts"] = pd.to_datetime(todo["ts"], utc=True).dt.tz_localize(None)
    todo = todo.drop_duplicates(["ts", "venue"], keep="first").sort_values(["ts", "venue"])
    todo.to_csv(p, index=False, date_format="%Y-%m-%dT%H:%M:%SZ")
    return len(todo) - (0 if viejo is None else len(viejo)), len(todo)


# ───────────────────────────── el aviso (SIN VALIDAR) ──────────────────────────────────

AVISOS = os.path.join(SALIDA, "avisos.csv")
FRESCA = pd.Timedelta(minutes=20)       # la corrida del radar tiene que ser de recien
COMPUERTA = "compuerta n=200 ~2027-01-05"


def costo_pct(f):
    """Cruzar el straddle, en % del spot. La MISMA regla que `medir_prima.py` (pnl):
    la prima por el spread en IV relativo, con piso de 2 % de la prima (corrida 8)."""
    from medir_prima import PISO_COSTO
    return f["straddle_pct"] * max(f["spread_iv"] / f["iv_atm"], PISO_COSTO)


def texto_aviso(moneda, rank, n_surge, f, run_at):
    """El mensaje de un aviso. `f` es la foto elegida (fila de `medir_prima.fotos()`)."""
    s = float(f["subyacente"])
    be = float(f["straddle_pct"]) + costo_pct(f)        # % del spot, ida y vuelta
    lo, hi = s * (1 - be / 100), s * (1 + be / 100)
    salir = (run_at + pd.Timedelta(hours=4)).strftime("%H:%M UTC")
    num = (lambda x: f"{x:,.0f}") if s >= 1000 else (lambda x: f"{x:,.2f}")
    return "\n".join([
        f"STRADDLE — SIN VALIDAR ({COMPUERTA})",
        f"El radar eligio {moneda}: #{rank} de los 46, actividad {n_surge:.1f}x",
        f"COMPRAR call + put, strike mas cercano a {num(s)}",
        f"  {f['venue']} · vence {f['vence']} ({float(f['dias']):.1f} d) · "
        f"cuesta {float(f['straddle_pct']):.2f} % del spot",
        f"  gana si {moneda} sale de {num(lo)} – {num(hi)} (±{be:.2f} % con costo) en 4h",
        f"SALIR: {salir}, vender las dos patas.",
        "Lo validado: el radar elige lo que se mueve. NO que el straddle pague:",
        "si la volatilidad ya esta cara, comprar opciones pierde en promedio.",
    ])


def ya_avisada(A, moneda, t):
    """Misma regla que `desolapar()`: no se repite una moneda a menos de 4h − 5 min."""
    from medir import H, TOLERANCIA
    prev = A[A["moneda"] == moneda]["ts"]
    return (not prev.empty) and (t - prev.max()) < pd.Timedelta(hours=H) - TOLERANCIA


def elegidos(D):
    """De la corrida del radar `D`, las monedas con opciones que entran en el top-K de
    los 46 (`medir_prima.elegir`), con su puesto y su actividad para el mensaje."""
    from medir_prima import elegir
    from medir import UNIVERSO_PRE
    E = elegir(D)
    E = E[E["elegido"]]
    P = D[D["symbol"].isin(UNIVERSO_PRE)].sort_values("n_surge", ascending=False,
                                                      kind="mergesort")
    rank = {s: i + 1 for i, s in enumerate(P["symbol"])}
    return [(r.moneda, rank[r.symbol], float(r.n_surge)) for r in E.itertuples()]


def _sanear(e):
    """La misma regex que `radar._sin_token`: la URL de Telegram lleva el token adentro y
    el log de Actions es publico (asi se filtro el 2026-08-22). Copiada y no importada
    para que funcione aunque haya fallado el import de `radar/`."""
    return re.sub(r"bot\d{6,12}:[A-Za-z0-9_-]{30,}", "bot***", str(e))


def mandar(texto):
    """Telegram en texto plano. Nunca imprimir la excepcion cruda: lleva el token."""
    import requests
    _sin_token = _sanear
    tok, chat = os.environ.get("TELEGRAM_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not tok or not chat:
        print("  (sin TELEGRAM_TOKEN/TELEGRAM_CHAT_ID: no se envio)")
        return False
    try:
        r = requests.post(f"https://api.telegram.org/bot{tok}/sendMessage", timeout=15,
                          json={"chat_id": chat, "text": texto})
        r.raise_for_status()
        return True
    except Exception as e:
        print(f"  telegram error: {_sin_token(e)}")
        return False


def aviso(ahora, ver=False):
    import medir_prima                       # pone radar/ en el path
    from medir import bajar
    if not os.environ.get("SUPABASE_KEY"):
        print("aviso: sin SUPABASE_KEY, no se puede leer la corrida del radar"); return
    D = bajar((ahora - pd.Timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    if D.empty:
        print("aviso: sin corridas del radar en la ultima hora"); return
    D["run_at"] = pd.to_datetime(D["run_at"], utc=True, format="mixed")
    t = D["run_at"].max()
    if ahora - t > FRESCA:
        print(f"aviso: la ultima corrida del radar es de {t:%H:%M} UTC, vieja; no se avisa")
        return
    D = D[D["run_at"] == t]
    E = elegidos(D)
    if not E:
        print(f"aviso: sin elegidos con opciones en la corrida de {t:%H:%M} UTC")
        return
    F = medir_prima.fotos()
    A = (pd.read_csv(AVISOS, parse_dates=["ts"]) if os.path.exists(AVISOS)
         else pd.DataFrame(columns=["ts", "moneda", "venue", "vence", "straddle_pct",
                                    "subyacente"]))
    if not A.empty:
        A["ts"] = pd.to_datetime(A["ts"], utc=True)
    nuevos = []
    for moneda, rank, ns in E:
        if ya_avisada(A, moneda, t):
            print(f"aviso: {moneda} ya se aviso hace menos de 4h; no se repite"); continue
        f = F[(F["moneda"] == moneda) & ((F["ts"] - t).abs() <= medir_prima.VENTANA)]
        if f.empty:
            print(f"aviso: {moneda} elegida pero sin foto con precio; no se avisa"); continue
        f = f.iloc[-1]
        txt = texto_aviso(moneda, rank, ns, f, t)
        print("\n" + txt + "\n")
        if not ver and mandar(txt):
            nuevos.append(dict(ts=t, moneda=moneda, venue=f["venue"], vence=f["vence"],
                               straddle_pct=f["straddle_pct"], subyacente=f["subyacente"]))
    if nuevos:
        N = pd.DataFrame(nuevos)
        A = N if A.empty else pd.concat([A, N], ignore_index=True)
        A["ts"] = pd.to_datetime(A["ts"], utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        A.to_csv(AVISOS, index=False)
        print(f"aviso: {len(nuevos)} mandado(s), guardado en avisos.csv")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ver", action="store_true", help="imprime sin escribir")
    ap.add_argument("--aviso", action="store_true",
                    help="si el radar eligio BTC/ETH/SOL, avisar el straddle (SIN VALIDAR)")
    a = ap.parse_args()

    ahora = pd.Timestamp.now(tz="UTC")
    # Al minuto, sin segundos: el apareo con las barras del radar se hace por cercania
    # de tiempo, no por igualdad exacta, y los segundos solo ensucian el CSV.
    ts = ahora.floor("min").tz_localize(None)
    print(f"prima_radar — {ts:%Y-%m-%d %H:%M} UTC"
          f"{'  (solo mirar, no escribe)' if a.ver else ''}\n", flush=True)

    nuevas, fotos = 0, 0
    for m in cadena.MONEDAS:
        C = cadena.bajar(m, ahora)
        if C.empty:
            print(f"  {m:5} sin cadena", flush=True)
            continue
        filas = []
        for v in ("bybit", "okx", "okx_um"):
            f = foto(C, v)
            if f is None:
                continue
            fotos += 1
            filas.append(dict(ts=ts, moneda=m, venue=v, **f))
            sp = f["straddle_pct"]
            print(f"  {m:5} {v:6} {f['vence']} ({f['dias']:5.2f}d)  "
                  f"iv_atm {f['iv_atm']:6.2f}%   straddle "
                  f"{('%6.2f%%' % sp) if sp == sp else '   n/d'}   "
                  f"spread_iv {f['spread_iv']:5.2f}   iv_30d {f['iv_atm_30d']:6.2f}%", flush=True)
        if filas and not a.ver:
            n, _ = guardar(m, filas)
            nuevas += n

    print(f"\n{fotos} fotos, {nuevas} filas nuevas", flush=True)

    # El aviso va DESPUES de guardar y no puede tumbar la foto: la foto es el dato del
    # test, el aviso es solo un mensaje. Un error aca se imprime saneado y se sigue.
    if a.aviso and fotos:
        try:
            aviso(ahora, ver=a.ver)
        except Exception as e:
            print(f"aviso: fallo ({type(e).__name__}: {_sanear(e)}); la foto quedo guardada",
                  flush=True)

    # Mismo criterio que `juntar_skew.py`: quedar en verde sin guardar nada es la forma
    # en que esto se muere sin que nadie se entere.
    if fotos == 0:
        print("\nFATAL: ninguna moneda devolvio un vencimiento corto utilizable.",
              file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

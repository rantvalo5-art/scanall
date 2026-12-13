"""
LA PRIMA DEL RADAR, HACIA ATRAS — `banco/PREREGISTRO_SKEW_HIST.md`, en un comando.

    python -u banco/skew_hist.py --contar     # lo unico que se corre antes de (C)
    python -u banco/skew_hist.py              # (C) -> (P) -> (S) -> (O), con cortes

La pregunta (fijada el 2026-12-11, antes de bajar un dato):

    Cuando el radar pone a BTC/ETH/SOL en el top-8, ¿se mueve en 4h MAS de lo que cobraba
    la opcion (la implicita de Deribit llevada a 4h), comparado con los no elegidos?

`--contar` baja las velas de 1h de los 46 (para el n_surge, que solo usa velas ANTERIORES a
cada barra) y los trades de opciones de la hora previa a cada barra, y cuenta: barras,
elegidos de los tres, trades que pasan el filtro de vencimiento y de dinero. NO lee la
columna `iv` ni baja ningun precio de 1m. No hay nada que interpretar en su salida.

LO QUE ESTE SCRIPT FIJA Y EL PREREGISTRO NO DECIA. Escrito el 2026-12-12, con el
preregistro mergeado y ningun dato bajado:

  1. ELEGIBILIDAD, copiada de `radar/radar.py` (`features` + `universo`): un par entra al
     ranking de la barra t si su ultima vela cerrada es la de t-1h (opero esa hora), tiene
     `atr_base`, `med_n` y `med_q` > 0 (hacen falta 743 velas previas) y volumen de 24h
     >= 5e6 USDT (`--vol-min` del cron). El top-200 por volumen del cron NO se replica:
     es el ranking de cada dia y los 46 lo pasan siempre en la practica.
  2. EMPATES en n_surge: se ordena con mergesort sobre los simbolos en orden alfabetico.
  3. LA BARRA DE CADA SEMANA ISO es la de `t`. Una barra del domingo 20:00 cuenta en esa
     semana aunque su horizonte termine el lunes.
  4. (O) se mide sobre las mismas barras utiles de (S), con la media de los elegidos de
     cada barra, y la semana como unidad. El bootstrap de (S) y (O) remuestrea semanas
     (bloques semanales), una cola: p = fraccion de medias remuestreadas <= 0.
  5. (S)4 "sin la moneda que mas aporta": se recalcula la media semanal de d sacando cada
     moneda por turno (sus filas, elegidas o no); la que mas aporta es la que deja la
     media MAS BAJA, y esa media tiene que ser > 0.
  6. Instrumentos: BTC-*, ETH-* (currency BTC/ETH) y SOL_USDC-* (currency USDC). El
     vencimiento de Deribit es a las 08:00 UTC del dia del nombre. Un strike "212d5" es
     212,5.
  7. La ventana [t-60min, t) se pide con end_timestamp = t-1 ms.
"""
import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "radar"))
from medir import UNIVERSO_PRE, K, H, Z  # noqa: E402

# ── fijado en el preregistro ─────────────────────────────────────────────────────────
DESDE = pd.Timestamp("2024-11-25 00:00", tz="UTC")
HASTA = pd.Timestamp("2026-10-07 16:00", tz="UTC")      # ultima barra; su 4h cierra 20:00
MONEDAS = {"BTC": ("BTC", "BTC-"), "ETH": ("ETH", "ETH-"), "SOL": ("USDC", "SOL_USDC-")}
VENTANA_MS = 60 * 60 * 1000
VENC_MIN = pd.Timedelta(hours=8)
VENC_MAX = pd.Timedelta(days=8)
BANDA = 0.025
MIN_TRADES = 3
COSTO = 0.104
COSTO_ALT = 0.20                     # solo descriptivo
REPS = 5000
P_MAX = 0.025
FRAC_SEM = 0.60

# ── copiado de radar/radar.py ────────────────────────────────────────────────────────
VENTANA_MED = 168
ATR_BASE_H = 720
VOL_MIN = 5e6

SPOT = os.environ.get("BINANCE_SPOT", "https://data-api.binance.vision")
DERIBIT = "https://history.deribit.com/api/v2/public/get_last_trades_by_currency_and_time"
CACHE = os.path.join(HERE, ".deribit_cache")
HORA = 3600 * 1000


def _get(url, params, intentos=6):
    for i in range(intentos):
        try:
            r = requests.get(url, params=params, timeout=30)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (418, 429) or r.status_code >= 500:
                time.sleep(2 ** i)
                continue
            raise RuntimeError(f"HTTP {r.status_code} {r.text[:200]}")
        except requests.RequestException:
            time.sleep(1 + 2 ** i)
    raise RuntimeError(f"sin respuesta: {url} {params}")


def _guardar(df, ruta):
    tmp = ruta + ".tmp"
    df.to_csv(tmp, index=False)
    os.replace(tmp, ruta)


def barras_fijas():
    return pd.date_range(DESDE, HASTA, freq=f"{H}h")


# ───────────────────────────── el radar en cada barra ───────────────────────────────
def velas_1h(sym):
    """Velas de 1h desde 800h antes de DESDE hasta HASTA, cacheadas."""
    ruta = os.path.join(CACHE, f"k1h_{sym}.csv")
    if os.path.exists(ruta):
        return pd.read_csv(ruta)
    a = int((DESDE - pd.Timedelta(hours=800)).timestamp() * 1000)
    fin = int(HASTA.timestamp() * 1000)
    filas, c = [], a
    while c < fin:
        d = _get(f"{SPOT}/api/v3/klines", {"symbol": sym, "interval": "1h", "startTime": c,
                                            "endTime": fin, "limit": 1000})
        if not d:
            break
        filas += [(int(x[0]), float(x[2]), float(x[3]), float(x[4]), float(x[7]),
                   float(x[8])) for x in d]
        c = int(d[-1][0]) + HORA
    df = pd.DataFrame(filas, columns=["t", "h", "l", "c", "qv", "nt"])
    _guardar(df, ruta)
    return df


def surge(df):
    """n_surge y los filtros de `features`, en cada vela. Ventanas por CONTEO de velas,
    como hace `features` sobre las ultimas 999."""
    atr = ((df.h - df.l) / df.c).rolling(24).mean()
    atr_base = atr.rolling(ATR_BASE_H).median()
    med_n = df.nt.rolling(VENTANA_MED).median()
    med_q = df.qv.rolling(VENTANA_MED).median()
    ok = (atr_base > 0) & (med_n > 0) & (med_q > 0) & (df.qv.rolling(24).sum() >= VOL_MIN)
    # la vela que abre en t-1h es la ultima cerrada en la barra t
    return pd.DataFrame({"t": df.t + HORA, "n_surge": df.nt / med_n})[ok.to_numpy()]


def elegidos():
    """Por barra y por moneda de las tres: si el radar la tenia en el top-8 de los 46."""
    T = set(int(x.timestamp() * 1000) for x in barras_fijas())
    syms = sorted(UNIVERSO_PRE)
    with ThreadPoolExecutor(6) as ex:
        velas = dict(zip(syms, ex.map(velas_1h, syms)))
    S = []
    for s in syms:
        x = surge(velas[s])
        x = x[x.t.isin(T)]
        S.append(x.assign(symbol=s))
    S = pd.concat(S, ignore_index=True)
    S = S.sort_values(["t", "symbol"], kind="mergesort")
    S = S.sort_values(["t", "n_surge"], ascending=[True, False], kind="mergesort")
    S["rank"] = S.groupby("t").cumcount()
    S["elegido"] = S["rank"] < K
    E = S[S.symbol.isin([f"{m}USDT" for m in MONEDAS])].copy()
    E["moneda"] = E.symbol.str[:-4]
    return E[["t", "moneda", "elegido", "n_surge"]].reset_index(drop=True), S


# ───────────────────────────── la implicita, de Deribit ─────────────────────────────
def _trades_ventana(cur, t):
    filas, start, b = [], t - VENTANA_MS, t - 1
    while True:
        r = _get(DERIBIT, {"currency": cur, "kind": "option", "start_timestamp": start,
                           "end_timestamp": b, "count": 1000, "sorting": "asc"})["result"]
        tr = r["trades"]
        filas += [(t, x["timestamp"], x["instrument_name"], x["index_price"], x.get("iv"))
                  for x in tr]
        if not r.get("has_more") or not tr:
            return filas
        start = tr[-1]["timestamp"] + 1


def trades(moneda, ts):
    """Trades de la hora previa a cada barra, cacheados por mes. Columnas: barra, ts,
    instrumento, index, iv. Las ventanas vacias tambien quedan registradas."""
    cur, pref = MONEDAS[moneda]
    out = []
    for mes, grupo in pd.Series(ts).groupby(
            pd.to_datetime(pd.Series(ts), unit="ms", utc=True).dt.strftime("%Y-%m")):
        ruta = os.path.join(CACHE, f"opc_{moneda}_{mes}.csv")
        hechas = os.path.join(CACHE, f"opc_{moneda}_{mes}.hechas")
        if os.path.exists(ruta) and os.path.exists(hechas):
            with open(hechas) as f:
                if set(int(x) for x in f.read().split()) >= set(grupo):
                    out.append(pd.read_csv(ruta))
                    continue
        with ThreadPoolExecutor(4) as ex:
            res = list(ex.map(lambda t: _trades_ventana(cur, int(t)), grupo))
        df = pd.DataFrame([f for r in res for f in r],
                          columns=["barra", "ts", "inst", "index", "iv"])
        df = df[df.inst.str.startswith(pref)]
        _guardar(df, ruta)
        with open(hechas + ".tmp", "w") as f:
            f.write(" ".join(str(int(t)) for t in grupo))
        os.replace(hechas + ".tmp", hechas)
        print(f"  {moneda} {mes}: {len(grupo)} ventanas, {len(df)} trades", flush=True)
        out.append(df)
    return pd.concat(out, ignore_index=True)


def filtrar(df):
    """Vencimiento - t en [8h, 8d] y |ln(K/index)| <= 0,025. De `iv` solo mira que exista
    (un trade sin iv no cuenta para el minimo de 3), nunca su valor."""
    df = df[df["iv"].notna()]
    if df.empty:
        return df
    p = df.inst.str.split("-", expand=True)
    venc = pd.to_datetime(p[1], format="%d%b%y", utc=True) + pd.Timedelta(hours=8)
    k = p[2].str.replace("d", ".", regex=False).astype(float)
    falta = venc - pd.to_datetime(df.barra, unit="ms", utc=True)
    ok = ((falta >= VENC_MIN) & (falta <= VENC_MAX)
          & (np.log(k / df["index"]).abs() <= BANDA))
    return df[ok.to_numpy()]


# ───────────────────────────── precios (solo modo completo) ──────────────────────────
def precio(sym, ms):
    """Close del minuto que contiene ms (el mismo criterio que `medir_prima.precio`)."""
    ms -= ms % 60000
    d = _get(f"{SPOT}/api/v3/klines", {"symbol": sym, "interval": "1m", "startTime": ms,
                                        "limit": 1})
    return float(d[0][4]) if d and int(d[0][0]) == ms else np.nan


def precios(moneda, ts):
    ruta = os.path.join(CACHE, f"p1m_{moneda}.csv")
    P = pd.read_csv(ruta) if os.path.exists(ruta) else pd.DataFrame(columns=["t", "p"])
    falta = sorted(set(ts) - set(P.t.astype("int64")))
    if falta:
        with ThreadPoolExecutor(8) as ex:
            v = list(ex.map(lambda t: precio(f"{moneda}USDT", int(t)), falta))
        nuevos = pd.DataFrame({"t": falta, "p": v}).dropna()
        P = pd.concat([P, nuevos], ignore_index=True)
        _guardar(P, ruta)
    return dict(zip(P.t.astype("int64"), P.p.astype(float)))


# ───────────────────────────── el analisis (puro, testeable) ────────────────────────
def semanas(serie_por_barra):
    """Media por semana ISO de una serie indexada por t (ms)."""
    t = pd.to_datetime(pd.Series(serie_por_barra.index, index=serie_por_barra.index),
                       unit="ms", utc=True)
    iso = t.dt.isocalendar()
    clave = iso["year"].astype(str) + "-W" + iso["week"].astype(str).str.zfill(2)
    return serie_por_barra.groupby(clave.to_numpy()).mean()


def boot_p(v, seed=0):
    rng = np.random.default_rng(seed)
    v = np.asarray(v, dtype=float)
    medias = v[rng.integers(0, len(v), (REPS, len(v)))].mean(1)
    return float((medias <= 0).mean())


def mde(w):
    return Z * float(w.std(ddof=1)) / np.sqrt(len(w)) if len(w) > 1 else np.inf


def por_barra(F, col):
    """Elegidos menos no elegidos de la misma barra, solo barras con los dos grupos."""
    g = F.groupby(["t", "elegido"])[col].mean().unstack()
    if True not in g or False not in g:
        return pd.Series(dtype=float)
    return (g[True] - g[False]).dropna()


def analizar(F, out=print):
    """F: una fila por (t, moneda) con IV, con columnas t, moneda, elegido, absr, p4.
    Devuelve el veredicto ('C', 'P', 'S', 'O' = donde corto; 'PASA' = paso todo)."""
    F = F.copy()
    F["exceso"] = F["absr"] - F["p4"]
    d = por_barra(F, "exceso")
    utiles = d.index
    F = F[F.t.isin(utiles)]
    wd = semanas(d)

    out("=" * 72)
    out("(C) POTENCIA — antes de mirar ningun signo")
    out("=" * 72)
    m = mde(wd)
    out(f"barras utiles {len(d)}   semanas {len(wd)}   sd semanal {wd.std(ddof=1):.4f}%   "
        f"MDE {m:.4f}%   costo {COSTO:.3f}%")
    if not m <= COSTO:
        out("\nNO SE PUDO MEDIR: el MDE supera el costo. El dato historico no crece: no se "
            "reabre.")
        return "C"

    out("\n" + "=" * 72)
    out("(P) PREMISA — el filo de magnitud en BTC/ETH/SOL")
    out("=" * 72)
    wr = semanas(por_barra(F, "absr"))
    mr = mde(wr)
    out(f"d|r| media semanal {wr.mean():+.4f}%   su MDE {mr:.4f}%")
    if not wr.mean() > mr:
        out("\nLA PREMISA FALLA: el radar no separa magnitud en estos tres. El signo NO se "
            "mira.")
        return "P"

    out("\n" + "=" * 72)
    out("(S) EL SIGNO — elegido - no elegido, exceso sobre la prima justa a 4h")
    out("=" * 72)
    p = boot_p(wd.to_numpy())
    frac = float((wd > 0).mean())
    sin_mejor = float(wd.drop(wd.idxmax()).mean())
    sin_moneda = {}
    for mon in sorted(F.moneda.unique()):
        w = semanas(por_barra(F[F.moneda != mon], "exceso"))
        sin_moneda[mon] = float(w.mean()) if len(w) else np.nan
    peor = min(sin_moneda, key=lambda k_: sin_moneda[k_])
    s = [wd.mean() > 0 and p < P_MAX, frac >= FRAC_SEM, sin_mejor > 0,
         sin_moneda[peor] > 0]
    out(f"1. media semanal {wd.mean():+.4f}%   p bloques {p:.4f}   "
        f"{'PASA' if s[0] else 'NO'}")
    out(f"2. semanas > 0: {100 * frac:.1f}%   {'PASA' if s[1] else 'NO'}")
    out(f"3. sin la mejor semana: {sin_mejor:+.4f}%   {'PASA' if s[2] else 'NO'}")
    out(f"4. sin {peor} (la que mas aporta): {sin_moneda[peor]:+.4f}%   "
        f"{'PASA' if s[3] else 'NO'}   (todas: "
        + ", ".join(f"sin {k_} {v:+.4f}" for k_, v in sin_moneda.items()) + ")")
    _descriptivo(F, out)
    if not all(s):
        out("\n(S) NO PASA: el radar no elige mejor que no elegir contra la implicita. Se "
            "cierra la familia en historico.")
        return "S"

    out("\n" + "=" * 72)
    out("(O) OPERABLE — ¿el straddle del elegido gana neto?")
    out("=" * 72)
    el = F[F.elegido].groupby("t")["exceso"].mean()
    for costo, gate in ((COSTO, True), (COSTO_ALT, False)):
        wo = semanas(el - costo)
        po = boot_p(wo.to_numpy())
        fo = float((wo > 0).mean())
        ok = wo.mean() > 0 and po < P_MAX and fo >= FRAC_SEM
        out(f"costo {costo:.3f}%: media semanal {wo.mean():+.4f}%   p bloques {po:.4f}   "
            f"semanas > 0 {100 * fo:.1f}%   "
            + (("PASA" if ok else "NO") if gate else "(descriptivo)"))
        if gate:
            veredicto = "PASA" if ok else "O"
    if veredicto == "O":
        out("\n(O) NO PASA: el radar sabe, pero la opcion ya lo cobra.")
    else:
        out("\nPASA (S) y (O). No es un negocio todavia: ver §6 (paper con fills reales).")
    return veredicto


def _descriptivo(F, out):
    out("\n-- descriptivo, sin compuerta --")
    F = F.assign(anio=pd.to_datetime(F.t, unit="ms", utc=True).dt.year)
    out("barras utiles por moneda y anio:\n"
        + F.groupby(["moneda", "anio"]).t.nunique().unstack(fill_value=0).to_string())
    g = F.groupby("elegido")["exceso"].mean()
    out(f"exceso medio: elegidos {g.get(True, np.nan):+.4f}%   "
        f"no elegidos {g.get(False, np.nan):+.4f}%")


# ───────────────────────────── main ─────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description="La prima del radar hacia atras (SKEW_HIST)")
    ap.add_argument("--contar", action="store_true",
                    help="solo barras, elegidos y trades por ventana: sin IV ni precios")
    a = ap.parse_args()
    os.makedirs(CACHE, exist_ok=True)

    print("velas de 1h de los 46 y n_surge...", flush=True)
    E, S = elegidos()
    nb = len(barras_fijas())
    print(f"barras fijadas {nb}   con ranking {S.t.nunique()}   "
          f"pares por barra (mediana) {S.groupby('t').size().median():.0f}")
    print(E.groupby("moneda").agg(barras=("t", "size"), elegida=("elegido", "sum"))
          .to_string())

    ts = sorted(set(int(x.timestamp() * 1000) for x in barras_fijas()))
    filas = []
    for mon in MONEDAS:
        print(f"opciones {mon}...", flush=True)
        T = filtrar(trades(mon, ts))
        n = T.groupby("barra").size().reindex(ts, fill_value=0)
        if a.contar:
            print(f"{mon}: ventanas {len(n)}   con >= {MIN_TRADES} trades utiles "
                  f"{int((n >= MIN_TRADES).sum())} ({100 * (n >= MIN_TRADES).mean():.1f}%)   "
                  f"trades utiles por ventana (mediana) {n.median():.0f}")
            filas.append(pd.DataFrame({"t": n.index, "moneda": mon,
                                       "con_iv": (n >= MIN_TRADES).to_numpy()}))
            continue
        iv = T.groupby("barra")["iv"].agg(["median", "size"])
        iv = iv[iv["size"] >= MIN_TRADES]["median"]
        filas.append(pd.DataFrame({"t": iv.index.astype("int64"), "moneda": mon,
                                   "iv": iv.to_numpy()}))
    X = pd.concat(filas, ignore_index=True)

    if a.contar:
        C = E.merge(X, on=["t", "moneda"])
        C = C[C.con_iv]
        g = C.groupby("t").elegido.agg(["any", "all"])
        u = g[g["any"] & ~g["all"]].index
        print(f"\nbarras utiles (>= 1 elegido y >= 1 no elegido, los dos con >= "
              f"{MIN_TRADES} trades): {len(u)}")
        print(f"semanas ISO con alguna barra util: {semanas(pd.Series(1, index=u)).size}")
        print("\nNo se leyo ninguna IV ni se bajo ningun precio de 1m. Nada que interpretar.")
        return

    F = E.merge(X, on=["t", "moneda"])
    # recien aca, precios
    print("precios de 1m en t y t+4h...", flush=True)
    paso = H * HORA
    for mon in MONEDAS:
        sel = F.moneda == mon
        p = precios(mon, sorted(set(F.loc[sel, "t"]) | set(F.loc[sel, "t"] + paso)))
        F.loc[sel, "s0"] = F.loc[sel, "t"].map(p)
        F.loc[sel, "s1"] = (F.loc[sel, "t"] + paso).map(p)
    F = F.dropna(subset=["s0", "s1"])
    F["absr"] = (F.s1 / F.s0 - 1).abs() * 100
    F["p4"] = 100 * np.sqrt(2 / np.pi) * (F.iv / 100) * np.sqrt(H / 8760)
    print("\ncobertura de IV por moneda (barras con IV / barras con ranking):")
    for mon in MONEDAS:
        print(f"  {mon}: {int((F.moneda == mon).sum())} / {int((E.moneda == mon).sum())}")
    print(f"\nveredicto: {analizar(F)}")


if __name__ == "__main__":
    main()

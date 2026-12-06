"""
Job separado de tracking de outcomes.
Lee filas de screener_outcomes con outcomes incompletos y completa los precios
a 15min, 1h, 4h, 24h post-alerta + máximos/mínimos en esas ventanas.

Diseño:
- Corre en su propio workflow cada N minutos (ver outcomes.yml).
- Una alerta se considera "completa" cuando ya pasaron 24h desde alerted_at.
- Actualizamos todos los checkpoints que ya vencieron en cada run.
- Procesamos en batches para no saturar Binance ni Supabase.
- Auto-purge de filas viejas (>RETENTION_DAYS).
"""

import json
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path

import pandas as pd
import requests

# ── Carga de configuración ────────────────────────────────────────────────────
CONFIG_PATH = Path(__file__).parent / "config.json"
if not CONFIG_PATH.exists():
    raise SystemExit(f"FATAL: config.json no encontrado en {CONFIG_PATH}")

try:
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        CONFIG = json.load(f)
except json.JSONDecodeError as e:
    raise SystemExit(f"FATAL: config.json tiene JSON inválido: {e}")

def _cfg(section, key):
    try:
        return CONFIG[section][key]
    except KeyError:
        raise SystemExit(f"FATAL: config.json no tiene {section}.{key}")

OUTCOMES_ENABLED   = _cfg("outcomes", "ENABLED")
BATCH_SIZE         = _cfg("outcomes", "BATCH_SIZE")
RETENTION_DAYS     = _cfg("outcomes", "RETENTION_DAYS")

# ── Variables de entorno ──────────────────────────────────────────────────────
SUPABASE_KEY = os.environ["SUPABASE_KEY"]
SUPABASE_URL = "https://ecgdswroygkfckkaguxp.supabase.co"


def _sb_headers():
    return {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "return=minimal",
    }


def fetch_pending_outcomes():
    """Trae alertas que aún no están completas Y que tienen al menos un checkpoint
    sin llenar (price_15m/1h/4h/24h). El filtro OR evita que una alerta procesada
    parcialmente bloquee la cola hasta que cumpla 24h."""
    try:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/daytrader_outcomes",
            headers={**_sb_headers(), "Prefer": ""},
            params={
                "select": "id,alerted_at,symbol,entry_price,price_15m,price_1h,price_4h,price_24h,outcomes_complete",
                "outcomes_complete": "eq.false",
                "or": "(price_15m.is.null,price_1h.is.null,price_4h.is.null,price_24h.is.null)",
                "order": "alerted_at.asc",
                "limit": str(BATCH_SIZE),
            },
            timeout=15,
        )
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"fetch_pending_outcomes error: {e}")
        return []


def get_klines_range(symbol, start_ms, end_ms, interval="1m"):
    """Obtiene klines en un rango específico. interval=1m da el detalle más fino
    para calcular precios exactos en checkpoints y máximos/mínimos intermedios.
    Binance limita a 1000 klines por request — para 24h en 1m son 1440, así que
    en algunos casos hay que paginar."""
    all_klines = []
    cursor = start_ms
    while cursor < end_ms:
        try:
            r = requests.get(
                "https://data-api.binance.vision/api/v3/klines",
                params={
                    "symbol": symbol,
                    "interval": interval,
                    "startTime": cursor,
                    "endTime": end_ms,
                    "limit": 1000,
                },
                timeout=10,
            )
            r.raise_for_status()
            data = r.json()
            if not data:
                break
            all_klines.extend(data)
            # Avanzo al siguiente ms después de la última vela recibida
            last_close_time = int(data[-1][6])
            cursor = last_close_time + 1
            if len(data) < 1000:
                break
        except Exception as e:
            print(f"  get_klines_range {symbol} error: {e}")
            break
    return all_klines


def price_at(klines, target_ms):
    """Devuelve el close de la vela que contiene target_ms, o None si no hay datos."""
    for k in klines:
        open_time = int(k[0])
        close_time = int(k[6])
        if open_time <= target_ms <= close_time:
            return float(k[4])  # close
    # Fallback: la vela más cercana después del target
    for k in klines:
        if int(k[0]) > target_ms:
            return float(k[4])
    return None


REGLA_OBJ_PCT = 1.0     # PREREGISTRO_REGLA_SALIDA.md §2: un solo par, fijado antes del dato.
REGLA_STOP_PCT = 1.0    # No barrer (§5).


def regla_salida(klines, alerted_ms, entrada):
    """La regla de PREREGISTRO_REGLA_SALIDA.md §2, tal cual: objetivo +1 %, stop -1 %,
    sobre las velas de 1m que ABREN en (alerted_at, alerted_at + 4h]. La vela de la
    entrada queda afuera: su high puede ser anterior al alerta. Si en una vela tocan los
    dos, cuenta como stop. Devuelve (retorno BRUTO en %, 'obj' | 'stop' | '4h'), o None
    si al camino le faltan velas: con el camino incompleto el valor seria otro numero."""
    fin_ms = alerted_ms + 4 * 3600 * 1000
    camino = sorted((k for k in klines if alerted_ms < int(k[0]) <= fin_ms),
                    key=lambda k: int(k[0]))
    # 4h de 1m son ~240 velas; se exige que llegue al final y que no falten huecos grandes
    # (un get_klines_range cortado por error devuelve un prefijo sin avisar)
    if not camino or int(camino[-1][0]) < fin_ms - 2 * 60000 or len(camino) < 230:
        return None
    obj = entrada * (1 + REGLA_OBJ_PCT / 100)
    stop = entrada * (1 - REGLA_STOP_PCT / 100)
    for k in camino:
        if float(k[3]) <= stop:
            return -REGLA_STOP_PCT, "stop"
        if float(k[2]) >= obj:
            return REGLA_OBJ_PCT, "obj"
    return round((float(camino[-1][4]) / entrada - 1) * 100, 6), "4h"


def compute_outcomes(row):
    """Calcula los checkpoints que correspondan según cuánto tiempo pasó desde alerted_at."""
    alerted = datetime.fromisoformat(row["alerted_at"].replace("Z", "+00:00"))
    now = datetime.now(timezone.utc)
    elapsed = now - alerted

    alerted_ms = int(alerted.timestamp() * 1000)
    now_ms = int(now.timestamp() * 1000)

    # Solo descargo desde alerted hasta el min(now, alerted+24h) para no traer de más
    end_window_ms = int((alerted + timedelta(hours=24)).timestamp() * 1000)
    end_ms = min(now_ms, end_window_ms)

    klines = get_klines_range(row["symbol"], alerted_ms, end_ms, interval="1m")
    if not klines:
        return None

    update = {}

    # Checkpoints
    checkpoints = [
        ("price_15m", timedelta(minutes=15)),
        ("price_1h",  timedelta(hours=1)),
        ("price_4h",  timedelta(hours=4)),
        ("price_24h", timedelta(hours=24)),
    ]
    for col, delta in checkpoints:
        # Solo lo seteamos si:
        # 1) ya pasó suficiente tiempo
        # 2) todavía no estaba seteado
        target = alerted + delta
        if now < target:
            continue
        if row.get(col) is not None:
            continue
        target_ms = int(target.timestamp() * 1000)
        p = price_at(klines, target_ms)
        if p is not None:
            update[col] = p

    # Máximos/mínimos en ventanas
    # Considera todas las velas hasta now, dentro de las primeras 4h y 24h respectivamente
    four_h_end_ms   = int((alerted + timedelta(hours=4)).timestamp()  * 1000)
    twentyfour_end_ms = int((alerted + timedelta(hours=24)).timestamp() * 1000)

    klines_4h  = [k for k in klines if int(k[0]) <= four_h_end_ms]
    klines_24h = [k for k in klines if int(k[0]) <= twentyfour_end_ms]

    if klines_4h:
        # CUANDO ocurre cada extremo, no solo cuanto vale. Ver PREREGISTRO_SALIDA.md:
        # `dt_vivo.py` midio MFE +3,31% contra MAE -3,62% (asimetria 0,91) y un cierre de
        # -1,63%. Con el max y el min solos NO se puede saber cual llego PRIMERO, y de eso
        # depende que una regla de salida pueda cobrar algo o no pueda nada. Las velas son
        # de 1m y ya estan en memoria: no hay request extra ni costo.
        kh = max(klines_4h, key=lambda k: float(k[2]))
        kl = min(klines_4h, key=lambda k: float(k[3]))
        update["max_high_4h"] = float(kh[2])
        update["min_low_4h"]  = float(kl[3])
        update["mfe_min_4h"]  = int((int(kh[0]) - alerted_ms) // 60000)
        update["mae_min_4h"]  = int((int(kl[0]) - alerted_ms) // 60000)
    if klines_24h:
        update["max_high_24h"] = max(float(k[2]) for k in klines_24h)
        update["min_low_24h"]  = min(float(k[3]) for k in klines_24h)

    # PREREGISTRO_REGLA_SALIDA.md §2-§3: se calcula UNA vez, en la corrida que llena
    # price_4h (que pasa una sola vez por fila y solo con las 4h cumplidas). Asi no hace
    # falta leer la columna nueva en fetch_pending_outcomes — si el ALTER todavia no
    # corrio, ese select romperia el fetch entero — y las filas que ya tenian price_4h no
    # se rellenan hacia atras (§5).
    if "price_4h" in update and row.get("entry_price"):
        regla = regla_salida(klines, alerted_ms, float(row["entry_price"]))
        if regla is not None:
            update["regla_ret_4h"], update["regla_fin_4h"] = regla

    # Completo cuando: (a) los 4 checkpoints están llenos (combinando lo que ya estaba
    # con lo que esta corrida acaba de calcular), o (b) ya pasaron 24h y nos rendimos.
    # Bug fix: antes solo chequeaba (b), lo que dejaba filas con todos los precios llenos
    # pero outcomes_complete=false invisibles para el query (que filtra rows con algún null),
    # y a la vez marcaba complete=true con precios faltantes apenas pasaban 24h.
    price_cols = ["price_15m", "price_1h", "price_4h", "price_24h"]
    final_prices = {c: update.get(c, row.get(c)) for c in price_cols}
    all_filled = all(v is not None for v in final_prices.values())
    if all_filled or elapsed >= timedelta(hours=24):
        update["outcomes_complete"] = True

    update["last_updated"] = now.isoformat()

    return update if update else None


# Columnas nuevas de PREREGISTRO_SALIDA.md §2. Si todavia no existen en la tabla,
# PostgREST rechaza el PATCH ENTERO con un 400 y `patch_outcome` se lo come en su
# `except` — o sea que TODAS las filas dejarian de actualizarse mientras el workflow
# sigue saliendo verde en Actions. Ese modo de falla silencioso es peor que el bug que
# esto viene a arreglar, asi que se degrada solo: si el PATCH falla, se reintenta sin
# estas claves y se avisa UNA vez.
# Lo mismo para las de PREREGISTRO_REGLA_SALIDA.md §3, pero POR GRUPO: si solo faltan las
# de la regla, sacar tambien mfe/mae (que ya existen y estan midiendo) perderia dato bueno.
# Se prueba sacando un grupo por vez, en orden, hasta que el PATCH pase.
GRUPOS_OPCIONALES = (
    ("regla_ret_4h", "regla_fin_4h"),   # PREREGISTRO_REGLA_SALIDA.md
    ("mfe_min_4h", "mae_min_4h"),       # PREREGISTRO_SALIDA.md
)
CAMPOS_OPCIONALES = tuple(c for g in GRUPOS_OPCIONALES for c in g)
SQL_GRUPO = {
    GRUPOS_OPCIONALES[0]: "add column regla_ret_4h double precision, add column regla_fin_4h text",
    GRUPOS_OPCIONALES[1]: "add column mfe_min_4h int, add column mae_min_4h int",
}
_avisados = set()


def patch_outcome(row_id, update):
    """PATCH a Supabase para una sola fila, con degradado si faltan columnas nuevas."""
    def _patch(payload):
        r = requests.patch(
            f"{SUPABASE_URL}/rest/v1/daytrader_outcomes",
            headers=_sb_headers(),
            params={"id": f"eq.{row_id}"},
            json=payload,
            timeout=10,
        )
        r.raise_for_status()

    payload, sacados = dict(update), []
    try:
        _patch(payload)
        return
    except Exception as e:
        ultimo = e
    for grupo in GRUPOS_OPCIONALES:
        if not any(k in payload for k in grupo):
            continue
        payload = {k: v for k, v in payload.items() if k not in grupo}
        sacados.append(grupo)
        try:
            _patch(payload)
            break
        except Exception as e:
            ultimo = e
    else:
        print(f"  patch_outcome id={row_id} error: {ultimo}")
        return
    for grupo in sacados:
        if grupo not in _avisados:
            _avisados.add(grupo)
            print(f"  OJO: la tabla no acepta {list(grupo)} — se guarda el resto y se sigue.\n"
                  f"       El reloj del preregistro NO arranca hasta correr:\n"
                  f"       alter table daytrader_outcomes {SQL_GRUPO[grupo]};")


def purge_old():
    """Borra filas más viejas que RETENTION_DAYS.

    OJO ANTES DE BAJARLO. Esta tabla no es solo el tracker: es el dato del forward
    test del fade, la única hipótesis direccional viva del repo. `HANDOFF_CIERRE.md`
    preregistró tres fechas —2026-10-19, 2026-12-21 y 2027-12-13— y todas leen las
    alertas desde 2026-08-17. Con los 90 días que había acá, las del 17-ago se
    borraban el ~15-nov y los dos últimos chequeos se quedaban sin datos, en
    silencio y sin que nada fallara. De ahí los 550 días: cubren hasta el chequeo de
    2027-12-13 con margen.

    El costo medido el 2026-08-30: 14.593 filas para 67 días de alertas (~218/día,
    ~657 bytes de JSON por fila). A 550 días son ~120-165k filas, del orden de
    70-100 MB — cómodo contra los 500 MB del free tier de Supabase.

    Si hace falta bajarlo, primero hay que asegurar el dato en otro lado: el cache
    de `fade/evaluar.py` acumula y no pierde filas viejas, pero es local.
    """
    purge_before = (datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)).isoformat()
    try:
        r = requests.delete(
            f"{SUPABASE_URL}/rest/v1/daytrader_outcomes",
            headers=_sb_headers(),
            params={"alerted_at": f"lt.{purge_before}"},
            timeout=15,
        )
        r.raise_for_status()
        print(f"  purge: outcomes >{RETENTION_DAYS}d eliminados")
    except Exception as e:
        print(f"  purge error: {e}")


def main():
    if not OUTCOMES_ENABLED:
        print("outcomes.ENABLED = false — skipping")
        return

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    print(f"[{now_str}] Update outcomes — batch size {BATCH_SIZE}")

    pending = fetch_pending_outcomes()
    print(f"  {len(pending)} alertas pendientes")

    updated = 0
    completed = 0
    for row in pending:
        update = compute_outcomes(row)
        if not update:
            continue
        patch_outcome(row["id"], update)
        updated += 1
        if update.get("outcomes_complete"):
            completed += 1
        # Log conciso
        diffs = []
        for k in ("price_15m", "price_1h", "price_4h", "price_24h"):
            if k in update:
                p = update[k]
                ep = float(row["entry_price"])
                pct = (p / ep - 1) * 100 if ep else 0
                diffs.append(f"{k}={pct:+.2f}%")
        print(f"  {row['symbol']} ({row['id']}) → {' '.join(diffs) if diffs else 'min/max only'}"
              + (" [COMPLETE]" if update.get("outcomes_complete") else ""))

    purge_old()
    print(f"Done. Updated: {updated}, completed: {completed}")


if __name__ == "__main__":
    main()

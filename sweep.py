"""
sweep.py — Sweep sistemático de parámetros para backtest.py.

Uso:
    python sweep.py sweep_example.json
    python sweep.py sweep_example.json --top 15 --no-cleanup

Lee un sweep.json con la grilla de parámetros, genera configs temporales,
llama a backtest.py --variants por cada ventana temporal (en paralelo),
parsea los resultados, calcula una métrica objetivo única y emite un ranking
con robustez multi-ventana (columna std).

Clave de eficiencia: --variants descarga klines UNA vez y corre N configs encima.
Las ventanas se corren en paralelo (max_parallel_windows en sweep.json).
"""

import argparse
import concurrent.futures
import copy
import json
import os
import subprocess
import sys
import time
from itertools import product
from pathlib import Path
from statistics import mean, stdev


# ──────────────────────────────────────────────────────────────────────────────
# Métricas
# ──────────────────────────────────────────────────────────────────────────────

# Pesos del score. Un punto de precisión sobre el mercado vale lo mismo que uno de cobertura.
DEFAULT_WEIGHTS = {
    "quality": 0.5,                    # P(+3% en 4h) de los BEST, por encima de un par cualquiera
    "catch":   0.5,                    # subas ≥5% en 4h con aviso previo / todas las del universo
    "volume_overflow_penalty":   0.20,
    "volume_overflow_threshold": 25,   # avisos/día a partir de los cuales resta
    "volume_min":                10,   # por debajo, la precisión vale en proporción
}


def score_stats(s, weights):
    """Score de una config en una ventana, medido contra el MERCADO (backtest.market_summary),
    no contra sus propias alertas. 0 = no avisar nada o acertar como un par al azar."""
    w = {**DEFAULT_WEIGHTS, **weights}
    if not s["n"]:
        return 0.0
    exceso   = s["p_up"] - s["base_up"]
    exceso   = exceso if exceso == exceso else 0.0          # NaN: ningún aviso medible
    muestra  = min(1.0, s["per_day"] / max(1, w["volume_min"]))
    cob      = s["caught"] / s["events"] if s["events"] else 0.0
    tope     = max(1, w["volume_overflow_threshold"])
    overflow = max(0.0, s["per_day"] - tope) / tope
    return (w["quality"] * exceso * muestra + w["catch"] * cob
            - w["volume_overflow_penalty"] * overflow)


def market_path(out_json):
    """Archivo que backtest.py --variants deja al lado de las alertas."""
    return out_json.with_name(out_json.stem + "_market.json")


def promedio(filas):
    """Promedio entre ventanas; los NaN (ventana sin avisos) no entran en los porcentajes."""
    out = {}
    for k in filas[0]:
        xs = [f[k] for f in filas if f[k] == f[k]]
        out[k] = mean(xs) if xs else float("nan")
    return out


# ──────────────────────────────────────────────────────────────────────────────
# Generación de configs
# ──────────────────────────────────────────────────────────────────────────────

def set_nested(d, dotted_key, value):
    """Asigna d["section"]["KEY"] = value usando "section.KEY"."""
    section, _, key = dotted_key.partition(".")
    if key:
        d.setdefault(section, {})[key] = value
    else:
        d[section] = value


def _is_valid_combo(cfg):
    """Descarta combos donde STRONG_MIN_SCORE >= BEST_MIN_SCORE (STRONG bucket vacío)."""
    scoring = cfg.get("scoring", {})
    strong = scoring.get("STRONG_MIN_SCORE")
    best   = scoring.get("BEST_MIN_SCORE")
    if strong is not None and best is not None and strong >= best:
        return False
    return True


def generate_configs(base_cfg, params, out_dir, shard_i=None, shard_n=1):
    """Genera configs en out_dir/. Con shard_i/shard_n (0-indexed) solo escribe el shard indicado.
    La numeración cfg_NNNN es global para que múltiples shards no colisionen.
    Devuelve lista de (combo_dict, path) para el shard (o todos si shard_i is None)."""
    keys    = list(params.keys())
    values  = list(params.values())
    paths   = []
    skipped = 0
    i = 0  # índice global de combos válidos
    for vals in product(*values):
        combo = dict(zip(keys, vals))
        cfg   = copy.deepcopy(base_cfg)
        for k, v in combo.items():
            set_nested(cfg, k, v)
        if not _is_valid_combo(cfg):
            skipped += 1
            continue
        if shard_i is None or i % shard_n == shard_i:
            path = out_dir / f"cfg_{i:04d}.json"
            path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
            paths.append((combo, path))
        i += 1
    if skipped:
        print(f"  [sweep] {skipped} combos inválidos descartados (STRONG_MIN >= BEST_MIN).")
    return paths


# ──────────────────────────────────────────────────────────────────────────────
# Llamada a backtest.py (una por ventana, en hilo separado)
# ──────────────────────────────────────────────────────────────────────────────

def run_window(base_path, variant_paths, weeks, max_pairs, scan_interval,
               end_date, out_json, log_path, variant_workers=1, results_dir=None):
    """
    Corre backtest.py --variants para una ventana.
    Divide en chunks de 50 configs (límite cmd Windows), los corre en paralelo
    con variant_workers hilos. Reutiliza chunks ya completados (resume).
    """
    env = {**os.environ, "PYTHONUTF8": "1", "PYTHONUNBUFFERED": "1"}
    CHUNK_SIZE = 50

    def _make_cmd(vp_list, sub_out):
        cmd = [
            sys.executable, "-u", "backtest.py",
            "--weeks", str(weeks),
            "--max-pairs", str(max_pairs),
            "--scan-interval-min", str(scan_interval),
            "--end-date", end_date,
            "--out", str(sub_out),
            "--variants", str(base_path),
            *[str(p) for p in vp_list],
        ]
        if results_dir:
            cmd += ["--results-dir", str(results_dir)]
        return cmd

    # Si son pocos configs, llamada directa (sin chunking)
    if len(variant_paths) <= CHUNK_SIZE:
        print(f"  [{end_date}] Iniciando... (log: {log_path.name})")
        with open(log_path, "w", encoding="utf-8") as log_f:
            result = subprocess.run(_make_cmd(variant_paths, out_json),
                                    stdout=log_f, stderr=log_f, text=True, env=env)
        ok = result.returncode == 0
        status = "OK" if ok else f"ERROR (ver {log_path.name})"
        print(f"  [{end_date}] {status}")
        return end_date, ok, out_json

    # Armar lista de chunks
    chunks = [variant_paths[i:i + CHUNK_SIZE]
              for i in range(0, len(variant_paths), CHUNK_SIZE)]
    total_chunks = len(chunks)
    workers = max(1, variant_workers)
    print(f"  [{end_date}] {len(variant_paths)} variantes → {total_chunks} chunks "
          f"(paralelo: {workers})...")

    def _run_chunk(chunk_idx):
        chunk = chunks[chunk_idx]
        sub_out = out_json.parent / f"{out_json.stem}_c{chunk_idx}.json"
        sub_log = log_path.parent / f"{log_path.stem}_c{chunk_idx}.log"

        # Resume: reusar si ya está completo y válido
        if sub_out.exists() and market_path(sub_out).exists():
            try:
                data = json.loads(sub_out.read_text(encoding="utf-8"))
                if {p.stem for p in chunk}.intersection(data.keys()):
                    return chunk_idx, True, sub_out, True  # (idx, ok, path, skipped)
            except (json.JSONDecodeError, OSError):
                pass

        with open(sub_log, "w", encoding="utf-8") as lf:
            result = subprocess.run(_make_cmd(chunk, sub_out),
                                    stdout=lf, stderr=lf, text=True, env=env)
        return chunk_idx, result.returncode == 0, sub_out, False

    t_start = time.time()
    completed = 0
    all_ok = True
    merged, merged_mkt = {}, {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futures = {ex.submit(_run_chunk, i): i for i in range(total_chunks)}
        for fut in concurrent.futures.as_completed(futures):
            chunk_idx, ok, sub_out, skipped = fut.result()
            all_ok = all_ok and ok
            completed += 1
            elapsed = time.time() - t_start
            rate = completed / elapsed if elapsed > 0 else 0
            eta_s = (total_chunks - completed) / rate if rate > 0 else 0
            tag = "SKIP" if skipped else ("OK" if ok else "ERR")
            print(f"    [{end_date}] {completed}/{total_chunks} chunks "
                  f"({100 * completed / total_chunks:.0f}%, "
                  f"{elapsed / 60:.1f}m elapsed, ETA {eta_s / 60:.1f}m) [{tag}]")

            if sub_out.exists():
                try:
                    merged.update(json.loads(sub_out.read_text(encoding="utf-8")))
                    merged_mkt.update(json.loads(market_path(sub_out).read_text(encoding="utf-8")))
                except Exception as e:
                    print(f"    [{end_date}] chunk {chunk_idx}: ERROR JSON - {e}")

    if merged:
        out_json.write_text(json.dumps(merged, indent=2), encoding="utf-8")
        market_path(out_json).write_text(json.dumps(merged_mkt, indent=2), encoding="utf-8")

    status = "OK" if all_ok else "ERROR (parcial)"
    print(f"  [{end_date}] {status} ({len(merged)} configs mergeados)")
    return end_date, all_ok, out_json


# ──────────────────────────────────────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Sweep sistemático de parámetros para backtest.py")
    parser.add_argument("sweep_json", help="Archivo sweep (ej: sweep_example.json)")
    parser.add_argument("--top", type=int, default=10, help="Cuántos top configs mostrar (default 10)")
    parser.add_argument("--no-cleanup", action="store_true",
                        help="Conservar configs temporales en out_dir/")
    parser.add_argument("--shard", default=None, metavar="i/N",
                        help="Procesa solo el shard i de N (1-indexed, ej: --shard 1/4). "
                             "Múltiples shards pueden correr en paralelo apuntando al mismo out_dir.")
    parser.add_argument("--variant-workers", type=int, default=1, metavar="N",
                        help="Sub-procesos paralelos por ventana (default 1). "
                             "Divide las variantes en N grupos; cada grupo corre backtest.py aparte.")
    parser.add_argument("--max-parallel-windows", type=int, default=None,
                        help="Override de max_parallel_windows del JSON.")
    args = parser.parse_args()

    sweep_cfg     = json.loads(Path(args.sweep_json).read_text(encoding="utf-8"))
    base_path     = Path(sweep_cfg["base"])
    weeks         = sweep_cfg.get("weeks", 1)
    max_pairs     = sweep_cfg.get("max_pairs", 200)
    windows       = sweep_cfg["windows"]
    params        = sweep_cfg["params"]
    weights       = sweep_cfg.get("scoring_weights", {})
    viejos        = sorted(set(weights) - set(DEFAULT_WEIGHTS))
    if viejos:
        print(f"AVISO: scoring_weights ignorados (ya no existen): {', '.join(viejos)}")
    out_dir       = Path(sweep_cfg.get("out_dir", ".sweep_results"))
    scan_interval = sweep_cfg.get("scan_interval_min", 15)
    max_parallel  = sweep_cfg.get("max_parallel_windows", len(windows))
    if args.max_parallel_windows is not None:
        max_parallel = args.max_parallel_windows

    shard_i = None
    shard_n = 1
    if args.shard:
        try:
            si, sn = args.shard.split("/")
            shard_i = int(si) - 1  # convertir a 0-indexed
            shard_n = int(sn)
            if not (0 <= shard_i < shard_n):
                raise ValueError
        except (ValueError, AttributeError):
            print(f"ERROR: --shard debe ser i/N con 1<=i<=N (ej: 1/4). Got: {args.shard!r}")
            sys.exit(1)

    variant_workers = args.variant_workers

    base_cfg = json.loads(base_path.read_text(encoding="utf-8"))

    n_combos = 1
    for vals in params.values():
        n_combos *= len(vals)

    if n_combos > 50 and shard_i is None:
        print(f"AVISO: {n_combos} combos × {len(windows)} ventanas = {n_combos * len(windows)} corridas.")
        print("Continuando en 5s (Ctrl-C para cancelar)...")
        time.sleep(5)

    out_dir.mkdir(exist_ok=True)
    results_dir = out_dir / "results"
    results_dir.mkdir(exist_ok=True)

    shard_label = f" [shard {shard_i+1}/{shard_n}]" if shard_i is not None else ""
    print(f"\n=== SWEEP{shard_label}: {n_combos} combos × {len(windows)} ventanas "
          f"(paralelo: {max_parallel}, workers/ventana: {variant_workers}) ===")
    print(f"Params: {list(params.keys())}")
    print(f"Output: {out_dir}/\n")

    combo_paths   = generate_configs(base_cfg, params, out_dir, shard_i=shard_i, shard_n=shard_n)
    variant_paths = [p for _, p in combo_paths]
    n_shard = len(combo_paths)
    if shard_i is not None:
        print(f"  Shard {shard_i+1}/{shard_n}: {n_shard} configs de ~{n_combos} totales.")
    else:
        print(f"Generados {n_shard} configs en {out_dir}/")
    print(f"Lanzando {len(windows)} ventanas en paralelo (max {max_parallel})...\n")

    period_days = weeks * 7

    shard_suffix = f"__shard{shard_i+1}of{shard_n}" if shard_i is not None else ""

    # Correr ventanas en paralelo
    window_results = {}  # end_date -> out_json path
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_parallel) as ex:
        futures = {}
        for window in windows:
            out_json = out_dir / f"run_{window}{shard_suffix}.json"
            log_path = out_dir / f"window_{window}{shard_suffix}.log"
            f = ex.submit(run_window, base_path, variant_paths, weeks, max_pairs,
                          scan_interval, window, out_json, log_path,
                          variant_workers, str(results_dir))
            futures[f] = window
        for f in concurrent.futures.as_completed(futures):
            end_date, ok, out_json = f.result()
            if ok and market_path(out_json).exists():
                window_results[end_date] = out_json
            else:
                print(f"  AVISO: ventana {end_date} falló, excluida del ranking.")

    if not window_results:
        print("ERROR: ninguna ventana completó exitosamente.")
        sys.exit(1)

    print(f"\nVentanas completadas: {len(window_results)}/{len(windows)}")
    print("Calculando scores...\n")

    ventanas = [json.loads(market_path(p).read_text(encoding="utf-8"))
                for p in window_results.values()]

    def evaluar(stem):
        """Una config en todas las ventanas. Una ventana sin avisos puntúa 0; no se saltea."""
        filas = [v[stem] for v in ventanas if stem in v]
        if not filas:
            return None
        sc  = [score_stats(f["best"], weights) for f in filas]
        ctl = [score_stats(f["atr"], weights) for f in filas]
        return {
            "rank":      0,
            "score":     mean(sc),
            "std":       stdev(sc) if len(sc) > 1 else 0.0,
            "score_atr": mean(ctl),
            "stats":     promedio([f["best"] for f in filas]),
            "stats_atr": promedio([f["atr"] for f in filas]),
            "n_windows": len(filas),
        }

    results = []
    for combo, path in combo_paths:
        r = evaluar(path.stem)
        if r:
            results.append({**r, "combo": combo, "path": str(path)})

    results.sort(key=lambda r: r["score"], reverse=True)
    for i, r in enumerate(results):
        r["rank"] = i + 1

    # Emitir tabla
    top_n      = results[:args.top]
    param_keys = list(params.keys())
    short_keys = [k.split(".")[-1] for k in param_keys]

    def celdas(score, std, vs_atr, s):
        cob = s["caught"] * 100 / s["events"] if s["events"] else 0
        return (f" {score:+.3f} | {std:.3f} | {vs_atr:>6} | {s['p_up'] * 100:5.0f}% |"
                f" {s['base_up'] * 100:3.0f}% | {s['p_dn'] * 100:5.0f}% | {cob:4.1f}% |"
                f" {s['per_day']:5.1f} | {s['syms']:5.0f} |")

    lines = [f"\n=== TOP {len(top_n)} de {len(results)} configs ({len(window_results)} ventanas) ===\n"]
    lines += ["| rank |  score |  std  | vs ATR | P(+3%) | base | P(-3%) |  cob  | x día | pares | "
              + "  ".join(short_keys) + " |",
              "|------|--------|-------|--------|--------|------|--------|-------|-------|-------|-"
              + "--".join("-" * len(k) for k in short_keys) + "-|"]
    for r in top_n:
        lines.append(f"| {r['rank']:4d} |"
                     + celdas(r["score"], r["std"], f"{r['score'] - r['score_atr']:+.3f}", r["stats"])
                     + f" {'  '.join(str(r['combo'].get(k, '?')) for k in param_keys)} |")
    ref = evaluar(base_path.stem)
    if ref:
        lines.append("| base |" + celdas(ref["score"], ref["std"],
                                         f"{ref['score'] - ref['score_atr']:+.3f}", ref["stats"])
                     + f" base actual ({base_path.name}) |")
    if top_n:
        lines.append("|  ATR |" + celdas(top_n[0]["score_atr"], 0.0, "", top_n[0]["stats_atr"])
                     + " control ATR 1h con los avisos del #1 |")
    lines += ["", "P(±3%): el par recorre 3% en 4h. base: un par cualquiera en ese momento. cob: subas "
              "≥5% en 4h con aviso previo.",
              "vs ATR ≤ 0: la config no le gana a elegir los pares más volátiles."]
    if results and results[0]["score"] <= results[0]["score_atr"]:
        lines.append("AVISO: la mejor config NO le gana al control de ATR.")

    lines += ["", "Top-5 configs (paths para inspección o promoción):"]
    for r in top_n[:5]:
        lines.append(f"  #{r['rank']:2d} score={r['score']:.3f}  {r['path']}")

    output = "\n".join(lines)
    print(output)

    ranking_path = out_dir / "ranking.md"
    ranking_path.write_text(output, encoding="utf-8")
    print(f"\nRanking guardado en: {ranking_path}")
    print(f"Logs por ventana: {out_dir}/window_<fecha>.log")

    if not args.no_cleanup:
        for _, path in combo_paths:
            try:
                path.unlink()
            except OSError:
                pass
        print("Configs temporales eliminados (--no-cleanup para conservarlos).")

    print("\nDONE")


if __name__ == "__main__":
    main()

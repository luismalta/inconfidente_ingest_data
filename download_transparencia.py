#!/usr/bin/env python3
"""
Download all transparency portal API data for all mapped municipalities.

Usage:
    python download_transparencia.py [--exercicio 2024] [--municipio tiradentes] [--workers 4]
"""

import argparse
import calendar
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen, Request
from urllib.parse import urlencode

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
URLS_FILE = BASE_DIR / "transparency_portal_urls.json"
LOG_FILE = BASE_DIR / "download.log"

TIMEOUT = 30
MAX_RETRIES = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger(__name__)

ENDPOINTS_NO_PARAMS = [
    ("dados_complementares", "unidades_gestoras"),
    ("dados_complementares", "tipos_de_empenhos"),
    ("dados_complementares", "tipos_de_licitacao"),
    ("dados_complementares", "situacoes_da_licitacao"),
    ("dados_complementares", "processos_da_licitacao"),
]

ENDPOINTS_EXERCICIO_ONLY = [
    ("dados_complementares", "co_tce", {"exercicio": None}),
    ("relatorios", "orcamento_anual_de_receita", {"exercicio": None}),
    ("relatorios", "orcamento_anual_de_despesa", {"exercicio": None}),
]

ENDPOINTS_PER_UG = [
    ("relatorios", "receita", {"exercicio": None, "unidade_gestora": None}),
    ("relatorios", "livro_de_lancamentos", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "unidades_orcamentarias", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "fontes_de_recursos", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "receitas", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "co_aux", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "funcoes", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "subfuncoes", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "programas", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "projetos", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "categorias_economicas", {"exercicio": None, "unidade_gestora": None}),
    ("dados_complementares", "tipos_de_despesas", {"exercicio": None, "unidade_gestora": None}),
]


def _decode(data: bytes) -> str:
    for enc in ("utf-8", "latin-1", "cp1252"):
        try:
            return data.decode(enc)
        except UnicodeDecodeError:
            continue
    return data.decode("utf-8", errors="replace")


def fetch(url: str, params: dict | None = None, timeout: int = TIMEOUT) -> dict:
    if params:
        url = f"{url}?{urlencode(params)}"

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            req = Request(url, headers={"Accept": "application/json", "User-Agent": "data-hub/1.0"})
            with urlopen(req, timeout=timeout) as resp:
                return json.loads(_decode(resp.read()))
        except HTTPError as exc:
            # erros permanentes: não adianta tentar de novo
            if exc.code in (403, 422, 524):
                raise
            if attempt == MAX_RETRIES:
                raise
            wait = 2 ** attempt
            log.warning("  attempt %d/%d failed (%s), retrying in %ds", attempt, MAX_RETRIES, exc, wait)
            time.sleep(wait)
        except (URLError, TimeoutError) as exc:
            if attempt == MAX_RETRIES:
                raise
            wait = 2 ** attempt
            log.warning("  attempt %d/%d failed (%s), retrying in %ds", attempt, MAX_RETRIES, exc, wait)
            time.sleep(wait)
        except json.JSONDecodeError as exc:
            # body vazio ou HTML de erro — não adianta tentar de novo
            raise


def save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def get_ug_ids(data: dict) -> list[str]:
    """Extract unidade_gestora IDs from the unidades_gestoras response."""
    resultado = data.get("resultado", {})
    ugs = resultado.get("unidadesGestoras", resultado.get("unidades_gestoras", []))
    if not ugs:
        for v in resultado.values():
            if isinstance(v, list) and v:
                ugs = v
                break
    ids = []
    for ug in ugs:
        if isinstance(ug, dict):
            ug_id = ug.get("id") or ug.get("codigo") or ug.get("unidadeGestora")
            if ug_id is not None:
                ids.append(str(ug_id))
        elif isinstance(ug, (str, int)):
            ids.append(str(ug))
    return ids


def _date_chunks(exercicio: str, chunk_days: int):
    """Yield (start, end) date pairs covering the full year in chunks of chunk_days."""
    year = int(exercicio)
    start = date(year, 1, 1)
    year_end = date(year, 12, 31)
    while start <= year_end:
        end = min(start + timedelta(days=chunk_days - 1), year_end)
        yield start, end
        start = end + timedelta(days=1)


def _fetch_despesa_range(base_url: str, exercicio: str, ug_id: str, municipio: str,
                         start: date, end: date, chunk_days: int) -> list:
    """Fetch despesa for a date range, auto-halving chunk on 524."""
    url = f"{base_url}/api/relatorios/despesa"
    params = {
        "exercicio": exercicio,
        "unidade_gestora": ug_id,
        "data_do_empenho_inicial": start.isoformat(),
        "data_do_empenho_final": end.isoformat(),
    }
    try:
        data = fetch(url, params)
        despesas = data.get("resultado", {}).get("despesas", [])
        log.info("[%s] despesa ug_%s %s→%s: %d registros", municipio, ug_id, start, end, len(despesas))
        return despesas
    except HTTPError as exc:
        half = chunk_days // 2
        if exc.code == 524 and half >= 1:
            log.warning("[%s] 524 despesa ug_%s %s→%s — fragmentando em %d dias",
                        municipio, ug_id, start, end, half)
            result = []
            sub_start = start
            while sub_start <= end:
                sub_end = min(sub_start + timedelta(days=half - 1), end)
                result.extend(_fetch_despesa_range(
                    base_url, exercicio, ug_id, municipio, sub_start, sub_end, half))
                sub_start = sub_end + timedelta(days=1)
            return result
        log.error("[%s] ERROR despesa ug_%s %s→%s: %s", municipio, ug_id, start, end, exc)
        return []
    except Exception as exc:
        log.error("[%s] ERROR despesa ug_%s %s→%s: %s", municipio, ug_id, start, end, exc)
        return []


def fetch_despesa_mensal(base_url: str, exercicio: str, ug_id: str, municipio: str,
                         chunk_days: int = 31) -> dict:
    """Busca despesa em chunks de chunk_days dias, fragmentando automaticamente em 524."""
    all_despesas = []
    for start, end in _date_chunks(exercicio, chunk_days):
        all_despesas.extend(
            _fetch_despesa_range(base_url, exercicio, ug_id, municipio, start, end, chunk_days))
    return {"erros": [], "mensagens": [], "resultado": {"despesas": all_despesas}}


def fetch_licitacoes_mensal(base_url: str, exercicio: str, ug_id: str, municipio: str) -> dict:
    """Busca licitacoes mês a mês para evitar timeout do Cloudflare e mescla os resultados."""
    url = f"{base_url}/api/relatorios/licitacoes"
    all_licitacoes = []
    for mes in range(1, 13):
        params = {
            "unidade_gestora": ug_id,
            "exercicio_de_criacao": exercicio,
            "mes_de_criacao": f"{mes:02d}",
        }
        try:
            data = fetch(url, params)
            licitacoes = data.get("resultado", {}).get("licitacoes", [])
            all_licitacoes.extend(licitacoes)
            log.info("[%s] licitacoes ug_%s mes %02d: %d registros", municipio, ug_id, mes, len(licitacoes))
        except Exception as exc:
            log.error("[%s] ERROR licitacoes ug_%s mes %02d: %s", municipio, ug_id, mes, exc)
    return {"erros": [], "mensagens": [], "resultado": {"licitacoes": all_licitacoes}}


def download_municipio(municipio: str, base_url: str, exercicio: str, chunk_days: int = 31) -> None:
    base_url = base_url.rstrip("/")
    mun_dir = DATA_DIR / municipio / exercicio
    log.info("[%s] starting (base_url=%s, exercicio=%s)", municipio, base_url, exercicio)

    # --- endpoints sem parâmetros ---
    for api, endpoint in ENDPOINTS_NO_PARAMS:
        out = mun_dir / f"{endpoint}.json"
        if out.exists():
            log.info("[%s] skip %s (exists)", municipio, endpoint)
            continue
        url = f"{base_url}/api/{api}/{endpoint}"
        try:
            data = fetch(url)
            save(out, data)
            log.info("[%s] saved %s", municipio, endpoint)
        except Exception as exc:
            log.error("[%s] ERROR %s: %s", municipio, endpoint, exc)

    # --- endpoints com exercicio apenas ---
    for api, endpoint, param_tmpl in ENDPOINTS_EXERCICIO_ONLY:
        out = mun_dir / f"{endpoint}.json"
        if out.exists():
            log.info("[%s] skip %s (exists)", municipio, endpoint)
            continue
        params = {k: exercicio for k in param_tmpl}
        url = f"{base_url}/api/{api}/{endpoint}"
        try:
            data = fetch(url, params)
            save(out, data)
            log.info("[%s] saved %s", municipio, endpoint)
        except Exception as exc:
            log.error("[%s] ERROR %s: %s", municipio, endpoint, exc)

    # --- descobrir unidades gestoras ---
    ug_file = mun_dir / "unidades_gestoras.json"
    ug_ids: list[str] = []
    if ug_file.exists():
        try:
            ug_ids = get_ug_ids(json.loads(ug_file.read_text(encoding="utf-8")))
        except Exception as exc:
            log.error("[%s] could not parse unidades_gestoras.json: %s", municipio, exc)
    if not ug_ids:
        log.warning("[%s] no unidades_gestoras found, skipping per-UG endpoints", municipio)
        return

    log.info("[%s] found %d unidades_gestoras: %s", municipio, len(ug_ids), ug_ids)

    # --- endpoints por unidade gestora ---
    for ug_id in ug_ids:
        ug_dir = mun_dir / f"ug_{ug_id}"
        for api, endpoint, param_tmpl in ENDPOINTS_PER_UG:
            out = ug_dir / f"{endpoint}.json"
            if out.exists():
                log.info("[%s] skip ug_%s/%s (exists)", municipio, ug_id, endpoint)
                continue
            params = {}
            for k in param_tmpl:
                if k == "unidade_gestora":
                    params[k] = ug_id
                else:
                    params[k] = exercicio
            url = f"{base_url}/api/{api}/{endpoint}"
            try:
                data = fetch(url, params)
                save(out, data)
                log.info("[%s] saved ug_%s/%s", municipio, ug_id, endpoint)
            except Exception as exc:
                log.error("[%s] ERROR ug_%s/%s: %s", municipio, ug_id, endpoint, exc)

        # despesa e licitacoes: fetch fragmentado para evitar timeout 524 do Cloudflare
        for endpoint, fetcher, kwargs in [
            ("despesa", fetch_despesa_mensal, {"chunk_days": chunk_days}),
            ("licitacoes", fetch_licitacoes_mensal, {}),
        ]:
            out = ug_dir / f"{endpoint}.json"
            if out.exists():
                log.info("[%s] skip ug_%s/%s (exists)", municipio, ug_id, endpoint)
                continue
            try:
                data = fetcher(base_url, exercicio, ug_id, municipio, **kwargs)
                save(out, data)
                log.info("[%s] saved ug_%s/%s", municipio, ug_id, endpoint)
            except Exception as exc:
                log.error("[%s] ERROR ug_%s/%s: %s", municipio, ug_id, endpoint, exc)

    log.info("[%s] done", municipio)


def main() -> None:
    parser = argparse.ArgumentParser(description="Download transparency portal data for all municipalities")
    parser.add_argument("--exercicio", default="2024", help="Fiscal year (default: 2024)")
    parser.add_argument("--municipio", help="Download only this municipality (optional)")
    parser.add_argument("--workers", type=int, default=4, help="Parallel workers (default: 4)")
    parser.add_argument("--chunk-days", type=int, default=31,
                        help="Days per despesa request chunk (default: 31 = monthly). "
                             "Use 7 for weekly, 1 for daily. "
                             "On 524, chunks auto-halve recursively.")
    args = parser.parse_args()

    urls: dict[str, str] = json.loads(URLS_FILE.read_text(encoding="utf-8"))

    if args.municipio:
        if args.municipio not in urls:
            parser.error(f"Municipality '{args.municipio}' not found. Available: {', '.join(urls)}")
        targets = {args.municipio: urls[args.municipio]}
    else:
        targets = urls

    log.info("Downloading %d municipalities, exercicio=%s, workers=%d", len(targets), args.exercicio, args.workers)

    if len(targets) == 1:
        municipio, base_url = next(iter(targets.items()))
        download_municipio(municipio, base_url, args.exercicio, chunk_days=args.chunk_days)
    else:
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = {
                pool.submit(download_municipio, mun, url, args.exercicio,
                            chunk_days=args.chunk_days): mun
                for mun, url in targets.items()
            }
            for future in as_completed(futures):
                mun = futures[future]
                try:
                    future.result()
                except Exception as exc:
                    log.error("Unhandled error for %s: %s", mun, exc)

    log.info("All done. Check %s for errors.", LOG_FILE)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
API REST de Rastreio de Contentores PIL (Pacific International Lines).

Consulta 1 ou vários códigos PIL (Contentor, BL ou Booking) em lote,
devolvendo sempre um array JSON com 1 objecto por código consultado,
separando eventos reais (isActual=true) de previstos (isActual=false).

Como arrancar localmente:
    .venv\\Scripts\\uvicorn.exe rastreio_contentores:app --host 127.0.0.1 --port 8000

Documentação interactiva (Swagger):
    http://127.0.0.1:8000/docs

Exemplo de consulta (POST /track):
    curl -X POST http://127.0.0.1:8000/track \
      -H "Content-Type: application/json" \
      -d '{"trackingNumbers": ["PCIU8511558", "FBLU0017768", "PCIU0000000"]}'
"""

from __future__ import annotations

import logging
import os
import random
import re
import threading
import time
from datetime import datetime, timezone
from html.parser import HTMLParser
from typing import Any

import requests
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pil_tracking_api")

PIL_GET_NONCE_URL = (
    "https://www.pilship.com/wp-content/themes/hello-theme-child-master/"
    "pil-api/common/get-n.php"
)
PIL_TRACK_API_URL = (
    "https://www.pilship.com/wp-content/themes/hello-theme-child-master/"
    "pil-api/trackntrace-containertnt.php"
)
PIL_REFERER_URL = (
    "https://www.pilship.com/digital-solutions/"
    "?tab=customer&id=track-trace&label=containerTandT"
)

CONTAINER_RE = re.compile(r"^[A-Z]{4}\d{7}$")

# Mapa auxiliar de códigos UN/LOCODE mais comuns nas rotas PIL (usado como fallback)
KNOWN_PORT_CODES: dict[str, str] = {
    "MAPUTO": "MZMPM",
    "NACALA": "MZMNC",
    "BEIRA": "MZBEW",
    "SINGAPORE": "SGSIN",
    "NANSHA": "CNNSA",
    "SHANGHAI": "CNSHA",
    "NINGBO": "CNNGB",
    "QINGDAO": "CNTAO",
    "SHEKOU": "CNSHK",
    "YANTIAN": "CNYTN",
    "XIAMEN": "CNXMN",
    "TIANJIN": "CNTSN",
    "XINGANG": "CNTXG",
    "HONG KONG": "HKHKG",
    "PORT KLANG": "MYPKG",
    "TANJUNG PELEPAS": "MYTPP",
    "DURBAN": "ZADUR",
    "CAPE TOWN": "ZACPT",
    "MOMBASA": "KEMBA",
    "DAR ES SALAAM": "TZDAR",
    "PORT LOUIS": "MUPLU",
    "JEBEL ALI": "AEJEA",
}


# ---------------------------------------------------------------------------
# Modelos da API (Request / Response)
# ---------------------------------------------------------------------------

class BatchTrackRequest(BaseModel):
    trackingNumbers: list[str] = Field(
        ...,
        min_length=1,
        description="Lista de 1 ou mais códigos PIL (Contentor, BL ou Booking).",
        examples=[["PCIU8511558", "FBLU0017768"]],
    )


class TrackingEvent(BaseModel):
    event_name: str
    event_date: str
    port_name: str = ""
    port_code: str = ""
    vessel: str = ""
    voyage: str = ""
    isActual: bool


class NextLocation(BaseModel):
    port_code: str = ""
    port_name: str = ""
    date: str = ""
    raw: str = ""


class PILTrackingItem(BaseModel):
    tracking_number: str
    found: bool
    eta: str | None = None
    vessel: str | None = None
    voyage: str | None = None
    portOfDischarge: str | None = None
    nextLocation: NextLocation | None = None
    containerNumber: str | None = None
    status: str | None = None
    events: list[TrackingEvent] | None = None
    error: str | None = None


# ---------------------------------------------------------------------------
# Parser HTML para respostas da PIL
# ---------------------------------------------------------------------------

class _TableHTMLParser(HTMLParser):
    """Extrai tabelas preservando quebras de linha (<br>) dentro de cada célula."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[dict[str, Any]] = []
        self._in_table = False
        self._current_table: dict[str, Any] | None = None
        self._current_row: dict[str, Any] | None = None
        self._in_cell = False
        self._cell_parts: list[str] = []
        self._cell_class = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attrs_dict = dict(attrs)
        cls = attrs_dict.get("class") or ""
        if tag == "table":
            self._in_table = True
            self._current_table = {"class": cls, "rows": []}
        elif tag == "tr" and self._in_table:
            self._current_row = {"class": cls, "cells": []}
        elif tag in ("td", "th") and self._current_row is not None:
            self._in_cell = True
            self._cell_parts = []
            self._cell_class = cls
        elif tag == "br" and self._in_cell:
            self._cell_parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in ("td", "th") and self._in_cell and self._current_row is not None:
            raw = "".join(self._cell_parts)
            lines = [re.sub(r"\s+", " ", ln).strip() for ln in raw.splitlines()]
            lines = [ln for ln in lines if ln]
            self._current_row["cells"].append(
                {"class": self._cell_class, "lines": lines, "text": " ".join(lines)}
            )
            self._in_cell = False
            self._cell_parts = []
        elif tag == "tr" and self._current_row is not None and self._current_table is not None:
            if self._current_row["cells"]:
                self._current_table["rows"].append(self._current_row)
            self._current_row = None
        elif tag == "table" and self._current_table is not None:
            self.tables.append(self._current_table)
            self._current_table = None
            self._in_table = False

    def handle_data(self, data: str) -> None:
        if self._in_cell:
            self._cell_parts.append(data)

    def close(self) -> None:
        super().close()
        if self._in_cell and self._current_row is not None:
            raw = "".join(self._cell_parts)
            lines = [re.sub(r"\s+", " ", ln).strip() for ln in raw.splitlines()]
            lines = [ln for ln in lines if ln]
            self._current_row["cells"].append(
                {"class": self._cell_class, "lines": lines, "text": " ".join(lines)}
            )
            self._in_cell = False
            self._cell_parts = []
        if self._current_row is not None and self._current_table is not None:
            if self._current_row["cells"]:
                self._current_table["rows"].append(self._current_row)
            self._current_row = None
        if self._current_table is not None:
            self.tables.append(self._current_table)
            self._current_table = None
            self._in_table = False


def _parse_pil_datetime(raw: str) -> tuple[str | None, str | None, bool]:
    """
    Converte data da PIL para formato ISO.
    Ex.: '19-Nov-2026 05:44:00'   -> ('2026-11-19 05:44:00', '2026-11-19', True)
         '* 11-Dec-2026 00:00:00' -> ('* 2026-12-11 00:00:00', '2026-12-11', False)
         '04-Dec-2026'            -> ('2026-12-04 00:00:00', '2026-12-04', True)
    """
    text = raw.strip()
    if not text or "information not available" in text.lower():
        return None, None, False

    is_actual = not text.startswith("*")
    clean = text.lstrip("*").strip()

    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d-%b-%Y"):
        try:
            dt = datetime.strptime(clean, fmt)
            iso_date = dt.strftime("%Y-%m-%d")
            iso_dt = dt.strftime("%Y-%m-%d %H:%M:%S")
            formatted = iso_dt if is_actual else f"* {iso_dt}"
            return formatted, iso_date, is_actual
        except ValueError:
            continue

    return None, None, is_actual


def _derive_status(events: list[TrackingEvent], destination_port: str) -> str:
    if not events:
        return "In Transit"

    actual_events = [e for e in events if e.isActual]
    if not actual_events:
        return "Scheduled"

    dest_upper = destination_port.upper()
    for ev in reversed(actual_events):
        name_l = ev.event_name.lower()
        if "empty container returned" in name_l:
            return "Empty Returned"
        if "gate out from i/b" in name_l or "delivered" in name_l:
            return "Delivered"
        if "vessel discharge" in name_l and dest_upper and ev.port_name.upper() == dest_upper:
            return "Discharged"

    for ev in actual_events:
        if "vessel loading" in ev.event_name.lower() or "vessel discharge" in ev.event_name.lower():
            return "In Transit"

    return actual_events[-1].event_name


def _parse_pil_html(tracking_number: str, html: str) -> PILTrackingItem:
    parser = _TableHTMLParser()
    parser.feed(html)
    parser.close()

    # Extrair número do contentor se presente no HTML (útil quando a pesquisa é por BL/Booking)
    container_match = re.search(r"Container\s*#\s*<b>\s*([A-Z0-9]+)\s*</b>", html, re.IGNORECASE)
    container_number = (
        container_match.group(1).strip().upper()
        if container_match
        else (tracking_number if CONTAINER_RE.match(tracking_number) else None)
    )

    port_name_to_code: dict[str, str] = dict(KNOWN_PORT_CODES)
    summary_vessel = ""
    summary_voyage = ""
    summary_dest_code = ""
    summary_eta_date: str | None = None
    summary_next_raw = ""
    events: list[TrackingEvent] = []

    for table in parser.tables:
        rows = table["rows"]
        if not rows:
            continue

        # 1) Tabela de resumo (contém linhas class="resultrow")
        result_rows = [r for r in rows if "resultrow" in r["class"]]
        if result_rows:
            for r in result_rows:
                cells = r["cells"]
                for cell in cells:
                    cls = cell["class"]
                    lines = cell["lines"]
                    if "next-location" in cls and lines:
                        # Ex.: ['MZMNC', '04-Dec-2026']
                        summary_next_raw = " ".join(lines).strip()
                        for ln in lines:
                            if re.fullmatch(r"[A-Z]{5}", ln.upper()):
                                summary_dest_code = ln.upper()
                            else:
                                _, iso_d, _ = _parse_pil_datetime(ln)
                                if iso_d:
                                    summary_eta_date = iso_d
                    elif "location" in cls and len(lines) >= 2:
                        # Ex.: ['Load Port', 'NANSHA', 'CNNSA'] ou ['Discharge Port', 'SINGAPORE', 'SGSIN']
                        maybe_code = lines[-1].upper()
                        if re.fullmatch(r"[A-Z]{5}", maybe_code):
                            port_name = lines[-2].upper()
                            port_name_to_code[port_name] = maybe_code
                    elif "vessel-voyage" in cls and lines:
                        if len(lines) >= 2:
                            summary_vessel = lines[0].strip()
                            summary_voyage = lines[1].strip()
                        else:
                            summary_vessel = lines[0].strip()
            continue

        # 2) Tabela de eventos (procura cabeçalho com Event Date / Event Name / Event Place)
        header_idx = -1
        for idx, r in enumerate(rows):
            flat = " ".join(c["text"].lower() for c in r["cells"])
            if "event date" in flat and "event name" in flat:
                header_idx = idx
                break

        if header_idx >= 0:
            for r in rows[header_idx + 1 :]:
                cells = r["cells"]
                if len(cells) < 5:
                    continue
                ev_vessel = cells[0]["text"].strip()
                ev_voyage = cells[1]["text"].strip()
                ev_date_raw = cells[2]["text"].strip()
                ev_name = cells[3]["text"].strip()
                ev_place = cells[4]["text"].strip().upper()

                formatted_date, _, is_actual = _parse_pil_datetime(ev_date_raw)
                if not formatted_date or not ev_name:
                    continue

                events.append(
                    TrackingEvent(
                        event_name=ev_name,
                        event_date=formatted_date,
                        port_name=ev_place,
                        port_code=port_name_to_code.get(ev_place, ""),
                        vessel=ev_vessel,
                        voyage=ev_voyage,
                        isActual=is_actual,
                    )
                )

    if not events and not summary_vessel and not summary_dest_code:
        return PILTrackingItem(
            tracking_number=tracking_number,
            found=False,
            error="NOT_FOUND",
        )

    # Descobrir porto de destino (portOfDischarge) e associar port_code final
    port_of_discharge = ""
    discharge_events = [e for e in events if "vessel discharge" in e.event_name.lower()]
    if discharge_events:
        port_of_discharge = discharge_events[-1].port_name
    elif events:
        port_of_discharge = events[-1].port_name

    if port_of_discharge and summary_dest_code:
        port_name_to_code[port_of_discharge.upper()] = summary_dest_code
        for ev in events:
            if not ev.port_code and ev.port_name.upper() in port_name_to_code:
                ev.port_code = port_name_to_code[ev.port_name.upper()]

    # ETA (YYYY-MM-DD): prioridade à data de descarga no porto final
    eta: str | None = None
    if discharge_events:
        final_discharge = discharge_events[-1]
        m = re.search(r"(\d{4}-\d{2}-\d{2})", final_discharge.event_date)
        if m:
            eta = m.group(1)
    if not eta and summary_eta_date:
        eta = summary_eta_date

    # Navio e viagem actuais (último evento com navio ou resumo)
    vessel = summary_vessel
    voyage = summary_voyage
    for ev in reversed(events):
        if ev.vessel:
            vessel = ev.vessel
            voyage = ev.voyage or voyage
            break

    status = _derive_status(events, port_of_discharge)

    # Montar Next Location (da última linha da tabela de resumo da PIL)
    next_location: NextLocation | None = None
    if summary_dest_code or summary_eta_date or summary_next_raw:
        code_to_port_name = {v: k for k, v in port_name_to_code.items()}
        next_port_name = code_to_port_name.get(summary_dest_code, "")
        if not next_port_name and port_of_discharge and summary_dest_code:
            next_port_name = port_of_discharge.upper()
        next_location = NextLocation(
            port_code=summary_dest_code,
            port_name=next_port_name,
            date=summary_eta_date or "",
            raw=summary_next_raw,
        )

    return PILTrackingItem(
        tracking_number=tracking_number,
        found=True,
        eta=eta,
        vessel=vessel or None,
        voyage=voyage or None,
        portOfDischarge=port_of_discharge or None,
        nextLocation=next_location,
        containerNumber=container_number,
        status=status,
        events=events,
    )


# ---------------------------------------------------------------------------
# Gestor de Proxies Webshare.io (rotação automática + retry)
# ---------------------------------------------------------------------------

def _normalize_proxy_url(raw: str) -> str | None:
    """
    Aceita tanto URL padrão (http://user:pass@host:port)
    quanto o formato da Webshare.io (host:port:user:pass).
    """
    text = raw.strip()
    if not text or text.startswith("#"):
        return None
    if text.startswith(("http://", "https://", "socks5://", "socks5h://")):
        return text
    parts = text.split(":")
    if len(parts) == 4:
        host, port, user, password = parts
        return f"http://{user}:{password}@{host}:{port}"
    if len(parts) == 2:
        host, port = parts
        return f"http://{host}:{port}"
    return None


class WebshareProxyManager:
    """
    Suporta os 3 modos comuns da Webshare.io (por ordem de prioridade):
      1) PROXY_SERVER            -> Proxy único ou rotating (ex.: http://user-rotate:pass@p.webshare.io:80)
      2) WEBSHARE_PROXY_LIST_URL -> Link de download da lista de proxies da Webshare
      3) WEBSHARE_API_KEY        -> Token da API v2 da Webshare (carrega lista de proxies activos)
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._proxies: list[str] = []
        self._last_refresh: float = 0.0
        self._refresh_interval = int(os.getenv("WEBSHARE_REFRESH_SECONDS", "900"))
        self._source: str = "none"

    def _load_proxies(self) -> list[str]:
        single = os.getenv("PROXY_SERVER", "").strip()
        if single:
            norm = _normalize_proxy_url(single)
            if norm:
                self._source = "PROXY_SERVER"
                return [norm]

        list_url = os.getenv("WEBSHARE_PROXY_LIST_URL", "").strip()
        if list_url:
            resp = requests.get(list_url, timeout=20)
            resp.raise_for_status()
            proxies = [
                p for line in resp.text.splitlines() if (p := _normalize_proxy_url(line))
            ]
            if proxies:
                self._source = "WEBSHARE_PROXY_LIST_URL"
                logger.info("Webshare: %d proxies carregados via URL de lista.", len(proxies))
                return proxies

        api_key = os.getenv("WEBSHARE_API_KEY", "").strip()
        if api_key:
            mode = os.getenv("WEBSHARE_MODE", "direct").strip().lower() or "direct"
            plan_id = os.getenv("WEBSHARE_PLAN_ID", "").strip()
            params: dict[str, Any] = {"mode": mode, "page": 1, "page_size": 100}
            if plan_id:
                params["plan_id"] = plan_id

            resp = requests.get(
                "https://proxy.webshare.io/api/v2/proxy/list/",
                headers={"Authorization": f"Token {api_key}"},
                params=params,
                timeout=20,
            )
            # Planos residenciais exigem mode=backbone (proxy_address vem null)
            if resp.status_code == 400 and mode == "direct":
                logger.info("Webshare: mode=direct rejeitado (plano residencial?), a tentar mode=backbone...")
                mode = "backbone"
                params["mode"] = mode
                resp = requests.get(
                    "https://proxy.webshare.io/api/v2/proxy/list/",
                    headers={"Authorization": f"Token {api_key}"},
                    params=params,
                    timeout=20,
                )
            resp.raise_for_status()
            data = resp.json()
            proxies = []
            for item in data.get("results", []):
                if item.get("valid", True):
                    host = item.get("proxy_address") or ("p.webshare.io" if mode == "backbone" else None)
                    port = item.get("port") or (80 if mode == "backbone" else None)
                    user = item.get("username")
                    password = item.get("password")
                    if host and port and user and password:
                        proxies.append(f"http://{user}:{password}@{host}:{port}")
            if proxies:
                self._source = f"WEBSHARE_API_KEY ({mode})"
                logger.info("Webshare: %d proxies carregados via API v2 (mode=%s).", len(proxies), mode)
                return proxies

        self._source = "none"
        return []

    def _ensure_loaded(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and self._proxies and (now - self._last_refresh) < self._refresh_interval:
            return
        try:
            loaded = self._load_proxies()
            self._proxies = loaded
            self._last_refresh = now
        except Exception as exc:
            logger.error("Erro ao carregar proxies Webshare: %s", exc)
            if not self._proxies:
                self._last_refresh = now

    def get_proxy(self, exclude: set[str] | None = None) -> str | None:
        with self._lock:
            self._ensure_loaded()
            if not self._proxies:
                return None
            candidates = (
                [p for p in self._proxies if p not in exclude]
                if exclude
                else list(self._proxies)
            )
            if not candidates:
                candidates = self._proxies
            return random.choice(candidates)

    def status(self) -> dict[str, Any]:
        with self._lock:
            self._ensure_loaded()
            return {
                "proxy_enabled": bool(self._proxies),
                "proxy_source": self._source,
                "proxy_pool_size": len(self._proxies),
            }


proxy_manager = WebshareProxyManager()


# ---------------------------------------------------------------------------
# Cliente HTTP PIL (rápido, sem browser; suporta Contentor, BL e Booking)
# ---------------------------------------------------------------------------

class PILClient:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
                ),
                "Accept": "application/json, text/javascript, */*; q=0.01",
                "Referer": PIL_REFERER_URL,
                "X-Requested-With": "XMLHttpRequest",
            }
        )
        self._current_proxy: str | None = None
        self._set_proxy(proxy_manager.get_proxy())

    def _set_proxy(self, proxy_url: str | None) -> None:
        self._current_proxy = proxy_url
        if proxy_url:
            self.session.proxies = {"http": proxy_url, "https": proxy_url}
        else:
            self.session.proxies = {}

    def _get_json_with_retry(
        self, url: str, params: dict[str, Any], timeout: int = 25, max_attempts: int = 3
    ) -> dict[str, Any]:
        failed_proxies: set[str] = set()
        last_exc: Exception | None = None

        for attempt in range(max_attempts):
            try:
                resp = self.session.get(url, params=params, timeout=timeout)
                if resp.status_code in (403, 407, 429, 502, 503):
                    raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
                resp.raise_for_status()
                return resp.json()
            except Exception as exc:
                last_exc = exc
                if self._current_proxy:
                    failed_proxies.add(self._current_proxy)
                    next_proxy = proxy_manager.get_proxy(exclude=failed_proxies)
                    if next_proxy and attempt < max_attempts - 1:
                        logger.warning(
                            "Falha na tentativa %d (%s); a rodar proxy Webshare...",
                            attempt + 1,
                            exc,
                        )
                        self._set_proxy(next_proxy)
                        continue
                if attempt < max_attempts - 1:
                    time.sleep(1.0)
                    continue
                raise last_exc

        raise RuntimeError(f"Falha após {max_attempts} tentativas: {last_exc}")

    def _get_nonce(self) -> str:
        ts = int(time.time() * 1000)
        payload = self._get_json_with_retry(PIL_GET_NONCE_URL, {"timestamp": ts}, timeout=25)
        nonce = payload.get("n") or ""
        if not nonce:
            raise RuntimeError("Não foi possível obter token (nonce) da PIL.")
        return str(nonce)

    def _query_module(self, module: str, ref_no: str, nonce: str) -> dict[str, Any]:
        ts = int(time.time() * 1000)
        return self._get_json_with_retry(
            PIL_TRACK_API_URL,
            {"module": module, "refNo": ref_no, "n": nonce, "timestamp": ts},
            timeout=30,
        )

    def track_one(self, raw_code: str, nonce: str) -> PILTrackingItem:
        code = raw_code.strip().upper()
        if not code:
            return PILTrackingItem(tracking_number="", found=False, error="INVALID_CODE")

        # Ordem de módulos conforme o formato do código (Contentor vs BL/Booking)
        if CONTAINER_RE.match(code):
            modules = ("TrackContStatus", "TrackTraceBL", "TrackTraceJob")
        else:
            modules = ("TrackTraceBL", "TrackTraceJob", "TrackContStatus")

        for module in modules:
            data = self._query_module(module, code, nonce)
            if data.get("success") and data.get("data"):
                return _parse_pil_html(code, str(data["data"]))
            # Se for contentor ISO válido e TrackContStatus devolver erro "No data found",
            # não vale a pena gastar mais chamadas nos outros módulos.
            if module == "TrackContStatus" and CONTAINER_RE.match(code):
                break

        return PILTrackingItem(tracking_number=code, found=False, error="NOT_FOUND")

    def track_batch(self, tracking_numbers: list[str]) -> list[PILTrackingItem]:
        results: list[PILTrackingItem] = []
        try:
            nonce = self._get_nonce()
        except Exception as exc:
            logger.exception("Erro ao obter nonce da PIL")
            return [
                PILTrackingItem(
                    tracking_number=c.strip().upper(),
                    found=False,
                    error=f"PIL_AUTH_ERROR: {exc}",
                )
                for c in tracking_numbers
            ]

        for raw_code in tracking_numbers:
            code = raw_code.strip().upper()
            try:
                item = self.track_one(code, nonce)
                results.append(item)
            except Exception as exc:
                logger.warning("Erro ao consultar %s na PIL: %s", code, exc)
                results.append(
                    PILTrackingItem(
                        tracking_number=code,
                        found=False,
                        error=f"ERROR: {type(exc).__name__}",
                    )
                )
        return results


def _track_pil_batch(tracking_numbers: list[str]) -> list[PILTrackingItem]:
    client = PILClient()
    return client.track_batch(tracking_numbers)


# ---------------------------------------------------------------------------
# Aplicação FastAPI
# ---------------------------------------------------------------------------

app = FastAPI(
    title="API de Rastreio PIL",
    description="Consulta em lote de contentores, BL e Bookings na PIL.",
    version="2.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def verify_api_key(x_api_key: str | None = Header(default=None)) -> None:
    expected = os.getenv("API_KEY", "").strip()
    if expected and x_api_key != expected:
        raise HTTPException(
            status_code=401,
            detail="API key inválida ou ausente no header X-API-Key.",
        )


@app.get("/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "carrier": "PIL",
        "time": datetime.now(timezone.utc).isoformat(),
        **proxy_manager.status(),
    }


@app.post(
    "/track",
    response_model=list[PILTrackingItem],
    response_model_exclude_none=True,
    dependencies=[Depends(verify_api_key)],
)
async def track_batch(payload: BatchTrackRequest) -> list[PILTrackingItem]:
    return await run_in_threadpool(_track_pil_batch, payload.trackingNumbers)


@app.get(
    "/track/PIL/{tracking_number}",
    response_model=PILTrackingItem,
    response_model_exclude_none=True,
    dependencies=[Depends(verify_api_key)],
)
async def track_single_get(tracking_number: str) -> PILTrackingItem:
    results = await run_in_threadpool(_track_pil_batch, [tracking_number])
    return results[0]


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "rastreio_contentores:app",
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "8000")),
        reload=False,
    )

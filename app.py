#!/usr/bin/env python3
"""Servidor web local para navegar no catálogo e gerenciar downloads."""
from __future__ import annotations

import json
import hashlib
import hmac
import importlib.util
import logging
import asyncio
import faulthandler
from importlib.metadata import PackageNotFoundError, version as package_version
import os
import platform
import queue
import re
import shutil
import sqlite3
import sys
import threading
import time
import traceback
import unicodedata
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from urllib.parse import quote, urlsplit

import requests
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from starlette.concurrency import run_in_threadpool
from fastapi.staticfiles import StaticFiles

import saimo_core as core
import saimo_en
import saimo_veranimi

load_dotenv()
faulthandler.enable()
logger = logging.getLogger("saimo")
LOG_LEVEL = os.getenv("SAIMO_LOG_LEVEL", "INFO").upper()
logger.setLevel(getattr(logging, LOG_LEVEL, logging.INFO))
DB = Path(os.getenv("SAIMO_DB", "./data/catalog.db")).expanduser().resolve()
TOKEN = os.getenv("SAIMO_TOKEN", "")
TMDB_TOKEN = os.getenv("SAIMO_TMDB_TOKEN", "").strip()
TMDB_API_KEY = os.getenv("SAIMO_TMDB_API_KEY", "").strip()
PARALELO = max(1, min(8, int(os.getenv("SAIMO_PARALLEL", "2"))))
RESOLVER_PARALLELO = max(1, min(10, int(os.getenv("SAIMO_RESOLVER_PARALLEL", "2"))))
PROGRESS_SAVE_INTERVAL = max(1.0, float(os.getenv("SAIMO_PROGRESS_SAVE_INTERVAL", "5")))
STORAGE_CACHE_TTL = max(1.0, float(os.getenv("SAIMO_STORAGE_CACHE_TTL", "60")))
POLLING_ACTIVE_INTERVAL_MS = max(1000, int(os.getenv("SAIMO_POLLING_ACTIVE_INTERVAL_MS", "3000")))
POLLING_IDLE_INTERVAL_MS = max(5000, int(os.getenv("SAIMO_POLLING_IDLE_INTERVAL_MS", "30000")))
CATALOG_SYNC_POLL_INTERVAL_MS = max(1000, int(os.getenv("SAIMO_CATALOG_SYNC_POLL_INTERVAL_MS", "5000")))
STORAGE_POLL_INTERVAL_MS = max(10000, int(os.getenv("SAIMO_STORAGE_POLL_INTERVAL_MS", "60000")))
RESOLVER_TIMEOUT_SECONDS = max(1, int(os.getenv("SAIMO_RESOLVER_TIMEOUT_SECONDS", "300")))
DOWNLOAD_TIMEOUT_SECONDS = max(1, int(os.getenv("SAIMO_DOWNLOAD_TIMEOUT_SECONDS", "300")))
MAX_RESOLVER_TIMEOUT_RETRIES = 3


def _timeout_label(seconds: int) -> str:
    if seconds >= 60 and seconds % 60 == 0:
        minutes = seconds // 60
        return f"{minutes} minuto" if minutes == 1 else f"{minutes} minutos"
    return f"{seconds} segundo" if seconds == 1 else f"{seconds} segundos"


POSTERS = Path(os.getenv("SAIMO_POSTERS", "./static/posters")).expanduser().resolve()
fila: queue.Queue = queue.Queue()
fila_download: queue.Queue = queue.Queue(maxsize=RESOLVER_PARALLELO)
SEARCH_FTS = False
controles: dict[int, core.DownloadControl] = {}
controle_lock = threading.Lock()
ids_enfileirados: set[int] = set()
fila_lock = threading.Lock()
catalog_sync_lock = threading.Lock()
catalog_sync_cancel = threading.Event()
catalog_sync_thread: threading.Thread | None = None
catalog_sync_lock_en = threading.Lock()
catalog_sync_cancel_en = threading.Event()
catalog_sync_thread_en: threading.Thread | None = None
catalog_sync_lock_veranimi = threading.Lock()
catalog_sync_cancel_veranimi = threading.Event()
catalog_sync_thread_veranimi: threading.Thread | None = None
worker_shutdown = threading.Event()
worker_threads: list[threading.Thread] = []
active_progress: dict[int, dict[str, float | int]] = {}
active_progress_lock = threading.Lock()
storage_cache_lock = threading.Lock()
storage_cache: tuple[float, dict[str, int | str | float]] | None = None


@asynccontextmanager
async def lifespan(application):
    if core.MIN_DOWNLOAD_FILESYSTEM_BYTES:
        core.check_download_filesystem()
    DB.parent.mkdir(parents=True, exist_ok=True)
    Path(core.DESTINO).mkdir(parents=True, exist_ok=True)
    POSTERS.mkdir(parents=True, exist_ok=True)
    worker_shutdown.clear()
    with fila_lock:
        ids_enfileirados.clear()
    preparar_armazenamento()
    worker_threads.clear()
    worker_threads.extend(
        threading.Thread(target=worker, daemon=True, name=f"saimo-resolve-{index + 1}")
        for index in range(RESOLVER_PARALLELO)
    )
    worker_threads.extend(
        threading.Thread(target=download_worker, daemon=True, name=f"saimo-download-{index + 1}")
        for index in range(PARALELO)
    )
    for thread in worker_threads:
        thread.start()
    try:
        yield
    finally:
        worker_shutdown.set()
        catalog_sync_cancel.set()
        catalog_sync_cancel_en.set()
        catalog_sync_cancel_veranimi.set()
        with controle_lock:
            for control in tuple(controles.values()):
                control.pause()
        await asyncio.to_thread(_stop_background_workers)


app = FastAPI(title="Saimo local", version="1.0.0", lifespan=lifespan)


@app.get("/health", include_in_schema=False)
def health():
    return {"status": "ok"}


@app.middleware("http")
async def cache_static_posters(req: Request, call_next):
    response = await call_next(req)
    if req.url.path.startswith("/posters/"):
        response.headers.setdefault("Cache-Control", "public, max-age=86400")
    return response
ALPHA_VARIANTS = {
    "A": "aáàâãäåāăą", "C": "cçćč", "E": "eéèêëēĕėęě",
    "I": "iíìîïīĭįı", "N": "nñńňņ", "O": "oóòôõöøōŏő",
    "S": "sśšşṣ", "U": "uúùûüūŭůűų", "Y": "yýÿŷ",
    "Z": "zżžź",
}


def condicao_letra(letter: str, column: str = "titulo_norm") -> tuple[str, list[str]]:
    letter = letter.strip().upper()
    if len(letter) != 1 or letter not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ":
        raise HTTPException(400, "letra deve ser de A a Z")
    variants = ALPHA_VARIANTS.get(letter, letter.lower())
    ranges = []
    values = []
    for char in variants:
        low = char.casefold()
        high = chr(ord(low[-1]) + 1)
        ranges.append(f"({column}>=? AND {column}<?)")
        values.extend((low, high))
    return "(" + " OR ".join(ranges) + ")", values


def normalizar_busca(value: object) -> str:
    """Normaliza texto para buscas que ignoram acentos e caixa."""
    text = unicodedata.normalize("NFKD", str(value or "").casefold())
    text = "".join(char for char in text if not unicodedata.combining(char))
    return " ".join(text.split())


def condicao_texto(coluna: str, termo: str) -> tuple[str, list[str]]:
    escaped = normalizar_busca(termo).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"normalizar_busca(ifnull({coluna},'')) LIKE ? ESCAPE '\\'", [f"%{escaped}%"]


def enfileirar(task: tuple) -> None:
    job_id = int(task[0])
    with fila_lock:
        if job_id not in ids_enfileirados:
            ids_enfileirados.add(job_id)
            fila.put(task)


def limpar_dados_job(output_base: str) -> None:
    """Remove apenas os arquivos pertencentes ao job cancelado."""
    base = Path(output_base).resolve()
    root = Path(core.DESTINO).resolve()
    if not base.is_relative_to(root):
        return
    final = Path(str(base) + ".mp4")
    for path in (final, Path(str(final) + ".part")):
        try:
            path.unlink(missing_ok=True)
        except IsADirectoryError:
            shutil.rmtree(path, ignore_errors=True)
    shutil.rmtree(Path(str(final) + ".segs"), ignore_errors=True)
    try:
        base.parent.rmdir()
    except OSError:
        pass


def grupo_episodio_serie(titulo: str, tipo: str | None = None):
    """Retorna a chave e os rótulos de um job de episódio, se o título combinar."""
    if tipo not in (None, "s"):
        return None
    match = re.fullmatch(
        r"(?P<serie>.+?)\s+S(?P<temporada>\d{1,3})E(?P<episodio>\d{1,3})"
        r"(?:\s+\[(?P<versao>[^\]]+)\])?",
        str(titulo or "").strip(), re.IGNORECASE)
    if not match:
        return None
    serie = match.group("serie").strip()
    temporada = int(match.group("temporada"))
    versao = (match.group("versao") or "").strip()
    chave = (serie.casefold(), temporada, versao.casefold())
    return chave, serie, temporada, versao


def limpar_progresso_job(output_base: str) -> None:
    """Remove apenas temporários de um job pausado, preservando arquivos finais."""
    base = Path(output_base).resolve()
    root = Path(core.DESTINO).resolve()
    if not base.is_relative_to(root):
        return
    final = Path(str(base) + ".mp4")
    Path(str(final) + ".part").unlink(missing_ok=True)
    shutil.rmtree(Path(str(final) + ".segs"), ignore_errors=True)
    try:
        base.parent.rmdir()
    except OSError:
        pass


def db() -> sqlite3.Connection:
    con = sqlite3.connect(DB, timeout=30, check_same_thread=False)
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("PRAGMA synchronous=NORMAL")
    con.create_function("normalizar_busca", 1, normalizar_busca, deterministic=True)
    con.row_factory = sqlite3.Row
    return con


@contextmanager
def session():
    con = db()
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def checar(req: Request) -> None:
    if TOKEN and req.headers.get("x-token") != TOKEN:
        raise HTTPException(401, "token inválido")


def preparar_armazenamento() -> None:
    """Migra a tabela de jobs e recupera tarefas persistidas após reinício."""
    global SEARCH_FTS
    with session() as con:
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA synchronous=NORMAL")
        con.executescript("""
        CREATE TABLE IF NOT EXISTS items(
          id INTEGER PRIMARY KEY, tipo TEXT NOT NULL, titulo TEXT NOT NULL,
          titulo_norm TEXT NOT NULL, ano TEXT NOT NULL DEFAULT '', letra TEXT,
          pedaco INTEGER DEFAULT 0, poster TEXT, generos TEXT DEFAULT '',
          sinopse TEXT DEFAULT '', fontes TEXT DEFAULT '{}', eps INTEGER DEFAULT 0,
          tmdb_id INTEGER, atores TEXT DEFAULT '', diretores TEXT DEFAULT '',
          destaque INTEGER DEFAULT 0, UNIQUE(tipo, titulo, ano));
        CREATE TABLE IF NOT EXISTS episodes(
          item_id INTEGER NOT NULL, temp INTEGER NOT NULL, ep INTEGER NOT NULL,
          versao TEXT NOT NULL, fontes TEXT NOT NULL DEFAULT '[]',
          PRIMARY KEY(item_id, temp, ep, versao));
        CREATE INDEX IF NOT EXISTS ix_busca ON items(titulo_norm);
        CREATE INDEX IF NOT EXISTS ix_tipo ON items(tipo, letra);
        CREATE INDEX IF NOT EXISTS ix_episode_item ON episodes(item_id, temp, ep);
        """)
        item_columns = {row[1] for row in con.execute("PRAGMA table_info(items)")}
        if "idioma" not in item_columns:
            con.execute("ALTER TABLE items ADD COLUMN idioma TEXT DEFAULT 'pt'")
        if "tmdb_id" not in item_columns:
            con.execute("ALTER TABLE items ADD COLUMN tmdb_id INTEGER")
        if "atores" not in item_columns:
            con.execute("ALTER TABLE items ADD COLUMN atores TEXT DEFAULT ''")
        if "diretores" not in item_columns:
            con.execute("ALTER TABLE items ADD COLUMN diretores TEXT DEFAULT ''")
        for column in ("titulo_en", "titulo_en_norm", "poster_en"):
            if column not in item_columns:
                con.execute(f"ALTER TABLE items ADD COLUMN {column} TEXT")
        con.execute("CREATE INDEX IF NOT EXISTS ix_items_catalog_pt "
                    "ON items(destaque DESC,titulo COLLATE NOCASE)")
        con.execute("CREATE INDEX IF NOT EXISTS ix_items_catalog_en "
                    "ON items(destaque DESC,(coalesce(nullif(titulo_en,''),titulo)) COLLATE NOCASE)")
        con.execute("""CREATE TABLE IF NOT EXISTS jobs(
            id INTEGER PRIMARY KEY, titulo TEXT NOT NULL, arquivo TEXT, status TEXT NOT NULL,
            pct REAL DEFAULT 0, erro TEXT, criado TEXT DEFAULT CURRENT_TIMESTAMP,
            concluido_em TEXT, erro_em TEXT, task_json TEXT, bytes_done INTEGER DEFAULT 0, bytes_total INTEGER DEFAULT 0,
            item_id INTEGER, hidden INTEGER DEFAULT 0, aviso TEXT, iniciado_em TEXT, resolvendo_desde TEXT,
            baixando_desde TEXT,
            resolver_timeouts INTEGER NOT NULL DEFAULT 0)""")
        columns = {row[1] for row in con.execute("PRAGMA table_info(jobs)")}
        if "task_json" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN task_json TEXT")
        if "bytes_done" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN bytes_done INTEGER DEFAULT 0")
        if "bytes_total" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN bytes_total INTEGER DEFAULT 0")
        if "item_id" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN item_id INTEGER")
        if "hidden" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN hidden INTEGER DEFAULT 0")
        if "aviso" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN aviso TEXT")
        if "concluido_em" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN concluido_em TEXT")
        # Versões anteriores preencheram horários ausentes com `criado`, que é o início do job.
        # Limpe esses valores apenas uma vez para não apresentar o início como conclusão.
        if con.execute("PRAGMA user_version").fetchone()[0] < 1:
            con.execute("UPDATE jobs SET concluido_em=NULL WHERE status='concluido' "
                        "AND concluido_em=criado")
            con.execute("PRAGMA user_version=1")
        if "erro_em" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN erro_em TEXT")
        if "diagnostico" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN diagnostico TEXT")
        if "iniciado_em" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN iniciado_em TEXT")
        if "resolvendo_desde" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN resolvendo_desde TEXT")
        if "baixando_desde" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN baixando_desde TEXT")
        if "resolver_timeouts" not in columns:
            con.execute("ALTER TABLE jobs ADD COLUMN resolver_timeouts INTEGER NOT NULL DEFAULT 0")
        for row in con.execute(
                "SELECT id,criado,diagnostico FROM jobs WHERE status='erro' AND erro_em IS NULL").fetchall():
            error_at = row["criado"]
            try:
                captured_at = json.loads(row["diagnostico"] or "{}").get("capturado_em")
                if captured_at:
                    error_time = datetime.fromisoformat(str(captured_at).replace("Z", "+00:00"))
                    if error_time.tzinfo:
                        error_time = error_time.astimezone(timezone.utc).replace(tzinfo=None)
                    error_at = error_time.isoformat(sep=" ", timespec="microseconds")
            except (AttributeError, TypeError, ValueError):
                pass
            con.execute("UPDATE jobs SET erro_em=? WHERE id=?", (error_at, row["id"]))
        con.execute("CREATE INDEX IF NOT EXISTS ix_jobs_item_status ON jobs(item_id,status)")
        con.execute("CREATE INDEX IF NOT EXISTS ix_jobs_hidden_status_id ON jobs(hidden,status,id DESC)")
        con.execute("CREATE INDEX IF NOT EXISTS ix_jobs_hidden_status_error ON jobs(hidden,status,erro_em DESC,id DESC)")
        con.execute("CREATE INDEX IF NOT EXISTS ix_jobs_hidden_status_completed "
                    "ON jobs(hidden,status,COALESCE(concluido_em,criado) DESC,id DESC)")
        con.execute("CREATE INDEX IF NOT EXISTS ix_jobs_completed_file_path ON jobs(arquivo,id DESC) "
                    "WHERE status='concluido' AND arquivo IS NOT NULL AND arquivo!=''")
        con.executescript("""
        CREATE TABLE IF NOT EXISTS catalog_sync_status(
          id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL DEFAULT 'ocioso',
          fase TEXT, atual TEXT, processados INTEGER NOT NULL DEFAULT 0, total INTEGER NOT NULL DEFAULT 0,
          feed INTEGER NOT NULL DEFAULT 0, feeds INTEGER NOT NULL DEFAULT 0,
          iniciado TEXT, finalizado TEXT, ultima_concluida TEXT, erro TEXT, cancelar INTEGER NOT NULL DEFAULT 0);
        INSERT OR IGNORE INTO catalog_sync_status(id,status) VALUES(1,'ocioso');
        CREATE TABLE IF NOT EXISTS catalog_sync_meta(id INTEGER PRIMARY KEY CHECK(id=1), baseline_ativo INTEGER NOT NULL DEFAULT 0);
        INSERT OR IGNORE INTO catalog_sync_meta(id,baseline_ativo) VALUES(1,0);
        CREATE TABLE IF NOT EXISTS catalog_sync_baseline_items(
          id INTEGER PRIMARY KEY, tipo TEXT NOT NULL, titulo TEXT NOT NULL, ano TEXT NOT NULL DEFAULT '');
        CREATE TABLE IF NOT EXISTS catalog_sync_baseline_episodes(
          item_id INTEGER NOT NULL, temp INTEGER NOT NULL, ep INTEGER NOT NULL, versao TEXT NOT NULL,
          PRIMARY KEY(item_id,temp,ep,versao));
        CREATE TABLE IF NOT EXISTS catalog_sync_changes(
          id INTEGER PRIMARY KEY AUTOINCREMENT, tipo TEXT NOT NULL, item_id INTEGER,
          item_tipo TEXT NOT NULL, titulo TEXT NOT NULL, ano TEXT NOT NULL DEFAULT '',
          temp INTEGER, ep INTEGER, versao TEXT);
        CREATE INDEX IF NOT EXISTS ix_catalog_changes_type ON catalog_sync_changes(tipo,item_id);
        UPDATE catalog_sync_status SET status='interrompido',fase='Interrompido',
          atual='A aplicação foi reiniciada durante a atualização',finalizado=CURRENT_TIMESTAMP
          WHERE status='executando';
        CREATE TABLE IF NOT EXISTS catalog_sync_status_en(
          id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL DEFAULT 'ocioso',
          fase TEXT, atual TEXT, processados INTEGER NOT NULL DEFAULT 0, total INTEGER NOT NULL DEFAULT 0,
          feed INTEGER NOT NULL DEFAULT 0, feeds INTEGER NOT NULL DEFAULT 0,
          iniciado TEXT, finalizado TEXT, ultima_concluida TEXT, erro TEXT, cancelar INTEGER NOT NULL DEFAULT 0);
        INSERT OR IGNORE INTO catalog_sync_status_en(id,status) VALUES(1,'ocioso');
        UPDATE catalog_sync_status_en SET status='interrompido',fase='Interrompido',
          atual='A aplicação foi reiniciada durante a atualização',finalizado=CURRENT_TIMESTAMP
          WHERE status='executando';
        CREATE TABLE IF NOT EXISTS catalog_sync_status_veranimi(
          id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL DEFAULT 'ocioso',
          fase TEXT, atual TEXT, processados INTEGER NOT NULL DEFAULT 0,
          total INTEGER NOT NULL DEFAULT 0, iniciado TEXT, finalizado TEXT,
          erro TEXT, cancelar INTEGER NOT NULL DEFAULT 0);
        INSERT OR IGNORE INTO catalog_sync_status_veranimi(id,status) VALUES(1,'ocioso');
        CREATE TABLE IF NOT EXISTS veranimi_items(
          item_id INTEGER PRIMARY KEY, anime_id INTEGER NOT NULL, anime_url TEXT NOT NULL,
          atualizado INTEGER NOT NULL, episodios_atualizado INTEGER NOT NULL DEFAULT 0);
        UPDATE catalog_sync_status_veranimi SET status='interrompido',fase='Interrompido',
          atual='A aplicação foi reiniciada durante a atualização',finalizado=CURRENT_TIMESTAMP
          WHERE status='executando';
        """)
        status_columns = {row[1] for row in con.execute("PRAGMA table_info(catalog_sync_status)")}
        if "ultima_concluida" not in status_columns:
            con.execute("ALTER TABLE catalog_sync_status ADD COLUMN ultima_concluida TEXT")
        has_items = con.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='items'").fetchone()
        if has_items:
            search_exists = con.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='item_search'").fetchone()
            try:
                con.execute("""CREATE VIRTUAL TABLE IF NOT EXISTS item_search USING fts5(
                    titulo_norm, content='items', content_rowid='id', tokenize='trigram')""")
                con.executescript("""
                CREATE TRIGGER IF NOT EXISTS items_search_ai AFTER INSERT ON items BEGIN
                  INSERT INTO item_search(rowid,titulo_norm) VALUES(new.id,new.titulo_norm);
                END;
                CREATE TRIGGER IF NOT EXISTS items_search_ad AFTER DELETE ON items BEGIN
                  INSERT INTO item_search(item_search,rowid,titulo_norm)
                  VALUES('delete',old.id,old.titulo_norm);
                END;
                CREATE TRIGGER IF NOT EXISTS items_search_au AFTER UPDATE OF titulo_norm ON items BEGIN
                  INSERT INTO item_search(item_search,rowid,titulo_norm)
                  VALUES('delete',old.id,old.titulo_norm);
                  INSERT INTO item_search(rowid,titulo_norm) VALUES(new.id,new.titulo_norm);
                END;
                """)
                if not search_exists:
                    con.execute("INSERT INTO item_search(item_search) VALUES('rebuild')")
                SEARCH_FTS = True
            except sqlite3.OperationalError:
                # SQLite sem o tokenizer trigram continua funcionando com LIKE.
                SEARCH_FTS = False

        pending = con.execute("SELECT id,titulo,status,task_json FROM jobs "
                              "WHERE hidden=0 AND status IN "
                "('fila','resolvendo','aguardando_download','baixando','pausando','pausado','cancelando')").fetchall()
        for row in pending:
            try:
                if row["status"] in ("pausado", "pausando"):
                    con.execute("UPDATE jobs SET status='pausado',erro=NULL WHERE id=?", (row["id"],))
                    continue
                payload = json.loads(row["task_json"] or "")
                task = (int(row["id"]), row["titulo"], payload["sources"], payload["output_base"])
                if row["status"] == "cancelando":
                    limpar_dados_job(payload["output_base"])
                    con.execute("UPDATE jobs SET status='cancelado',pct=0 WHERE id=?", (row["id"],))
                    continue
                con.execute("UPDATE jobs SET status='fila',erro=NULL,diagnostico=NULL,erro_em=NULL WHERE id=?", (row["id"],))
                enfileirar(task)
            except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                con.execute("UPDATE jobs SET status='erro',erro=?,erro_em=CURRENT_TIMESTAMP WHERE id=?",
                            ("job antigo sem dados para recuperação; enfileire novamente", row["id"]))


def ticket_media(relative: str) -> str:
    encoded_path = quote(relative, safe="/")
    if not TOKEN:
        return f"/media/{encoded_path}"
    expires = int(time.time()) + 1800
    message = f"{relative}\n{expires}".encode("utf-8")
    signature = hmac.new(TOKEN.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return f"/media/{encoded_path}?expires={expires}&sig={signature}"


def validar_ticket(relative: str, expires: int, signature: str) -> bool:
    if not TOKEN or expires < int(time.time()) or expires > int(time.time()) + 1800:
        return False
    message = f"{relative}\n{expires}".encode("utf-8")
    expected = hmac.new(TOKEN.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


def criar_sessao_media() -> tuple[str, int]:
    expires = int(time.time()) + 86400
    message = f"media-session\n{expires}".encode("utf-8")
    signature = hmac.new(TOKEN.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return f"{expires}.{signature}", expires


def validar_sessao_media(value: str) -> bool:
    try:
        raw_expiry, signature = value.split(".", 1)
        expires = int(raw_expiry)
    except (ValueError, AttributeError):
        return False
    if not TOKEN or expires < int(time.time()) or expires > int(time.time()) + 86400:
        return False
    message = f"media-session\n{expires}".encode("utf-8")
    expected = hmac.new(TOKEN.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


_DIAG_URL_RE = re.compile(r"https?://[^\s\"'<>]+", re.IGNORECASE)


def _diagnostico_url(value: str) -> str:
    """Mantém host/caminho para análise, removendo query, fragmento e credenciais."""
    punctuation = ".,);]}>"
    raw = value.rstrip(punctuation)
    suffix = value[len(raw):]
    try:
        parsed = urlsplit(raw)
        host = parsed.hostname or ""
        if not host:
            return "[URL omitida]" + suffix
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port else ""
        path = re.sub(r"(?i)/(token|key|api-key|signature|sig|auth|session|jwt)/[^/]+",
                      r"/\1/[REDACTED]", parsed.path)[:300]
        return f"{parsed.scheme}://{host}{port}{path}{suffix}"
    except (ValueError, UnicodeError):
        return "[URL omitida]" + suffix


def _sanitizar_diagnostico_texto(value: object, limite: int = 6000) -> str:
    text = str(value or "")
    text = _DIAG_URL_RE.sub(lambda match: _diagnostico_url(match.group(0)), text)
    text = re.sub(r"(?i)\bBearer\s+[^\s,;]+", "Bearer [REDACTED]", text)
    text = re.sub(
        r"(?i)\b(cookie|set-cookie|authorization|proxy-authorization|x-api-key|"
        r"api[_-]?key|access[_-]?token|refresh[_-]?token|token|signature|sig|password)"
        r"([\"']?\s*[:=]\s*[\"']?)[^\s,;\"']+",
        r"\1\2[REDACTED]", text)
    return text[:limite]


def _sanitizar_diagnostico_objeto(value: object):
    if isinstance(value, str):
        return _sanitizar_diagnostico_texto(value)
    if isinstance(value, list):
        return [_sanitizar_diagnostico_objeto(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _sanitizar_diagnostico_objeto(item) for key, item in value.items()}
    if value is None or isinstance(value, (int, float, bool)):
        return value
    return _sanitizar_diagnostico_texto(value)


def _resumo_fontes_diagnostico(sources: object) -> list[dict]:
    if not isinstance(sources, list):
        return []
    output = []
    for source in sources[:30]:
        if isinstance(source, str):
            output.append({"url": _sanitizar_diagnostico_texto(source, 500)})
            continue
        if not isinstance(source, dict):
            output.append({"tipo": type(source).__name__})
            continue
        item = {}
        for key in ("provider", "kind", "tmdb", "tmdb_id", "season", "episode", "max_h",
                    "quality", "height", "duration"):
            value = source.get(key)
            if isinstance(value, (str, int, float, bool)):
                item[key] = value
        for key in ("url", "audio_url", "embed", "embed_url", "referer", "referrer"):
            value = source.get(key)
            if isinstance(value, str) and value:
                item[key] = _sanitizar_diagnostico_texto(value, 500)
        header_names = set()
        safe_header_values = {}
        for key in ("headers", "http_headers", "audio_headers"):
            value = source.get(key)
            if isinstance(value, dict):
                header_names.update(str(name)[:100] for name in value)
                for name, header_value in value.items():
                    if str(name).lower() in ("referer", "origin", "user-agent") and isinstance(header_value, str):
                        safe_header_values[str(name)] = _sanitizar_diagnostico_texto(header_value, 500)
        if header_names:
            item["headers_enviados_nomes"] = sorted(header_names)
        if safe_header_values:
            item["headers_visiveis_sanitizados"] = safe_header_values
        output.append(item or {"tipo": "descritor sem campos reconhecidos"})
    return output


def _tentativas_do_erro(error: object, phase: str = "resolvendo fontes") -> list[dict]:
    text = str(error or "")
    text = re.sub(r"^(?:ResolveError|RuntimeError):\s*", "", text)
    text = re.sub(r"^sem_fontes:\s*", "", text)
    # Resolve EN agrega falhas individuais com separador ';'; preservamos cada
    # segmento legível para que a tentativa de cada provider apareça no relatório.
    parts = [part.strip() for part in text.split(";") if part.strip()]
    attempts = []
    for part in parts[:20]:
        provider, separator, message = part.partition(":")
        attempts.append({
            "fonte": _sanitizar_diagnostico_texto(provider.strip(), 100) if separator else "resolução",
            "fase": phase,
            "erro": _sanitizar_diagnostico_texto(message.strip() if separator else part, 1000),
        })
    return attempts


def _runtime_diagnostico() -> dict:
    def instalado(module: str) -> bool:
        try:
            return importlib.util.find_spec(module) is not None
        except (ImportError, ValueError):
            return False

    def versao(package: str) -> str | None:
        try:
            return package_version(package)
        except PackageNotFoundError:
            return None

    chromium_candidates = []
    try:
        browser_root = Path(os.getenv("PLAYWRIGHT_BROWSERS_PATH") or Path.home() / ".cache/ms-playwright")
        for pattern in ("chromium-*/chrome-linux/chrome", "chromium-*/chrome-linux64/chrome",
                        "chromium-*/chrome-win/chrome.exe", "chromium-*/chrome-mac/Chromium.app/Contents/MacOS/Chromium"):
            chromium_candidates.extend(browser_root.glob(pattern))
    except (OSError, RuntimeError):
        pass
    try:
        disk_free = shutil.disk_usage(core.DESTINO).free
    except OSError:
        disk_free = None

    return {
        "python": sys.version.split()[0],
        "executavel_python": sys.executable,
        "sistema": platform.platform(aliased=True, terse=True),
        "arquitetura": platform.machine(),
        "ffmpeg": shutil.which("ffmpeg"),
        "pasta_download": core.DESTINO,
        "espaco_livre_download_bytes": disk_free,
        "yt_dlp_executavel": shutil.which(saimo_en.YTDLP),
        "yt_dlp_instalado": instalado("yt_dlp"),
        "yt_dlp_versao": versao("yt-dlp"),
        "playwright_instalado": instalado("playwright"),
        "playwright_versao": versao("playwright"),
        "chromium_executavel": str(chromium_candidates[0]) if chromium_candidates else None,
        "config_download": {
            "workers_paralelos": PARALELO,
            "workers_resolucao": RESOLVER_PARALLELO,
            "download_timeout_segundos": DOWNLOAD_TIMEOUT_SECONDS,
            "pt_timeout_segundos": core.TIMEOUT,
            "pt_tentativas": core.TENTATIVAS,
            "segmentos_paralelos": core.SEGMENTOS,
            "en_timeout_segundos": saimo_en.TIMEOUT,
            "en_max_providers": saimo_en.MAX_PROVIDERS,
            "en_max_candidatos": saimo_en.MAX_CANDIDATOS,
        },
    }


def _montar_diagnostico_job(job_id: int, title: str, task_data: dict, phase: str,
                            error: object, attempts: list[dict] | None = None,
                            exception_type: str | None = None,
                            traceback_text: str | None = None,
                            progress: dict | None = None,
                            created_at: str | None = None) -> dict:
    task_data = task_data if isinstance(task_data, dict) else {}
    sources = task_data.get("sources")
    output_base = task_data.get("output_base")
    request_data = {
        "versao": task_data.get("version", "dub/leg ou não informada"),
        "qualidade_maxima": task_data.get("max_h"),
        "offset_provider": task_data.get("provider_offset"),
        "tipo_tmdb": task_data.get("kind"),
        "tmdb_id": task_data.get("tmdb_id"),
        "temporada": task_data.get("season"),
        "episodio": task_data.get("episode"),
        "legenda_solicitada": task_data.get("legenda"),
        "arquivo_destino": Path(str(output_base)).name if output_base else None,
        "quantidade_fontes": len(sources) if isinstance(sources, list) else None,
        "fontes": _resumo_fontes_diagnostico(sources),
        "candidatos_resolvidos": _resumo_fontes_diagnostico(
            task_data.get("_diagnostic_resolved_candidates")),
    }
    clean_attempts = attempts if attempts is not None else _tentativas_do_erro(error)
    request_data = _sanitizar_diagnostico_objeto(request_data)
    clean_attempts = _sanitizar_diagnostico_objeto(clean_attempts)
    return {
        "versao_schema": 1,
        "capturado_em": datetime.now(timezone.utc).isoformat(),
        "job": {"id": int(job_id), "titulo": _sanitizar_diagnostico_texto(title, 300),
                "estado": "erro", "fase": _sanitizar_diagnostico_texto(phase, 120),
                "criado_em": created_at},
        "falha": {"tipo": exception_type or "DownloadError",
                  "mensagem": _sanitizar_diagnostico_texto(error, 3000)},
        "progresso": progress or {},
        "solicitacao": request_data,
        "tentativas": clean_attempts[:30],
        "ambiente": _runtime_diagnostico(),
        "traceback": _sanitizar_diagnostico_texto(traceback_text, 12000) if traceback_text else None,
    }


def _salvar_diagnostico_job(con: sqlite3.Connection, job_id: int, title: str,
                            task_data: dict, phase: str, error: object,
                            attempts: list[dict] | None = None,
                            exception_type: str | None = None,
                            traceback_text: str | None = None) -> str:
    row = con.execute("SELECT criado,pct,bytes_done,bytes_total FROM jobs WHERE id=?", (job_id,)).fetchone()
    progress = ({"percentual": row["pct"], "bytes_baixados": row["bytes_done"],
                 "bytes_totais": row["bytes_total"]} if row else {})
    report = _montar_diagnostico_job(job_id, title, task_data, phase, error, attempts,
                                     exception_type, traceback_text, progress,
                                     row["criado"] if row else None)
    return json.dumps(report, ensure_ascii=False)


def _liberar_controle(job_id: int, control: core.DownloadControl) -> None:
    with controle_lock:
        if controles.get(job_id) is control:
            controles.pop(job_id, None)


def _stop_background_workers() -> None:
    for thread in (catalog_sync_thread, catalog_sync_thread_en):
        if thread and thread.is_alive():
            thread.join(timeout=5)
    for _ in range(RESOLVER_PARALLELO):
        fila.put(None)
    for _ in range(PARALELO):
        fila_download.put(None)
    deadline = time.monotonic() + 50
    for thread in worker_threads:
        thread.join(timeout=max(0, deadline - time.monotonic()))
        if thread.is_alive():
            logger.warning("Worker %s did not stop before the shutdown deadline", thread.name)


def worker() -> None:
    """Resolve fontes e libera o worker para cuidar do próximo item da fila."""
    while True:
        task = fila.get()
        if task is None:
            fila.task_done()
            break
        job_id, title, sources, output_base = task
        with fila_lock:
            ids_enfileirados.discard(int(job_id))
        if worker_shutdown.is_set():
            fila.task_done()
            continue
        con = db()
        control = core.DownloadControl()
        phase = "inicializando"
        task_data = {}
        handed_off = False
        try:
            with controle_lock:
                controles[job_id] = control
                claimed = con.execute("UPDATE jobs SET status='resolvendo',resolvendo_desde=CURRENT_TIMESTAMP,"
                                      "iniciado_em=COALESCE(iniciado_em,CURRENT_TIMESTAMP) WHERE id=? AND status='fila'",
                                      (job_id,)).rowcount
                con.commit()
            if not claimed:
                continue
            task_row = con.execute("SELECT task_json FROM jobs WHERE id=?", (job_id,)).fetchone()
            try:
                task_data = json.loads(task_row["task_json"] or "{}") if task_row else {}
            except (TypeError, ValueError, json.JSONDecodeError):
                task_data = {}
            control.checkpoint()
            phase = "resolvendo fontes"
            is_original = task_data.get("version") == "orig"
            control.start_resolving(RESOLVER_TIMEOUT_SECONDS)
            if is_original:
                quality = int(task_data.get("max_h") or 1080)
                sources = [dict(source, max_h=quality) if isinstance(source, dict) else source
                           for source in sources]
                resolved = saimo_en.resolver_fontes(
                    sources, control, int(task_data.get("provider_offset") or 0))
            elif any(isinstance(source, dict) and source.get("provider") == "veranimi"
                     for source in sources):
                resolved = saimo_veranimi.resolver_fontes(sources, control)
            else:
                resolved = core.resolver_fontes(sources, control)
            control.checkpoint()
            task_data["_diagnostic_resolved_candidates"] = resolved
            if not resolved:
                error_message = "sem fonte disponível"
                diagnostic = _salvar_diagnostico_job(
                    con, job_id, title, task_data, phase, error_message,
                    attempts=[{"fase": phase, "erro": error_message}])
                con.execute("UPDATE jobs SET status='erro',aviso=NULL,erro=?,diagnostico=?,erro_em=CURRENT_TIMESTAMP,"
                            "resolvendo_desde=NULL WHERE id=?",
                            (error_message, diagnostic, job_id))
                con.commit()
                continue
            control.finish_resolving()
            with controle_lock:
                control.checkpoint()
                con.execute("UPDATE jobs SET status='aguardando_download' WHERE id=? AND status='resolvendo'",
                            (job_id,))
                con.commit()
            handoff_task = (job_id, title, resolved, output_base, control, task_data, is_original)
            while True:
                control.checkpoint()
                try:
                    fila_download.put(handoff_task, timeout=0.25)
                    break
                except queue.Full:
                    continue
            handed_off = True
        except core.DownloadResolveTimeout:
            requeue_task = None
            with controle_lock:
                row = con.execute("SELECT status,resolver_timeouts FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row and row["status"] == "cancelando":
                    limpar_dados_job(output_base)
                    con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,aviso=NULL,"
                                "resolvendo_desde=NULL WHERE id=?", (job_id,))
                elif row and row["status"] in ("pausando", "pausado"):
                    con.execute("UPDATE jobs SET status='pausado',erro=NULL,aviso=NULL,resolvendo_desde=NULL WHERE id=?",
                                (job_id,))
                elif row and row["status"] == "resolvendo":
                    timeout_count = int(row["resolver_timeouts"] or 0) + 1
                    if timeout_count <= MAX_RESOLVER_TIMEOUT_RETRIES:
                        timeout_label = _timeout_label(RESOLVER_TIMEOUT_SECONDS)
                        notice = (f"A resolução ou o início do download passou de {timeout_label}; tentativa automática "
                                  f"{timeout_count}/{MAX_RESOLVER_TIMEOUT_RETRIES} movida para o fim da fila.")
                        con.execute("UPDATE jobs SET status='fila',resolver_timeouts=?,erro=NULL,diagnostico=NULL,"
                                    "erro_em=NULL,aviso=?,resolvendo_desde=NULL WHERE id=?",
                                    (timeout_count, notice, job_id))
                        requeue_task = (job_id, title, task_data.get("sources", sources),
                                        task_data.get("output_base", output_base))
                    else:
                        error_message = (f"A resolução ou o início do download excedeu "
                                         f"{_timeout_label(RESOLVER_TIMEOUT_SECONDS)} após "
                                         f"{MAX_RESOLVER_TIMEOUT_RETRIES} reencaminhamentos automáticos.")
                        diagnostic = _salvar_diagnostico_job(
                            con, job_id, title, task_data, phase, error_message,
                            attempts=[{"fase": phase, "erro": error_message}],
                            exception_type=core.DownloadResolveTimeout.__name__)
                        con.execute("UPDATE jobs SET status='erro',resolver_timeouts=?,erro=?,diagnostico=?,"
                                    "erro_em=CURRENT_TIMESTAMP,aviso=NULL,resolvendo_desde=NULL WHERE id=?",
                                    (timeout_count, error_message, diagnostic, job_id))
                con.commit()
            if requeue_task:
                enfileirar(requeue_task)
        except core.DownloadPaused:
            row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
            with active_progress_lock:
                final_progress = active_progress.get(job_id, {}).copy()
            if row and row["status"] == "cancelando":
                limpar_dados_job(output_base)
                con.execute("UPDATE jobs SET status='cancelado',pct=0,bytes_done=0,bytes_total=0,"
                            "arquivo=NULL,erro=NULL,resolvendo_desde=NULL WHERE id=?",
                            (job_id,))
            else:
                con.execute("UPDATE jobs SET status='pausado',pct=?,bytes_done=?,bytes_total=?,erro=NULL,"
                            "resolvendo_desde=NULL WHERE id=?",
                            (final_progress.get("pct", 0), final_progress.get("bytes_done", 0),
                             final_progress.get("bytes_total", 0), job_id))
            con.commit()
        except core.DownloadCancelled:
            limpar_dados_job(output_base)
            con.execute("UPDATE jobs SET status='cancelado',pct=0,bytes_done=0,bytes_total=0,"
                        "arquivo=NULL,erro=NULL,resolvendo_desde=NULL WHERE id=?",
                        (job_id,))
            con.commit()
        except Exception as exc:
            row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row and row["status"] == "cancelando":
                limpar_dados_job(output_base)
                con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,resolvendo_desde=NULL WHERE id=?",
                            (job_id,))
            else:
                error_message = _sanitizar_diagnostico_texto(str(exc)[:1000] or type(exc).__name__, 1000)
                diagnostic = _salvar_diagnostico_job(
                    con, job_id, title, task_data, phase, error_message,
                    attempts=_tentativas_do_erro(error_message, phase),
                    exception_type=type(exc).__name__, traceback_text=traceback.format_exc())
                con.execute("UPDATE jobs SET status='erro',erro=?,diagnostico=?,erro_em=CURRENT_TIMESTAMP,aviso=NULL,"
                            "resolvendo_desde=NULL WHERE id=?",
                            (error_message[:200], diagnostic, job_id))
            con.commit()
        finally:
            if not handed_off:
                _liberar_controle(job_id, control)
            try:
                con.close()
                saimo_en.close_thread_resources()
                saimo_veranimi.close_thread_session()
                core.close_thread_session()
            except Exception as exc:
                logger.warning("Could not close resolver worker resources: %s", type(exc).__name__)
            finally:
                fila.task_done()


def download_worker() -> None:
    """Baixa fontes já resolvidas sem ocupar os workers de resolução."""
    while True:
        task = fila_download.get()
        if task is None:
            fila_download.task_done()
            break
        job_id, title, resolved, output_base, control, task_data, is_original = task
        con = db()
        progress_lock = threading.Lock()
        phase = "iniciando download"
        attempts = []
        download_started = {"value": False}
        last_transfer_progress = {"value": None}
        last_progress = {"time": 0.0}
        source_errors = []
        sources = task_data.get("sources", [])
        requeue_task = None
        try:
            control.start_resolving(RESOLVER_TIMEOUT_SECONDS)
            with controle_lock:
                control.checkpoint()
                row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
                if not row or row["status"] != "aguardando_download":
                    control.checkpoint()
                    continue
                con.execute("UPDATE jobs SET status='baixando',baixando_desde=CURRENT_TIMESTAMP,"
                            "resolvendo_desde=NULL,aviso=NULL WHERE id=?",
                            (job_id,))
                con.commit()
                control.start_download(DOWNLOAD_TIMEOUT_SECONDS)
            phase = "baixando mídia"

            def progress(done: int, total: int, bytes_done: int | None = None,
                         bytes_total: int | None = None) -> None:
                started_now = False
                downloaded = done if bytes_done is None else bytes_done
                total_bytes = total if bytes_total is None else bytes_total
                marker = (int(done or 0), int(downloaded or 0))
                transfer_advanced = marker != last_transfer_progress["value"]
                if not download_started["value"]:
                    if not any(marker):
                        control.checkpoint()
                        return
                    control.confirm_download_started()
                    download_started["value"] = True
                    started_now = True
                elif transfer_advanced:
                    control.report_download_progress()
                else:
                    control.checkpoint()
                last_transfer_progress["value"] = marker
                percent = min(99.9, done / total * 100) if total else 0
                with active_progress_lock:
                    active_progress[job_id] = {
                        "pct": percent,
                        "bytes_done": int(downloaded or 0),
                        "bytes_total": int(total_bytes or 0),
                    }
                with progress_lock:
                    now = time.monotonic()
                    final_update = total > 0 and done >= total
                    if (not started_now and not final_update and
                            now - last_progress["time"] < PROGRESS_SAVE_INTERVAL):
                        return
                    if started_now:
                        con.execute("UPDATE jobs SET pct=?,status='baixando',bytes_done=?,bytes_total=?,"
                                    "resolvendo_desde=NULL,aviso=NULL,resolver_timeouts=0 WHERE id=?",
                                    (percent, downloaded, total_bytes, job_id))
                    else:
                        con.execute("UPDATE jobs SET pct=?,status='baixando',bytes_done=?,bytes_total=?,"
                                    "resolvendo_desde=NULL WHERE id=?",
                                    (percent, downloaded, total_bytes, job_id))
                    con.commit()
                    last_progress["time"] = now

            result = None
            if is_original:
                quality = int(task_data.get("max_h") or 1080)
                for candidate_index, candidate in enumerate(resolved, start=1):
                    control.checkpoint()
                    candidate["quality"] = quality
                    provider = candidate.get("provider") or "fonte"
                    try:
                        if candidate.get("audio_url") or candidate.get("provider") == "ytdlp":
                            result = saimo_en.baixar_ytdlp(candidate, output_base, progress, control)
                            if not result and not candidate.get("audio_url"):
                                result = core.baixar([candidate], output_base, progress, control)
                        else:
                            result = core.baixar([candidate], output_base, progress, control)
                        if result:
                            attempts.append({"tentativa": candidate_index, "fonte": provider,
                                             "fase": "download", "resultado": "concluído"})
                            break
                        failure = "falha no download; resolvedor não retornou arquivo"
                        source_errors.append(f"{provider}: {failure}")
                        attempts.append({"tentativa": candidate_index, "fonte": provider,
                                         "fase": "download", "resultado": "falhou", "erro": failure})
                    except (core.DownloadPaused, core.DownloadCancelled, core.DownloadResolveTimeout):
                        raise
                    except Exception as exc:
                        if not download_started["value"]:
                            control.checkpoint()
                        failure = _sanitizar_diagnostico_texto(exc, 1000)
                        source_errors.append(f"{provider}: {failure[:100]}")
                        attempts.append({"tentativa": candidate_index, "fonte": provider,
                                         "fase": "download", "resultado": "falhou",
                                         "tipo_erro": type(exc).__name__, "erro": failure})
            else:
                result = core.baixar(resolved, output_base, progress, control)

            # O limite cobre apenas a tentativa de obter a mídia, não a busca de legenda.
            control.finish_download()
            aviso = None
            if result and is_original and task_data.get("legenda") and task_data.get("tmdb_id"):
                phase = "buscando legenda"
                try:
                    legenda = saimo_en.buscar_legenda(
                        int(task_data["tmdb_id"]), str(task_data.get("kind") or "movie"),
                        int(task_data.get("season") or 0), int(task_data.get("episode") or 0))
                    if legenda:
                        Path(result).with_suffix(".srt").write_text(legenda, encoding="utf-8-sig")
                    else:
                        aviso = "Vídeo baixado sem legenda PT-BR: não encontrada ou API indisponível."
                except Exception:
                    aviso = "Vídeo baixado sem legenda PT-BR: não foi possível consultar a busca."
            relative = None
            file_size = None
            if result:
                phase = "finalizando arquivo"
                relative = os.path.relpath(result, core.DESTINO)
                # Guarda o tamanho uma vez; a listagem consulta o banco sem varrer o disco.
                try:
                    file_size = Path(result).stat().st_size
                except OSError:
                    pass
            with controle_lock:
                control.checkpoint()
                if result:
                    con.execute("UPDATE jobs SET status='concluido',pct=100,arquivo=?,aviso=?,erro=NULL,diagnostico=NULL,"
                                "bytes_done=COALESCE(?,bytes_done),concluido_em=CURRENT_TIMESTAMP,erro_em=NULL,"
                                "resolvendo_desde=NULL,resolver_timeouts=0 WHERE id=?",
                                (relative, aviso, file_size, job_id))
                else:
                    error_message = "; ".join(source_errors[-3:]) or "todas as fontes falharam"
                    diagnostic = _salvar_diagnostico_job(
                        con, job_id, title, task_data, phase, error_message,
                        attempts=attempts or _tentativas_do_erro(error_message, phase))
                    con.execute("UPDATE jobs SET status='erro',erro=?,diagnostico=?,erro_em=CURRENT_TIMESTAMP,"
                                "resolvendo_desde=NULL WHERE id=?",
                                (_sanitizar_diagnostico_texto(error_message, 1000), diagnostic, job_id))
                con.commit()
        except core.DownloadAttemptTimeout:
            with controle_lock:
                row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row and row["status"] == "cancelando":
                    limpar_dados_job(output_base)
                    con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,aviso=NULL,"
                                "resolvendo_desde=NULL WHERE id=?", (job_id,))
                elif row and row["status"] in ("pausando", "pausado"):
                    con.execute("UPDATE jobs SET status='pausado',erro=NULL,aviso=NULL,resolvendo_desde=NULL "
                                "WHERE id=?", (job_id,))
                elif row and row["status"] in ("resolvendo", "aguardando_download", "baixando"):
                    notice = (f"O download ficou sem progresso por {_timeout_label(DOWNLOAD_TIMEOUT_SECONDS)}; "
                              "o progresso parcial foi preservado quando possível e o job voltou para o fim da fila.")
                    con.execute("UPDATE jobs SET status='fila',erro=NULL,diagnostico=NULL,erro_em=NULL,aviso=?,"
                                "resolvendo_desde=NULL WHERE id=?", (notice, job_id))
                    requeue_task = (job_id, title, task_data.get("sources", sources),
                                    task_data.get("output_base", output_base))
                con.commit()
        except core.DownloadResolveTimeout:
            with controle_lock:
                row = con.execute("SELECT status,resolver_timeouts FROM jobs WHERE id=?", (job_id,)).fetchone()
                if row and row["status"] == "cancelando":
                    limpar_dados_job(output_base)
                    con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,aviso=NULL,"
                                "resolvendo_desde=NULL WHERE id=?", (job_id,))
                elif row and row["status"] in ("pausando", "pausado"):
                    con.execute("UPDATE jobs SET status='pausado',erro=NULL,aviso=NULL,resolvendo_desde=NULL WHERE id=?",
                                (job_id,))
                elif row and row["status"] in ("resolvendo", "aguardando_download", "baixando"):
                    timeout_count = int(row["resolver_timeouts"] or 0) + 1
                    if timeout_count <= MAX_RESOLVER_TIMEOUT_RETRIES:
                        timeout_label = _timeout_label(RESOLVER_TIMEOUT_SECONDS)
                        notice = (f"A resolução ou o início do download passou de {timeout_label}; tentativa automática "
                                  f"{timeout_count}/{MAX_RESOLVER_TIMEOUT_RETRIES} movida para o fim da fila.")
                        con.execute("UPDATE jobs SET status='fila',resolver_timeouts=?,erro=NULL,diagnostico=NULL,"
                                    "erro_em=NULL,aviso=?,resolvendo_desde=NULL WHERE id=?",
                                    (timeout_count, notice, job_id))
                        requeue_task = (job_id, title, task_data.get("sources", sources),
                                        task_data.get("output_base", output_base))
                    else:
                        error_message = (f"A resolução ou o início do download excedeu "
                                         f"{_timeout_label(RESOLVER_TIMEOUT_SECONDS)} após "
                                         f"{MAX_RESOLVER_TIMEOUT_RETRIES} reencaminhamentos automáticos.")
                        diagnostic = _salvar_diagnostico_job(
                            con, job_id, title, task_data, phase, error_message,
                            attempts=[{"fase": phase, "erro": error_message}],
                            exception_type=core.DownloadResolveTimeout.__name__)
                        con.execute("UPDATE jobs SET status='erro',resolver_timeouts=?,erro=?,diagnostico=?,"
                                    "erro_em=CURRENT_TIMESTAMP,aviso=NULL,resolvendo_desde=NULL WHERE id=?",
                                    (timeout_count, error_message, diagnostic, job_id))
                con.commit()
        except core.DownloadPaused:
            row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row and row["status"] == "cancelando":
                limpar_dados_job(output_base)
                con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,resolvendo_desde=NULL WHERE id=?",
                            (job_id,))
            else:
                con.execute("UPDATE jobs SET status='pausado',erro=NULL,resolvendo_desde=NULL WHERE id=?", (job_id,))
            con.commit()
        except core.DownloadCancelled:
            limpar_dados_job(output_base)
            con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,resolvendo_desde=NULL WHERE id=?",
                        (job_id,))
            con.commit()
        except Exception as exc:
            row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row and row["status"] == "cancelando":
                limpar_dados_job(output_base)
                con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL,erro=NULL,resolvendo_desde=NULL WHERE id=?",
                            (job_id,))
            else:
                error_message = _sanitizar_diagnostico_texto(str(exc)[:1000] or type(exc).__name__, 1000)
                diagnostic = _salvar_diagnostico_job(
                    con, job_id, title, task_data, phase, error_message,
                    attempts=attempts or _tentativas_do_erro(error_message, phase),
                    exception_type=type(exc).__name__, traceback_text=traceback.format_exc())
                con.execute("UPDATE jobs SET status='erro',erro=?,diagnostico=?,erro_em=CURRENT_TIMESTAMP,aviso=NULL,"
                            "resolvendo_desde=NULL WHERE id=?",
                            (error_message[:200], diagnostic, job_id))
            con.commit()
        finally:
            _liberar_controle(job_id, control)
            with active_progress_lock:
                active_progress.pop(job_id, None)
            try:
                con.close()
                saimo_en.close_thread_resources()
                saimo_veranimi.close_thread_session()
                core.close_thread_session()
            except Exception as exc:
                logger.warning("Could not close download worker resources: %s", type(exc).__name__)
            finally:
                fila_download.task_done()
        if requeue_task:
            enfileirar(requeue_task)


@app.get("/api/catalog/letters")
def catalog_letters(req: Request, tipo: str = "", idioma: str = "pt"):
    checar(req)
    if tipo not in ("", "f", "s"):
        raise HTTPException(400, "tipo deve ser f ou s")
    if idioma not in ("pt", "en", "veranimi", "todos"):
        raise HTTPException(400, "idioma deve ser pt, en, veranimi ou todos")
    letter_column = ("coalesce(nullif(titulo_en_norm,''),titulo_norm)"
                     if idioma == "en" else "titulo_norm")
    conditions, values = [], []
    if idioma != "todos":
        conditions.append("instr(ifnull(idioma,'pt'),?)>0")
        values.append(idioma)
    if tipo:
        conditions.append("tipo=?")
        values.append(tipo)
    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    counts_by_initial = {}
    with session() as con:
        rows = con.execute(
            f"SELECT substr({letter_column},1,1) AS inicial,COUNT(*) AS total "
            f"FROM items {where} GROUP BY substr({letter_column},1,1)", values)
        for row in rows:
            initial = normalizar_busca(row["inicial"]).upper()[:1]
            if initial and initial in "ABCDEFGHIJKLMNOPQRSTUVWXYZ":
                counts_by_initial[initial] = counts_by_initial.get(initial, 0) + row["total"]
    counts = [{"letra": letter, "total": counts_by_initial.get(letter, 0)}
              for letter in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"]
    return {"letras": counts}


@app.get("/api/items")
def items(req: Request, q: str = "", tipo: str = "", pagina: int = 0,
          limite: int = 60, letra: str = "", idioma: str = "pt",
          ator: str = "", diretor: str = "", genero: str = "",
          ano: str = "", sinopse: str = "", incluir_contagem: bool = True,
          somente_contagem: bool = False):
    checar(req)
    if idioma not in ("pt", "en", "veranimi", "todos"):
        raise HTTPException(400, "idioma deve ser pt, en, veranimi ou todos")
    pagina = max(0, pagina)
    limite = max(1, min(100, limite))
    conditions, values = ["1=1"], []
    if idioma != "todos":
        conditions.append("instr(ifnull(idioma,'pt'),?)>0")
        values.append(idioma)
    title_column = ("coalesce(nullif(titulo_en,''),titulo)"
                    if idioma == "en" else "titulo")
    title_norm_column = ("coalesce(nullif(titulo_en_norm,''),titulo_norm)"
                         if idioma == "en" else "titulo_norm")
    poster_column = "poster_en" if idioma == "en" else "poster"
    if letra.strip():
        letter_condition, letter_values = condicao_letra(letra, title_norm_column)
        conditions.append(letter_condition)
        values.extend(letter_values)
    if q.strip():
        condition, term_values = condicao_texto(title_column, q)
        conditions.append(condition)
        values.extend(term_values)
    for column, term in (("atores", ator), ("diretores", diretor),
                         ("generos", genero), ("ano", ano), ("sinopse", sinopse)):
        if term.strip():
            condition, term_values = condicao_texto(column, term)
            conditions.append(condition)
            values.extend(term_values)
    if tipo in ("f", "s"):
        conditions.append("tipo=?")
        values.append(tipo)
    where = " AND ".join(conditions)
    title_order = f"{title_column} COLLATE NOCASE"
    order_by = title_order if letra.strip() else f"destaque DESC, {title_order}"
    with session() as con:
        rows = []
        if not somente_contagem:
            rows = [dict(row) for row in con.execute(
                f"SELECT id,tipo,{title_column} AS titulo,ano,{poster_column} AS poster,generos,eps,destaque,"
                "(SELECT COUNT(*) FROM jobs j WHERE j.item_id=items.id AND j.status='concluido') AS baixados,"
                "(SELECT COUNT(*) FROM jobs j WHERE j.item_id=items.id AND j.status IN "
                "('resolvendo','aguardando_download','baixando','pausando','cancelando')) AS downloads_ativos,"
                "(SELECT COUNT(*) FROM jobs j WHERE j.item_id=items.id AND j.status IN ('fila','pausado')) AS downloads_fila "
                f"FROM items WHERE {where} "
                f"ORDER BY {order_by} LIMIT ? OFFSET ?",
                values + [limite, pagina * limite])]
        total = (con.execute(f"SELECT COUNT(*) FROM items WHERE {where}", values).fetchone()[0]
                 if incluir_contagem or somente_contagem else None)
        catalog_synced = None
        if incluir_contagem or somente_contagem:
            catalog_where = "1=1"
            catalog_values = []
            if idioma != "todos":
                catalog_where = "instr(ifnull(idioma,'pt'),?)>0"
                catalog_values.append(idioma)
            catalog_synced = bool(con.execute(
                f"SELECT EXISTS(SELECT 1 FROM items WHERE {catalog_where} LIMIT 1)",
                catalog_values).fetchone()[0])
    return {"items": rows, "total": total, "pagina": pagina,
            "catalogo_sincronizado": catalog_synced}


@app.get("/api/items/status")
def item_status(req: Request, ids: str = ""):
    checar(req)
    try:
        item_ids = list(dict.fromkeys(int(value) for value in ids.split(",") if value.strip()))
    except ValueError:
        raise HTTPException(400, "ids deve conter números separados por vírgula")
    if not item_ids:
        return {"items": []}
    if len(item_ids) > 500:
        raise HTTPException(400, "limite de 500 títulos por consulta")
    placeholders = ",".join("?" for _ in item_ids)
    with session() as con:
        rows = [dict(row) for row in con.execute(
            f"SELECT i.id,i.tipo,"
            "SUM(CASE WHEN j.status='concluido' THEN 1 ELSE 0 END) AS baixados,"
            "SUM(CASE WHEN j.status IN ('resolvendo','aguardando_download','baixando','pausando','cancelando') THEN 1 ELSE 0 END) AS downloads_ativos,"
            "SUM(CASE WHEN j.status IN ('fila','pausado') THEN 1 ELSE 0 END) AS downloads_fila "
            f"FROM items i LEFT JOIN jobs j ON j.item_id=i.id WHERE i.id IN ({placeholders}) GROUP BY i.id,i.tipo",
            item_ids)]
    return {"items": rows}


def _catalog_sync_worker() -> None:
    import argparse
    import sync_catalog
    args = argparse.Namespace(imagens=True, pausa=0.0, diagnostico_fichas=False,
                              tmdb_fallback=False, somente_capas=False,
                              refazer_cache_negativo=False)
    try:
        sync_catalog.main(args=args, cancel_event=catalog_sync_cancel)
    except Exception:
        # O estado e a mensagem de erro ficam persistidos pelo sincronizador.
        pass
    finally:
        catalog_sync_cancel.clear()
        catalog_sync_lock.release()


@app.get("/api/catalog/sync/status")
def catalog_sync_status(req: Request):
    checar(req)
    with session() as con:
        row = con.execute("SELECT * FROM catalog_sync_status WHERE id=1").fetchone()
    result = dict(row) if row else {"status": "ocioso", "processados": 0, "total": 0}
    total = int(result.get("total") or 0)
    processed = int(result.get("processados") or 0)
    result["porcentagem"] = round(min(100, processed * 100 / total), 1) if total else 0
    return result


@app.post("/api/catalog/sync")
def start_catalog_sync(req: Request):
    checar(req)
    global catalog_sync_thread
    if not catalog_sync_lock.acquire(blocking=False):
        raise HTTPException(409, "atualização do catálogo já está em andamento")
    catalog_sync_cancel.clear()
    try:
        with session() as con:
            current = con.execute("SELECT status FROM catalog_sync_status WHERE id=1").fetchone()
            if current and current[0] == "executando":
                raise HTTPException(409, "atualização do catálogo já está em andamento")
            con.execute("UPDATE catalog_sync_status SET status='executando',fase='Iniciando',atual='Preparando feeds',"
                        "processados=0,total=0,feed=0,feeds=0,iniciado=CURRENT_TIMESTAMP,finalizado=NULL,"
                        "erro=NULL,cancelar=0 WHERE id=1")
        catalog_sync_thread = threading.Thread(target=_catalog_sync_worker,
                                               daemon=True, name="saimo-catalog-sync")
        catalog_sync_thread.start()
    except Exception:
        catalog_sync_lock.release()
        raise
    return {"status": "executando"}


@app.post("/api/catalog/sync/cancel")
def cancel_catalog_sync(req: Request):
    checar(req)
    if not catalog_sync_lock.locked():
        raise HTTPException(409, "não há atualização em andamento")
    catalog_sync_cancel.set()
    with session() as con:
        con.execute("UPDATE catalog_sync_status SET cancelar=1,fase='Interrompendo' WHERE id=1")
    return {"status": "interrompendo"}


def _catalog_sync_en_worker() -> None:
    import argparse
    import sync_en
    args = argparse.Namespace(limite=None, temporadas=20,
                              pausa=0.3, somente_capas=False)
    try:
        sync_en.main(args=args, cancel_event=catalog_sync_cancel_en)
    except Exception as exc:
        with session() as con:
            con.execute("UPDATE catalog_sync_status_en SET status='erro',fase='Falhou',erro=?,"
                        "finalizado=CURRENT_TIMESTAMP WHERE id=1", (str(exc)[:300],))
    finally:
        catalog_sync_cancel_en.clear()
        catalog_sync_lock_en.release()


@app.get("/api/en/catalog/sync/status")
def catalog_sync_status_en(req: Request):
    checar(req)
    with session() as con:
        row = con.execute("SELECT * FROM catalog_sync_status_en WHERE id=1").fetchone()
    result = dict(row) if row else {"status": "ocioso", "processados": 0, "total": 0}
    total = int(result.get("total") or 0)
    processed = int(result.get("processados") or 0)
    result["porcentagem"] = round(min(100, processed * 100 / total), 1) if total else 0
    return result


@app.post("/api/en/catalog/sync")
def start_catalog_sync_en(req: Request):
    checar(req)
    global catalog_sync_thread_en
    if not catalog_sync_lock_en.acquire(blocking=False):
        raise HTTPException(409, "atualização do catálogo EN já está em andamento")
    catalog_sync_cancel_en.clear()
    try:
        with session() as con:
            current = con.execute("SELECT status FROM catalog_sync_status_en WHERE id=1").fetchone()
            if current and current[0] == "executando":
                raise HTTPException(409, "atualização do catálogo EN já está em andamento")
            con.execute("UPDATE catalog_sync_status_en SET status='executando',fase='Iniciando',"
                        "atual='Preparando feeds',processados=0,total=0,feed=0,feeds=0,"
                        "iniciado=CURRENT_TIMESTAMP,finalizado=NULL,erro=NULL,cancelar=0 WHERE id=1")
        catalog_sync_thread_en = threading.Thread(target=_catalog_sync_en_worker,
                                                  daemon=True, name="saimo-catalog-sync-en")
        catalog_sync_thread_en.start()
    except Exception:
        catalog_sync_lock_en.release()
        raise
    return {"status": "executando"}


@app.post("/api/en/catalog/sync/cancel")
def cancel_catalog_sync_en(req: Request):
    checar(req)
    if not catalog_sync_lock_en.locked():
        raise HTTPException(409, "não há atualização EN em andamento")
    catalog_sync_cancel_en.set()
    with session() as con:
        con.execute("UPDATE catalog_sync_status_en SET cancelar=1,fase='Interrompendo' WHERE id=1")
    return {"status": "interrompendo"}


def _catalog_sync_veranimi_worker() -> None:
    import sync_veranimi
    try:
        sync_veranimi.main(cancel_event=catalog_sync_cancel_veranimi)
    except Exception:
        logger.exception("Veranimi catalog sync failed")
    finally:
        catalog_sync_cancel_veranimi.clear()
        catalog_sync_lock_veranimi.release()


@app.get("/api/veranimi/catalog/sync/status")
def catalog_sync_status_veranimi(req: Request):
    checar(req)
    with session() as con:
        row = con.execute("SELECT * FROM catalog_sync_status_veranimi WHERE id=1").fetchone()
    result = dict(row) if row else {"status": "ocioso", "processados": 0, "total": 0}
    total = int(result.get("total") or 0)
    processed = int(result.get("processados") or 0)
    result["porcentagem"] = round(min(100, processed * 100 / total), 1) if total else 0
    return result


@app.post("/api/veranimi/catalog/sync")
def start_catalog_sync_veranimi(req: Request):
    checar(req)
    global catalog_sync_thread_veranimi
    if not catalog_sync_lock_veranimi.acquire(blocking=False):
        raise HTTPException(409, "atualização do catálogo Veranimi já está em andamento")
    catalog_sync_cancel_veranimi.clear()
    try:
        with session() as con:
            current = con.execute(
                "SELECT status FROM catalog_sync_status_veranimi WHERE id=1").fetchone()
            if current and current[0] == "executando":
                raise HTTPException(409, "atualização do catálogo Veranimi já está em andamento")
            con.execute("UPDATE catalog_sync_status_veranimi SET status='executando',fase='Iniciando',"
                        "atual='Preparando catálogo',processados=0,total=0,iniciado=CURRENT_TIMESTAMP,"
                        "finalizado=NULL,erro=NULL,cancelar=0 WHERE id=1")
        catalog_sync_thread_veranimi = threading.Thread(
            target=_catalog_sync_veranimi_worker, daemon=True, name="saimo-catalog-sync-veranimi")
        catalog_sync_thread_veranimi.start()
    except Exception:
        catalog_sync_lock_veranimi.release()
        raise
    return {"status": "executando"}


@app.post("/api/veranimi/catalog/sync/cancel")
def cancel_catalog_sync_veranimi(req: Request):
    checar(req)
    if not catalog_sync_lock_veranimi.locked():
        raise HTTPException(409, "não há atualização Veranimi em andamento")
    catalog_sync_cancel_veranimi.set()
    with session() as con:
        con.execute("UPDATE catalog_sync_status_veranimi SET cancelar=1,fase='Interrompendo' WHERE id=1")
    return {"status": "interrompendo"}


@app.get("/api/catalog/novelties")
def catalog_novelties(req: Request, pagina: int = 0, limite: int = 60):
    checar(req)
    pagina = max(0, pagina)
    limite = max(1, min(100, limite))
    with session() as con:
        additions = con.execute("""SELECT i.id,i.tipo,i.titulo,i.ano,i.poster,i.generos,i.eps,i.destaque,
            (SELECT COUNT(*) FROM jobs j WHERE j.item_id=i.id AND j.status='concluido') AS baixados,
            (SELECT COUNT(*) FROM jobs j WHERE j.item_id=i.id AND j.status IN
              ('resolvendo','aguardando_download','baixando','pausando','cancelando')) AS downloads_ativos,
            (SELECT COUNT(*) FROM jobs j WHERE j.item_id=i.id AND j.status IN ('fila','pausado')) AS downloads_fila,
            SUM(CASE WHEN c.tipo='episodio_adicionado' THEN 1 ELSE 0 END) AS novos_episodios,
            MAX(CASE WHEN c.tipo='adicionado' THEN 1 ELSE 0 END) AS titulo_novo
            FROM catalog_sync_changes c JOIN items i ON i.id=c.item_id
            WHERE c.tipo IN ('adicionado','episodio_adicionado')
            GROUP BY i.id ORDER BY i.tipo,i.titulo COLLATE NOCASE LIMIT ? OFFSET ?""",
            (limite, pagina * limite)).fetchall()
        total_additions = con.execute("""SELECT COUNT(*) FROM (
            SELECT item_id FROM catalog_sync_changes WHERE tipo IN ('adicionado','episodio_adicionado')
            GROUP BY item_id)""").fetchone()[0]
        removed = con.execute("SELECT item_tipo,titulo,ano FROM catalog_sync_changes WHERE tipo='eliminado' "
                              "ORDER BY item_tipo,titulo COLLATE NOCASE LIMIT ? OFFSET ?",
                              (limite, pagina * limite)).fetchall()
        total_removed = con.execute("SELECT COUNT(*) FROM catalog_sync_changes WHERE tipo='eliminado'").fetchone()[0]
        status = con.execute("SELECT ultima_concluida FROM catalog_sync_status WHERE id=1").fetchone()
    return {"adicionados": [dict(row) for row in additions],
            "eliminados": [dict(row) for row in removed],
            "total_adicionados": total_additions, "total_eliminados": total_removed,
            "pagina": pagina, "limite": limite,
            "sincronizado_em": status[0] if status else None}


def enriquecer_detalhes_tmdb(result: dict) -> dict:
    """Busca e guarda detalhes e elenco do TMDb sob demanda, usando o ID das fichas."""
    tmdb_id = result.get("tmdb_id")
    if not tmdb_id or (result.get("atores") and result.get("diretores")) or not (TMDB_TOKEN or TMDB_API_KEY):
        return result
    media_type = "tv" if result.get("tipo") == "s" else "movie"
    params = {"language": "pt-BR", "append_to_response": "credits"}
    headers = {"accept": "application/json"}
    if TMDB_TOKEN:
        headers["Authorization"] = f"Bearer {TMDB_TOKEN}"
    else:
        params["api_key"] = TMDB_API_KEY
    try:
        response = requests.get(
            f"https://api.themoviedb.org/3/{media_type}/{int(tmdb_id)}",
            params=params, headers=headers, timeout=(4, 10))
        if response.status_code in (401, 403, 404):
            return result
        response.raise_for_status()
        details = response.json()
        cast = [person.get("name", "").strip()
                for person in (details.get("credits") or {}).get("cast", [])[:12]
                if isinstance(person, dict) and person.get("name")]
        credits = (details.get("credits") or {}).get("crew", [])
        directors = list(dict.fromkeys(
            person.get("name", "").strip() for person in credits
            if isinstance(person, dict) and person.get("job") == "Director" and person.get("name")))
        if result.get("tipo") == "s" and not directors:
            directors = list(dict.fromkeys(
                person.get("name", "").strip() for person in details.get("created_by", [])
                if isinstance(person, dict) and person.get("name")))
        genres = ", ".join(genre.get("name", "") for genre in details.get("genres", [])
                            if genre.get("name"))
        overview = str(details.get("overview") or "").strip()
        poster_path = str(details.get("poster_path") or "").strip()
        poster = f"https://image.tmdb.org/t/p/w500/{poster_path.lstrip('/')}" if poster_path else ""
        with session() as con:
            con.execute("""UPDATE items SET
                generos=CASE WHEN generos IS NULL OR generos='' THEN ? ELSE generos END,
                sinopse=CASE WHEN sinopse IS NULL OR sinopse='' THEN ? ELSE sinopse END,
                poster=CASE WHEN poster IS NULL OR poster='' THEN ? ELSE poster END,
                atores=?, diretores=? WHERE id=?""",
                (genres, overview, poster, json.dumps(cast, ensure_ascii=False),
                 json.dumps(directors, ensure_ascii=False), result["id"]))
        result["generos"] = result.get("generos") or genres
        result["sinopse"] = result.get("sinopse") or overview
        result["poster"] = result.get("poster") or poster
        result["atores"] = cast
        result["diretores"] = directors
    except (requests.RequestException, ValueError, TypeError, AttributeError):
        return result
    return result


@app.get("/api/item/{item_id}")
def item(req: Request, item_id: int, idioma: str = "pt"):
    checar(req)
    if idioma not in ("pt", "en", "veranimi"):
        raise HTTPException(400, "idioma deve ser pt, en ou veranimi")
    with session() as con:
        row = con.execute("SELECT * FROM items WHERE id=?", (item_id,)).fetchone()
        if not row:
            raise HTTPException(404, "item não encontrado")
        if idioma == "veranimi":
            site_item = con.execute(
                "SELECT anime_id,anime_url FROM veranimi_items WHERE item_id=?", (item_id,)).fetchone()
            episodes = []
            if site_item:
                try:
                    episodes = saimo_veranimi.load_item_episodes(
                        con, item_id, int(site_item["anime_id"]), str(site_item["anime_url"]))
                except (requests.RequestException, RuntimeError, ValueError) as exc:
                    raise HTTPException(502, f"Não foi possível carregar episódios do Veranimi: {str(exc)[:180]}") from exc
            episodes = [dict(ep) for ep in episodes]
        else:
            episodes = [dict(ep) for ep in con.execute(
                "SELECT temp,ep,versao,fontes FROM episodes WHERE item_id=? AND versao!='veranimi' "
                "ORDER BY temp,ep,versao", (item_id,))]
        new_episodes = {(entry[0], entry[1], entry[2]) for entry in con.execute(
            "SELECT temp,ep,versao FROM catalog_sync_changes "
            "WHERE tipo='episodio_adicionado' AND item_id=?", (item_id,))}
    result = enriquecer_detalhes_tmdb(dict(row))
    if idioma == "en":
        result["titulo"] = result.get("titulo_en") or result["titulo"]
        result["poster"] = result.get("poster_en")
    try:
        result["fontes"] = json.loads(result.get("fontes") or "{}")
    except (TypeError, ValueError):
        result["fontes"] = {}
    for episode in episodes:
        try:
            episode["fontes"] = json.loads(episode["fontes"] or "[]")
        except (TypeError, ValueError):
            episode["fontes"] = []
        episode["novo_na_sincronizacao"] = (
            episode["temp"], episode["ep"], episode["versao"]) in new_episodes
    result["episodios"] = episodes
    actors = result.get("atores")
    if isinstance(actors, str):
        try:
            actors = json.loads(actors or "[]")
        except ValueError:
            actors = []
    result["atores"] = actors if isinstance(actors, list) else []
    directors = result.get("diretores")
    if isinstance(directors, str):
        try:
            directors = json.loads(directors or "[]")
        except ValueError:
            directors = []
    result["diretores"] = directors if isinstance(directors, list) else []
    return result


def selecionar_episodios(selection, available):
    """Interpreta 'primeiro', 'todos', uma lista ou faixas como 1-3,5."""
    if selection == "todos":
        return {int(ep["ep"]) for ep in available}
    if selection == "primeiro" or not selection:
        return {int(available[0]["ep"])} if available else set()
    try:
        chosen = set()
        for part in str(selection).split(","):
            part = part.strip()
            if not part:
                continue
            if "-" in part:
                start, end = (int(value.strip()) for value in part.split("-", 1))
                if end < start or end - start > 500:
                    raise ValueError
                chosen.update(range(start, end + 1))
            else:
                chosen.add(int(part))
        return chosen
    except ValueError:
        raise HTTPException(400, "episódios inválidos; use números, faixas ou 'todos'")


@app.post("/api/download")
async def download(req: Request):
    checar(req)
    try:
        body = await req.json()
    except (ValueError, TypeError):
        raise HTTPException(400, "item_id inválido")
    return await run_in_threadpool(_download_from_body, body)


def _download_from_body(body: object):
    try:
        core.check_download_filesystem()
    except OSError as exc:
        raise HTTPException(503, "filesystem de downloads indisponível ou inesperado") from exc
    try:
        item_id = int(body.get("item_id"))
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(400, "item_id inválido")
    version = str(body.get("versao", "dub"))
    if version not in ("dub", "leg", "orig", "veranimi"):
        raise HTTPException(400, "versão inválida")
    original = version == "orig"
    if original:
        try:
            quality = int(body.get("max_h", 1080))
            provider_offset = max(0, min(10, int(body.get("provider_offset", 0))))
        except (ValueError, TypeError):
            raise HTTPException(400, "qualidade ou servidor inválido")
        if quality not in (480, 720, 1080):
            raise HTTPException(400, "qualidade deve ser 480, 720 ou 1080")
        legenda_ativa = bool(body.get("legenda", True))
    else:
        quality, provider_offset, legenda_ativa = 1080, 0, False
    with session() as con:
        row = con.execute("SELECT * FROM items WHERE id=?", (item_id,)).fetchone()
        if not row:
            raise HTTPException(404, "item não encontrado")
        if original and "en" not in (row["idioma"] or "").split(","):
            raise HTTPException(400, "este título não está no catálogo EN")
        episodes = []
        selected_episodes = []
        if row["tipo"] == "s":
            episodes = con.execute("SELECT temp,ep,fontes FROM episodes WHERE item_id=? AND versao=? "
                                    "ORDER BY temp,ep", (item_id, version)).fetchall()
            if not episodes:
                raise HTTPException(400, "sem episódios nesta versão")
            scope = str(body.get("alcance", "episodios"))
            if scope == "serie":
                selected_episodes = episodes
            elif scope in ("episodios", "temporada"):
                try:
                    season = int(body.get("temporada") or episodes[0]["temp"])
                except (ValueError, TypeError):
                    raise HTTPException(400, "temporada inválida")
                season_rows = [ep for ep in episodes if ep["temp"] == season]
                if not season_rows:
                    raise HTTPException(400, "temporada não encontrada")
                selected_episodes = (season_rows if scope == "temporada" else
                                     [ep for ep in season_rows if ep["ep"] in selecionar_episodios(
                                         body.get("episodios", "primeiro"), season_rows)])
            else:
                raise HTTPException(400, "alcance inválido")
        else:
            selected = set()
        title = core.limpar(f"{row['titulo']} ({row['ano']})" if row["ano"] else row["titulo"])
        media_folder = "series" if row["tipo"] == "s" else "movies"
        media_root = os.path.join(core.DESTINO, media_folder)
        created = []
        pending = []
        if row["tipo"] == "f":
            try:
                source_map = json.loads(row["fontes"] or "{}")
            except (TypeError, ValueError):
                source_map = {}
            sources = source_map.get(version) or []
            if not sources:
                raise HTTPException(400, "sem fonte nesta versão")
            job_title = f"{row['titulo']} [{version}]"
            directory = os.path.join(media_root, title)
            Path(directory).mkdir(parents=True, exist_ok=True)
            output_base = os.path.join(directory, f"{title} [{version}]")
            task_data = {"sources": sources, "output_base": output_base}
            if original:
                task_data.update({"version": "orig", "max_h": quality,
                                  "provider_offset": provider_offset, "legenda": legenda_ativa,
                                  "tmdb_id": row["tmdb_id"],
                                  "kind": "tv" if row["tipo"] == "s" else "movie"})
            task_json = json.dumps(task_data)
            cursor = con.execute("INSERT INTO jobs(titulo,status,task_json,item_id) VALUES(?, 'fila', ?, ?)",
                                 (job_title, task_json, item_id))
            job_id = cursor.lastrowid
            pending.append((job_id, job_title, sources, output_base))
            created.append(job_id)
        else:
            for episode in selected_episodes:
                try:
                    source_map = json.loads(episode["fontes"] or "[]")
                    sources = source_map.get(version, []) if isinstance(source_map, dict) else source_map
                except (TypeError, ValueError):
                    sources = []
                if not sources:
                    continue
                episode_title = f"{title} S{episode['temp']:02d}E{episode['ep']:02d} [{version}]"
                season_directory = os.path.join(media_root, title, f"Season {episode['temp']:02d}")
                Path(season_directory).mkdir(parents=True, exist_ok=True)
                file_title = f"{title} - S{episode['temp']:02d}E{episode['ep']:02d} [{version}]"
                output_base = os.path.join(season_directory, file_title)
                task_data = {"sources": sources, "output_base": output_base}
                if original:
                    task_data.update({"version": "orig", "max_h": quality,
                                      "provider_offset": provider_offset, "legenda": legenda_ativa,
                                      "tmdb_id": row["tmdb_id"], "kind": "tv",
                                      "season": int(episode["temp"]), "episode": int(episode["ep"])})
                task_json = json.dumps(task_data)
                cursor = con.execute("INSERT INTO jobs(titulo,status,task_json,item_id) VALUES(?, 'fila', ?, ?)",
                                     (episode_title, task_json, item_id))
                job_id = cursor.lastrowid
                pending.append((job_id, episode_title, sources, output_base))
                created.append(job_id)
        con.commit()
    for task in pending:
        enfileirar(task)
    if not created:
        raise HTTPException(400, "não há fontes para os episódios selecionados")
    return {"jobs": created}


@app.get("/api/jobs")
def jobs(req: Request, pagina: int = 0, limite: int = 25):
    checar(req)
    pagina = max(0, pagina)
    limite = max(1, min(100, limite))
    with session() as con:
        total = con.execute(
            "SELECT COUNT(*) FROM jobs WHERE hidden=0 AND status NOT IN ('concluido','erro')"
        ).fetchone()[0]
        paginas = (total + limite - 1) // limite
        pagina = min(pagina, max(0, paginas - 1))
        rows = [dict(row) for row in con.execute(
            "SELECT id,titulo,arquivo,status,pct,erro,criado,concluido_em,erro_em,bytes_done,bytes_total,"
            "item_id,hidden,aviso,iniciado_em,resolvendo_desde,baixando_desde,resolver_timeouts "
            "FROM jobs WHERE hidden=0 AND status NOT IN ('concluido','erro') ORDER BY CASE status "
            "WHEN 'baixando' THEN 0 WHEN 'resolvendo' THEN 1 WHEN 'aguardando_download' THEN 2 "
            "WHEN 'pausando' THEN 3 WHEN 'cancelando' THEN 4 WHEN 'fila' THEN 5 WHEN 'pausado' THEN 6 "
            "WHEN 'cancelado' THEN 7 ELSE 8 END, "
            "id DESC LIMIT ? OFFSET ?", (limite, pagina * limite))]
        active_rows = [dict(row) for row in con.execute(
            "SELECT id,titulo,arquivo,status,pct,erro,criado,concluido_em,erro_em,bytes_done,bytes_total,"
            "item_id,hidden,aviso,iniciado_em,resolvendo_desde,baixando_desde,resolver_timeouts FROM jobs "
            "WHERE hidden=0 AND status IN "
            "('resolvendo','aguardando_download','baixando','pausando','cancelando') ORDER BY id DESC")]
        counts = {row["status"]: row["total"] for row in
                  con.execute("SELECT status,COUNT(*) AS total FROM jobs WHERE hidden=0 GROUP BY status")}
    with active_progress_lock:
        progress_snapshot = {job_id: progress.copy() for job_id, progress in active_progress.items()}
    for row in rows + active_rows:
        progress = progress_snapshot.get(int(row["id"]))
        if progress:
            row.update(progress)
    return {"jobs": rows, "ativos": active_rows, "counts": counts, "total": total, "pagina": pagina,
            "limite": limite, "paginas": paginas}


@app.get("/api/jobs/failed")
def failed_jobs(req: Request, pagina: int = 0, limite: int = 25):
    checar(req)
    pagina = max(0, pagina)
    limite = max(1, min(50, limite))
    with session() as con:
        rows = [dict(row) for row in con.execute(
            "SELECT j.id,j.titulo,i.tipo AS item_tipo FROM jobs j "
            "LEFT JOIN items i ON i.id=j.item_id "
            "WHERE j.hidden=0 AND j.status='erro' ORDER BY j.erro_em DESC,j.id DESC")]
        entries = []
        series_groups = {}
        for row in rows:
            info = grupo_episodio_serie(row["titulo"], row["item_tipo"])
            if info:
                key, series, season, version = info
                entry = series_groups.get(key)
                if entry is None:
                    entry = {"tipo": "serie", "chave": f"{key[0]}|{season}|{key[2]}",
                             "serie": series, "temporada": season, "versao": version, "jobs": []}
                    series_groups[key] = entry
                    entries.append(entry)
                entry["jobs"].append(row)
            else:
                entries.append({"tipo": "job", "jobs": [row]})
        total = len(rows)
        grupos = len(entries)
        paginas = (grupos + limite - 1) // limite
        pagina = min(pagina, max(0, paginas - 1))
        pagina_entries = entries[pagina * limite:(pagina + 1) * limite]
        page_ids = [int(job["id"]) for entry in pagina_entries for job in entry["jobs"]]
        if page_ids:
            placeholders = ",".join("?" for _ in page_ids)
            full_rows = {int(row["id"]): dict(row) for row in con.execute(
                f"SELECT * FROM jobs WHERE hidden=0 AND status='erro' AND id IN ({placeholders})", page_ids)}
            for entry in pagina_entries:
                entry["jobs"] = [full_rows[job["id"]] for job in entry["jobs"]
                                 if job["id"] in full_rows]
        pagina_entries = [entry for entry in pagina_entries if entry["jobs"]]
    pagina_jobs = [job for entry in pagina_entries for job in entry["jobs"]]
    for row in pagina_jobs:
        row.pop("diagnostico", None)
    return {"jobs": pagina_jobs, "entries": pagina_entries, "total": total,
            "grupos": grupos, "pagina": pagina, "limite": limite, "paginas": paginas}


@app.get("/api/jobs/{job_id}/diagnostic")
def job_diagnostic(req: Request, job_id: int):
    checar(req)
    with session() as con:
        row = con.execute(
            "SELECT id,titulo,status,erro,diagnostico,criado,pct,bytes_done,bytes_total "
            "FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not row:
        raise HTTPException(404, "download não encontrado")
    try:
        diagnostic = json.loads(row["diagnostico"] or "")
    except (TypeError, ValueError, json.JSONDecodeError):
        diagnostic = None
    return {"job": {key: row[key] for key in
                     ("id", "titulo", "status", "erro", "criado", "pct", "bytes_done", "bytes_total")},
            "diagnostico": diagnostic}


def _completed_jobs_page(con: sqlite3.Connection, pagina: int = 0,
                         limite: int = 25) -> dict:
    pagina = max(0, pagina)
    limite = max(1, min(50, limite))
    total = con.execute(
        "SELECT COUNT(*) FROM jobs WHERE hidden=0 AND status='concluido'").fetchone()[0]
    paginas = (total + limite - 1) // limite
    pagina = min(pagina, max(0, paginas - 1))
    rows = [dict(row) for row in con.execute(
        "SELECT j.id,j.titulo,j.arquivo,j.concluido_em,j.criado,j.aviso,"
        "CASE WHEN i.tipo IN ('f','s') THEN i.tipo "
        "WHEN j.arquivo GLOB 'movies/*' THEN 'f' "
        "WHEN j.arquivo GLOB 'series/*' THEN 's' END AS tipo,"
        "COALESCE(NULLIF(j.bytes_done,0),NULLIF(j.bytes_total,0),0) AS tamanho "
        "FROM jobs j LEFT JOIN items i ON i.id=j.item_id "
        "WHERE j.hidden=0 AND j.status='concluido' "
        "ORDER BY COALESCE(j.concluido_em,j.criado) DESC,j.id DESC LIMIT ? OFFSET ?",
        (limite, pagina * limite))]
    return {"jobs": rows, "total": total, "pagina": pagina,
            "limite": limite, "paginas": paginas}


@app.get("/api/jobs/completed")
def completed_jobs(req: Request, pagina: int = 0, limite: int = 25):
    checar(req)
    with session() as con:
        result = _completed_jobs_page(con, pagina, limite)
    return result


@app.get("/api/storage")
def storage(req: Request):
    checar(req)
    global storage_cache
    now = time.monotonic()
    with storage_cache_lock:
        if storage_cache and now - storage_cache[0] < STORAGE_CACHE_TTL:
            return dict(storage_cache[1])
        usage = shutil.disk_usage(core.DESTINO)
        used = usage.total - usage.free
        percent_used = (used / usage.total * 100) if usage.total else 0
        result = {"pasta": core.DESTINO, "total": usage.total, "usado": used,
                  "livre": usage.free, "percentual_usado": round(percent_used, 1),
                  "escopo": "filesystem"}
        storage_cache = (now, result)
        return dict(result)


@app.post("/api/jobs/pause-all")
def pause_all_jobs(req: Request):
    checar(req)
    pausing = 0
    paused = 0
    with controle_lock:
        with session() as con:
            rows = con.execute(
                "SELECT id,status FROM jobs WHERE hidden=0 AND status IN ('fila','resolvendo','aguardando_download','baixando')"
            ).fetchall()
            for row in rows:
                job_id, status = int(row["id"]), row["status"]
                if status == "fila":
                    con.execute("UPDATE jobs SET status='pausado' WHERE id=?", (job_id,))
                    paused += 1
                    continue
                control = controles.get(job_id)
                if control:
                    control.pause()
                    con.execute("UPDATE jobs SET status='pausando' WHERE id=?", (job_id,))
                    pausing += 1
                else:
                    con.execute("UPDATE jobs SET status='pausado' WHERE id=?", (job_id,))
                    paused += 1
    return {"ok": True, "pausados": paused, "pausando": pausing}


@app.post("/api/jobs/resume-all")
def resume_all_jobs(req: Request):
    checar(req)
    tasks = []
    errors = 0
    with session() as con:
        rows = con.execute(
            "SELECT id,titulo,task_json FROM jobs WHERE hidden=0 AND status='pausado' ORDER BY id"
        ).fetchall()
        for row in rows:
            try:
                payload = json.loads(row["task_json"] or "")
                task = (int(row["id"]), row["titulo"], payload["sources"], payload["output_base"])
                con.execute("UPDATE jobs SET status='fila',erro=NULL,diagnostico=NULL,erro_em=NULL WHERE id=?", (row["id"],))
                tasks.append(task)
            except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                con.execute("UPDATE jobs SET status='erro',erro=?,erro_em=CURRENT_TIMESTAMP WHERE id=?",
                            ("dados do download não permitem retomada", row["id"]))
                errors += 1
    for task in tasks:
        enfileirar(task)
    return {"ok": True, "retomados": len(tasks), "erros": errors}


@app.post("/api/jobs/retry-all")
def retry_all_jobs(req: Request):
    checar(req)
    tasks = []
    errors = 0
    with session() as con:
        rows = con.execute(
            "SELECT id,titulo,task_json FROM jobs "
            "WHERE hidden=0 AND status='erro' ORDER BY id"
        ).fetchall()
        for row in rows:
            try:
                payload = json.loads(row["task_json"] or "")
                sources = payload["sources"]
                output_base = payload["output_base"]
                if not isinstance(sources, list) or not sources or not isinstance(output_base, str):
                    raise ValueError("payload inválido")
                job_id = int(row["id"])
                updated = con.execute(
                    "UPDATE jobs SET status='fila',pct=0,erro=NULL,diagnostico=NULL,erro_em=NULL,bytes_done=0,bytes_total=0,arquivo=NULL,resolver_timeouts=0 "
                    "WHERE id=? AND status='erro'", (job_id,)
                ).rowcount
                if updated:
                    tasks.append((job_id, row["titulo"], sources, output_base))
            except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                errors += 1
    for task in tasks:
        enfileirar(task)
    return {"ok": True, "retomados": len(tasks), "erros": errors}


@app.post("/api/jobs/{job_id}/retry-series-group")
def retry_series_group(req: Request, job_id: int):
    checar(req)
    tasks = []
    errors = 0
    with controle_lock:
        with session() as con:
            rows = [dict(row) for row in con.execute(
                "SELECT j.id,j.titulo,j.task_json,i.tipo AS item_tipo FROM jobs j "
                "LEFT JOIN items i ON i.id=j.item_id "
                "WHERE j.hidden=0 AND j.status='erro' ORDER BY j.erro_em DESC,j.id DESC")]
            seed = next((row for row in rows if int(row["id"]) == job_id), None)
            seed_info = grupo_episodio_serie(seed["titulo"], seed["item_tipo"]) if seed else None
            if not seed:
                raise HTTPException(404, "episódio com erro não encontrado")
            if not seed_info:
                raise HTTPException(409, "este download não pertence a um grupo de episódios")
            group_key = seed_info[0]
            matching = [row for row in rows
                        if (info := grupo_episodio_serie(row["titulo"], row["item_tipo"])) and info[0] == group_key]
            for row in matching:
                try:
                    payload = json.loads(row["task_json"] or "")
                    sources = payload["sources"]
                    output_base = payload["output_base"]
                    if not isinstance(sources, list) or not sources or not isinstance(output_base, str):
                        raise ValueError("payload inválido")
                    updated = con.execute(
                        "UPDATE jobs SET status='fila',pct=0,erro=NULL,diagnostico=NULL,erro_em=NULL,"
                        "bytes_done=0,bytes_total=0,arquivo=NULL,aviso=NULL,resolver_timeouts=0 "
                        "WHERE id=? AND hidden=0 AND status='erro'", (row["id"],)).rowcount
                    if updated:
                        tasks.append((int(row["id"]), row["titulo"], sources, output_base))
                except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                    errors += 1
    for task in tasks:
        enfileirar(task)
    return {"ok": True, "retomados": len(tasks), "erros": errors}


@app.delete("/api/jobs/{job_id}/series-group")
def delete_series_group(req: Request, job_id: int):
    checar(req)
    output_bases = []
    with controle_lock:
        with session() as con:
            rows = [dict(row) for row in con.execute(
                "SELECT j.id,j.titulo,j.task_json,i.tipo AS item_tipo FROM jobs j "
                "LEFT JOIN items i ON i.id=j.item_id "
                "WHERE j.hidden=0 AND j.status='erro' ORDER BY j.erro_em DESC,j.id DESC")]
            seed = next((row for row in rows if int(row["id"]) == job_id), None)
            seed_info = grupo_episodio_serie(seed["titulo"], seed["item_tipo"]) if seed else None
            if not seed:
                raise HTTPException(404, "episódio com erro não encontrado")
            if not seed_info:
                raise HTTPException(409, "este download não pertence a um grupo de episódios")
            group_key = seed_info[0]
            matching = [row for row in rows
                        if (info := grupo_episodio_serie(row["titulo"], row["item_tipo"])) and info[0] == group_key]
            download_root = Path(core.DESTINO).resolve()
            for row in matching:
                try:
                    payload = json.loads(row["task_json"] or "")
                    output_base = payload["output_base"]
                    if not isinstance(output_base, str):
                        raise ValueError("caminho inválido")
                    output_path = Path(output_base).expanduser().resolve()
                    if output_path == download_root or not output_path.is_relative_to(download_root):
                        raise ValueError("caminho fora da pasta de destino")
                    output_bases.append(output_base)
                except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                    raise HTTPException(409, "os dados de um episódio não permitem apagar o grupo com segurança")
            if matching:
                ids = [int(row["id"]) for row in matching]
                placeholders = ",".join("?" for _ in ids)
                con.execute(f"DELETE FROM jobs WHERE hidden=0 AND status='erro' AND id IN ({placeholders})", ids)
    for output_base in output_bases:
        limpar_dados_job(output_base)
    return {"ok": True, "apagados": len(output_bases)}


@app.post("/api/jobs/{job_id}/pause")
def pause_job(req: Request, job_id: int):
    checar(req)
    with controle_lock:
        with session() as con:
            row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise HTTPException(404, "job não encontrado")
            status = row["status"]
            if status == "pausado":
                return {"ok": True, "status": status}
            if status == "fila":
                con.execute("UPDATE jobs SET status='pausado' WHERE id=?", (job_id,))
                return {"ok": True, "status": "pausado"}
            if status not in ("resolvendo", "aguardando_download", "baixando"):
                raise HTTPException(409, "este download não pode ser pausado agora")
            control = controles.get(job_id)
            if control:
                control.pause()
                next_status = "pausando"
            else:
                next_status = "pausado"
            con.execute("UPDATE jobs SET status=? WHERE id=?", (next_status, job_id))
    return {"ok": True, "status": next_status}


@app.post("/api/jobs/{job_id}/resume")
def resume_job(req: Request, job_id: int):
    checar(req)
    task = None
    with session() as con:
        row = con.execute("SELECT titulo,status,task_json FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise HTTPException(404, "job não encontrado")
        if row["status"] != "pausado":
            raise HTTPException(409, "o download não está pausado")
        try:
            payload = json.loads(row["task_json"] or "")
            task = (job_id, row["titulo"], payload["sources"], payload["output_base"])
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            raise HTTPException(409, "dados do download não permitem retomada")
        con.execute("UPDATE jobs SET status='fila',erro=NULL,diagnostico=NULL,erro_em=NULL WHERE id=?", (job_id,))
    if task:
        enfileirar(task)
    return {"ok": True, "status": "fila"}


@app.post("/api/jobs/{job_id}/retry")
async def retry_job(req: Request, job_id: int):
    checar(req)
    try:
        body = await req.json()
    except (ValueError, TypeError):
        body = {}
    if not isinstance(body, dict):
        body = {}
    return await run_in_threadpool(_retry_job, job_id, body)


def _retry_job(job_id: int, body: dict):
    task = None
    with controle_lock:
        with session() as con:
            row = con.execute("SELECT titulo,status,task_json FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise HTTPException(404, "download não encontrado")
            retry_status = row["status"]
            if retry_status not in ("erro", "cancelado"):
                raise HTTPException(409, "só é possível tentar novamente downloads com erro ou cancelados")
            try:
                payload = json.loads(row["task_json"] or "")
                sources = payload["sources"]
                output_base = payload["output_base"]
                if not isinstance(sources, list) or not sources or not isinstance(output_base, str):
                    raise ValueError("payload inválido")
                if retry_status == "cancelado":
                    output_path = Path(output_base).expanduser().resolve()
                    download_root = Path(core.DESTINO).resolve()
                    if output_path == download_root or not output_path.is_relative_to(download_root):
                        raise ValueError("caminho fora da pasta de destino")
                    limpar_dados_job(output_base)
                if body.get("outro_servidor") and payload.get("version") == "orig":
                    payload["provider_offset"] = int(payload.get("provider_offset") or 0) + 1
                    con.execute("UPDATE jobs SET task_json=? WHERE id=?",
                                (json.dumps(payload), job_id))
                if body.get("outra_qualidade") and payload.get("version") == "orig":
                    current_quality = int(payload.get("max_h") or 1080)
                    payload["max_h"] = {1080: 720, 720: 480, 480: 1080}.get(current_quality, 720)
                    con.execute("UPDATE jobs SET task_json=? WHERE id=?",
                                (json.dumps(payload), job_id))
                task = (job_id, row["titulo"], sources, output_base)
            except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                raise HTTPException(409, "dados do download não permitem nova tentativa")
            updated = con.execute(
                "UPDATE jobs SET status='fila',pct=0,erro=NULL,diagnostico=NULL,erro_em=NULL,bytes_done=0,bytes_total=0,arquivo=NULL,aviso=NULL,resolver_timeouts=0 "
                "WHERE id=? AND status=?", (job_id, retry_status)).rowcount
            if not updated:
                raise HTTPException(409, "o download mudou de estado; atualize a lista")
    enfileirar(task)
    return {"ok": True, "status": "fila"}


@app.post("/api/jobs/{job_id}/cancel")
def cancel_job(req: Request, job_id: int):
    checar(req)
    output_base = None
    active = False
    with controle_lock:
        with session() as con:
            row = con.execute("SELECT status,task_json FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise HTTPException(404, "job não encontrado")
            if row["status"] in ("concluido", "erro", "cancelado"):
                raise HTTPException(409, "este download já terminou")
            try:
                output_base = json.loads(row["task_json"] or "")["output_base"]
            except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                raise HTTPException(409, "dados do download não permitem limpeza segura")
            if row["status"] in ("resolvendo", "aguardando_download", "baixando", "pausando", "cancelando"):
                control = controles.get(job_id)
                if control:
                    control.cancel()
                    con.execute("UPDATE jobs SET status='cancelando' WHERE id=?", (job_id,))
                else:
                    con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL WHERE id=?",
                                (job_id,))
            else:
                con.execute("UPDATE jobs SET status='cancelado',pct=0,arquivo=NULL WHERE id=?", (job_id,))
    if output_base:
        # Se o worker ainda está ativo, ele limpa no próximo ponto de controle.
        with controle_lock:
            active = job_id in controles
        if not active:
            limpar_dados_job(output_base)
    return {"ok": True, "status": "cancelando" if active else "cancelado"}


@app.delete("/api/jobs/{job_id}")
def delete_job(req: Request, job_id: int):
    checar(req)
    with controle_lock:
        with session() as con:
            row = con.execute("SELECT status,task_json FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise HTTPException(404, "job não encontrado")
            if row["status"] in ("fila", "resolvendo", "aguardando_download", "baixando", "pausando", "pausado", "cancelando"):
                raise HTTPException(409, "não é possível apagar um download em andamento")
            if row["status"] == "cancelado":
                try:
                    payload = json.loads(row["task_json"] or "")
                    output_base = payload["output_base"]
                    if not isinstance(output_base, str):
                        raise ValueError("caminho inválido")
                except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                    raise HTTPException(409, "dados do download não permitem limpeza segura")
                output_path = Path(output_base).expanduser().resolve()
                download_root = Path(core.DESTINO).resolve()
                if output_path == download_root or not output_path.is_relative_to(download_root):
                    raise HTTPException(409, "caminho do download fora da pasta de destino")
                limpar_dados_job(output_base)
            con.execute("DELETE FROM jobs WHERE id=?", (job_id,))
    return {"ok": True}


@app.post("/api/jobs/clear")
async def clear_jobs(req: Request):
    checar(req)
    try:
        body = await req.json()
        scope = body.get("scope")
    except (ValueError, AttributeError):
        raise HTTPException(400, "escopo inválido")
    return await run_in_threadpool(_clear_jobs, scope)


def _clear_jobs(scope: object):
    if scope not in ("completed", "list"):
        raise HTTPException(400, "escopo inválido")

    temporary_paths = []
    active_statuses = ("resolvendo", "aguardando_download", "baixando", "pausando", "cancelando")
    with controle_lock:
        with session() as con:
            if scope == "completed":
                rows = con.execute("SELECT id FROM jobs WHERE hidden=0 AND status='concluido'").fetchall()
            else:
                rows = con.execute(
                    "SELECT id,status,task_json FROM jobs WHERE hidden=0 AND status IN "
                    "('fila','pausado','concluido','erro','cancelado')").fetchall()
                for row in rows:
                    if row["status"] == "pausado":
                        try:
                            temporary_paths.append(json.loads(row["task_json"] or "")["output_base"])
                        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                            pass
            ids = [int(row["id"]) for row in rows]
            if ids:
                con.executemany(
                    "UPDATE jobs SET hidden=1,status=CASE WHEN status IN ('fila','pausado') "
                    "THEN 'cancelado' ELSE status END,pct=CASE WHEN status IN ('fila','pausado') "
                    "THEN 0 ELSE pct END WHERE id=?", [(job_id,) for job_id in ids])

    for output_base in temporary_paths:
        limpar_progresso_job(output_base)
    remaining = _contagens_jobs() if scope == "list" else {}
    return {"ok": True, "limpos": len(ids),
            "ativos_preservados": sum(count for status, count in remaining.items()
                                      if status in active_statuses)}


def _contagens_jobs() -> dict[str, int]:
    with session() as con:
        return {row["status"]: row["total"] for row in
                con.execute("SELECT status,COUNT(*) AS total FROM jobs WHERE hidden=0 GROUP BY status")}


@app.get("/api/arquivos")
def files(req: Request, pagina_filmes: int = 0, pagina_series: int = 0,
          limite: int = 25):
    checar(req)
    limite = max(1, min(100, limite))
    pages = {
        "movies": max(0, pagina_filmes),
        "series": max(0, pagina_series),
    }
    result = {}
    with session() as con:
        for folder in ("movies", "series"):
            path_pattern = f"{folder}/*"
            kind = "f" if folder == "movies" else "s"
            latest_files = (
                "WITH latest AS ("
                " SELECT arquivo,MAX(id) AS id FROM jobs"
                " WHERE status='concluido' AND arquivo GLOB ?"
                " AND arquivo IS NOT NULL AND arquivo!=''"
                " GROUP BY arquivo"
                "), classified AS ("
                " SELECT j.arquivo,j.criado,j.concluido_em,j.id,"
                " CASE WHEN i.tipo IN ('f','s') THEN i.tipo"
                " WHEN j.arquivo GLOB 'movies/*' THEN 'f'"
                " WHEN j.arquivo GLOB 'series/*' THEN 's' END AS tipo,"
                " COALESCE(NULLIF(j.bytes_done,0),NULLIF(j.bytes_total,0),0) AS tamanho"
                " FROM latest l JOIN jobs j ON j.id=l.id"
                " LEFT JOIN items i ON i.id=j.item_id"
                ") "
            )
            media_filter = "(lower(arquivo) LIKE '%.mp4' OR lower(arquivo) LIKE '%.mkv')"
            total = con.execute(
                latest_files + f"SELECT COUNT(*) FROM classified WHERE tipo=? AND {media_filter}",
                (path_pattern, kind)).fetchone()[0]
            total = int(total or 0)
            page_count = (total + limite - 1) // limite
            page = min(pages[folder], max(0, page_count - 1))
            rows = con.execute(
                latest_files + f"SELECT arquivo,criado,concluido_em,tipo,tamanho FROM classified "
                f"WHERE tipo=? AND {media_filter} "
                "ORDER BY COALESCE(concluido_em,criado) DESC,id DESC LIMIT ? OFFSET ?",
                (path_pattern, kind, limite, page * limite)).fetchall()
            entries = []
            for row in rows:
                # Validação lexical evita acesso ao sistema de arquivos durante a listagem.
                relative = PurePosixPath(row["arquivo"])
                if (relative.is_absolute() or ".." in relative.parts or
                        not relative.parts or relative.parts[0] != folder):
                    continue
                if relative.suffix.lower() not in (".mp4", ".mkv"):
                    continue
                relative_name = relative.as_posix()
                entries.append({"nome": relative_name, "tipo": row["tipo"],
                                "tamanho": int(row["tamanho"] or 0),
                                "conclusao": row["concluido_em"],
                                "url": ticket_media(relative_name)})
            result[folder] = {"arquivos": entries, "total": total,
                              "pagina": page, "paginas": page_count}
    return result


def media_path(relative: str) -> str:
    root = Path(core.DESTINO).resolve()
    candidate = (root / relative).resolve()
    if not candidate.is_relative_to(root) or not candidate.is_file():
        raise HTTPException(404, "arquivo não encontrado")
    return str(candidate)


@app.get("/media/{caminho:path}")
def media(req: Request, caminho: str, expires: int = 0, sig: str = ""):
    header_ok = bool(TOKEN and req.headers.get("x-token") == TOKEN)
    cookie_ok = bool(TOKEN and validar_sessao_media(req.cookies.get("saimo_media", "")))
    ticket_ok = bool(TOKEN and validar_ticket(caminho, expires, sig))
    if TOKEN and not (header_ok or cookie_ok or ticket_ok):
        raise HTTPException(401, "token inválido ou link expirado")
    response = FileResponse(media_path(caminho))
    if ticket_ok and not cookie_ok:
        cookie, expires_at = criar_sessao_media()
        response.set_cookie("saimo_media", cookie, max_age=max(0, expires_at - int(time.time())),
                            httponly=True, secure=req.url.scheme == "https", samesite="lax",
                            path="/media")
    return response


@app.delete("/media/{caminho:path}")
def remove_media(req: Request, caminho: str):
    checar(req)
    os.remove(media_path(caminho))
    return {"ok": True}


@app.get("/api/config")
def config(req: Request, somente_pasta: bool = False):
    checar(req)
    if somente_pasta:
        return {"pasta": core.DESTINO,
                "polling_active_interval_ms": POLLING_ACTIVE_INTERVAL_MS,
                "polling_idle_interval_ms": POLLING_IDLE_INTERVAL_MS,
                "catalog_sync_poll_interval_ms": CATALOG_SYNC_POLL_INTERVAL_MS,
                "storage_poll_interval_ms": STORAGE_POLL_INTERVAL_MS}
    with session() as con:
        item_count = con.execute("SELECT COUNT(*) FROM items").fetchone()[0]
        poster_rows = con.execute(
            "SELECT poster FROM items WHERE poster IS NOT NULL AND poster!=''").fetchall()
    local_posters = sum(
        1 for row in poster_rows
        if row["poster"].startswith("/posters/")
        and (POSTERS / Path(row["poster"]).name).is_file()
    )
    remote_posters = sum(1 for row in poster_rows
                         if row["poster"].startswith(("http://", "https://")))
    return {"pasta": core.DESTINO, "qualidade": core.QUALIDADE,
            "existe_ffmpeg": shutil.which("ffmpeg") is not None,
            "catalogo_sincronizado": item_count > 0, "total_itens": item_count,
            "itens_com_capa": len(poster_rows), "capas_locais_encontradas": local_posters,
            "capas_remotas": remote_posters}


app.mount("/posters", StaticFiles(directory=str(POSTERS)), name="posters")
app.mount("/", StaticFiles(directory="static", html=True), name="ui")

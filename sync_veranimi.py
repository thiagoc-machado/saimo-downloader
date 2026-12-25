#!/usr/bin/env python3
"""Sincroniza a lista de animes do Veranimi para o catálogo local do Saimo."""
from __future__ import annotations

import sqlite3
import threading
import time
import unicodedata
from pathlib import Path
import os
from datetime import datetime

from dotenv import load_dotenv

import saimo_veranimi

load_dotenv()
DB = Path(os.getenv("SAIMO_DB", "./data/catalog.db")).expanduser().resolve()
CANCEL: threading.Event | None = None


def _norm(value: str) -> str:
    value = unicodedata.normalize("NFKD", value.casefold())
    value = "".join(char for char in value if not unicodedata.combining(char))
    return " ".join(value.split())


def _con() -> sqlite3.Connection:
    DB.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB, timeout=30, check_same_thread=False)
    con.execute("PRAGMA busy_timeout=30000")
    con.row_factory = sqlite3.Row
    con.executescript("""
    CREATE TABLE IF NOT EXISTS items(
      id INTEGER PRIMARY KEY, tipo TEXT NOT NULL, titulo TEXT NOT NULL,
      titulo_norm TEXT NOT NULL, ano TEXT NOT NULL DEFAULT '', letra TEXT,
      pedaco INTEGER DEFAULT 0, poster TEXT, generos TEXT DEFAULT '',
      sinopse TEXT DEFAULT '', fontes TEXT DEFAULT '{}', eps INTEGER DEFAULT 0,
      tmdb_id INTEGER, atores TEXT DEFAULT '', diretores TEXT DEFAULT '', destaque INTEGER DEFAULT 0,
      idioma TEXT DEFAULT 'pt', titulo_en TEXT, titulo_en_norm TEXT, poster_en TEXT,
      UNIQUE(tipo,titulo,ano));
    CREATE TABLE IF NOT EXISTS episodes(
      item_id INTEGER NOT NULL,temp INTEGER NOT NULL,ep INTEGER NOT NULL,
      versao TEXT NOT NULL,fontes TEXT NOT NULL DEFAULT '[]',
      PRIMARY KEY(item_id,temp,ep,versao));
    CREATE TABLE IF NOT EXISTS veranimi_items(
      item_id INTEGER PRIMARY KEY, anime_id INTEGER NOT NULL, anime_url TEXT NOT NULL,
      atualizado INTEGER NOT NULL, episodios_atualizado INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS catalog_sync_status_veranimi(
      id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL DEFAULT 'ocioso',
      fase TEXT, atual TEXT, processados INTEGER NOT NULL DEFAULT 0,
      total INTEGER NOT NULL DEFAULT 0, iniciado TEXT, finalizado TEXT,
      erro TEXT, cancelar INTEGER NOT NULL DEFAULT 0);
    INSERT OR IGNORE INTO catalog_sync_status_veranimi(id,status) VALUES(1,'ocioso');
    """)
    columns = {row[1] for row in con.execute("PRAGMA table_info(items)")}
    for column, definition in {"idioma": "TEXT DEFAULT 'pt'", "diretores": "TEXT DEFAULT ''",
                               "titulo_en": "TEXT", "titulo_en_norm": "TEXT", "poster_en": "TEXT"}.items():
        if column not in columns:
            con.execute(f"ALTER TABLE items ADD COLUMN {column} {definition}")
    site_columns = {row[1] for row in con.execute("PRAGMA table_info(veranimi_items)")}
    if "episodios_atualizado" not in site_columns:
        con.execute("ALTER TABLE veranimi_items ADD COLUMN episodios_atualizado INTEGER NOT NULL DEFAULT 0")
    return con


def _status(con: sqlite3.Connection, **fields) -> None:
    if not fields:
        return
    assignments = ", ".join(f"{key}=?" for key in fields)
    con.execute(f"UPDATE catalog_sync_status_veranimi SET {assignments} WHERE id=1",
                list(fields.values()))
    con.commit()


def _upsert(con: sqlite3.Connection, record: dict) -> int | None:
    title = str(record.get("title") or "").strip()
    if not title:
        return None
    existing = con.execute(
        "SELECT id,idioma FROM items WHERE tipo='s' AND titulo=? AND ano=''", (title,)).fetchone()
    if existing:
        languages = [value for value in str(existing["idioma"] or "pt").split(",") if value]
        if "veranimi" not in languages:
            languages.append("veranimi")
        item_id = int(existing["id"])
        con.execute("""UPDATE items SET idioma=?,
            poster=CASE WHEN poster IS NULL OR poster='' THEN ? ELSE poster END,
            sinopse=CASE WHEN sinopse IS NULL OR sinopse='' THEN ? ELSE sinopse END,
            titulo_norm=CASE WHEN titulo_norm IS NULL OR titulo_norm='' THEN ? ELSE titulo_norm END
            WHERE id=?""",
            (",".join(languages), record.get("poster") or "", record.get("overview") or "",
             _norm(title), item_id))
    else:
        letter = title[0].upper() if title[0].isalpha() and title[0].isascii() else None
        cursor = con.execute("""INSERT INTO items(
            tipo,titulo,titulo_norm,ano,letra,pedaco,poster,generos,sinopse,fontes,eps,
            atores,diretores,destaque,idioma)
            VALUES('s',?,?, '',?,0,?,'',?,'{}',0,'[]','[]',0,'veranimi')""",
            (title, _norm(title), letter, record.get("poster") or "", record.get("overview") or ""))
        item_id = int(cursor.lastrowid)
    con.execute("INSERT OR REPLACE INTO veranimi_items(item_id,anime_id,anime_url,atualizado) VALUES(?,?,?,?)",
                (item_id, int(record["id"]), record["url"], int(time.time())))
    return item_id


def _cancelled() -> bool:
    return bool(CANCEL and CANCEL.is_set())


def main(args=None, cancel_event: threading.Event | None = None) -> None:
    global CANCEL
    CANCEL = cancel_event
    con = _con()
    processed = total = failures = 0
    try:
        _status(con, status="executando", fase="Lendo catálogo Veranimi", atual="", processados=0,
                total=0, iniciado=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                finalizado=None, erro=None, cancelar=0)
        page = 1
        while not _cancelled():
            records, pages, remote_total = saimo_veranimi.catalog_page(page)
            if page == 1:
                total = int(remote_total or pages * 100 or len(records))
                _status(con, total=total, atual=f"Página {page}")
            if not records:
                break
            for record in records:
                if _cancelled():
                    break
                try:
                    parsed = saimo_veranimi.catalog_record(record)
                    if parsed:
                        _upsert(con, parsed)
                    else:
                        failures += 1
                except (sqlite3.Error, KeyError, TypeError, ValueError):
                    failures += 1
                processed += 1
                if processed % 25 == 0 or processed == total:
                    _status(con, processados=processed, total=max(total, processed),
                            atual=str((record.get("title") or {}).get("rendered") or "")[:180])
            con.commit()
            if (pages and page >= pages) or (not pages and len(records) < 100):
                break
            page += 1
        if _cancelled():
            _status(con, status="interrompido", fase="Interrompido", processados=processed,
                    total=max(total, processed), atual="Atualização interrompida pelo usuário",
                    finalizado=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), cancelar=1)
        elif failures and not processed:
            _status(con, status="erro", fase="Falhou", erro="Não foi possível ler registros do catálogo Veranimi",
                    processados=processed, total=max(total, processed),
                    finalizado=datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        else:
            _status(con, status="concluido", fase="Catálogo Veranimi atualizado", atual="",
                    processados=processed, total=processed,
                    erro=(f"{failures} registros foram ignorados" if failures else None),
                    finalizado=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), cancelar=0)
    except Exception as exc:
        _status(con, status="erro", fase="Falhou", erro=f"{type(exc).__name__}: {str(exc)[:240]}",
                processados=processed, total=max(total, processed),
                finalizado=datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        raise
    finally:
        con.close()
        saimo_veranimi.close_thread_session()
        CANCEL = None


if __name__ == "__main__":
    main()

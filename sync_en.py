#!/usr/bin/env python3
"""Sincroniza o catálogo EN com os títulos publicados pela API do VixSrc.

O VixSrc define quais filmes e séries entram no catálogo. O TMDb completa os
metadados e a lista de episódios. Reaproveita fichas existentes do catálogo PT.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import threading
import time
import unicodedata
from datetime import datetime
from pathlib import Path
from hashlib import sha256

import requests
from dotenv import load_dotenv

load_dotenv()

DB = Path(os.getenv("SAIMO_DB", "./data/catalog.db")).expanduser().resolve()
TOKEN = os.getenv("SAIMO_TMDB_TOKEN", "").strip()
API_KEY = os.getenv("SAIMO_TMDB_API_KEY", "").strip()
IDIOMA = "en"
PAUSA = 0.28
UA = "saimo-en/1.0"
VIXSRC = "https://vixsrc.to"
CANCEL: threading.Event | None = None


def _con() -> sqlite3.Connection:
    DB.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB, timeout=30, check_same_thread=False)
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("PRAGMA journal_mode=WAL")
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
    CREATE TABLE IF NOT EXISTS tmdb_en_cache(
      chave TEXT PRIMARY KEY,payload TEXT NOT NULL,obtido INTEGER NOT NULL);
    """)
    columns = {row[1] for row in con.execute("PRAGMA table_info(items)")}
    migrations = {"idioma": "TEXT DEFAULT 'pt'", "diretores": "TEXT DEFAULT ''",
                  "titulo_en": "TEXT", "titulo_en_norm": "TEXT", "poster_en": "TEXT"}
    for column, definition in migrations.items():
        if column not in columns:
            con.execute(f"ALTER TABLE items ADD COLUMN {column} {definition}")
    return con


def _cancelado() -> bool:
    return bool(CANCEL and CANCEL.is_set())


def _status(con: sqlite3.Connection, **campos) -> None:
    if not campos:
        return
    sets = ", ".join(f"{k}=?" for k in campos)
    con.execute(f"UPDATE catalog_sync_status_en SET {sets} WHERE id=1", list(campos.values()))
    con.commit()


def _norm(texto: str) -> str:
    sem_acento = "".join(c for c in unicodedata.normalize("NFKD", texto)
                         if not unicodedata.combining(c))
    return " ".join(sem_acento.casefold().split())


def _env_bool(nome: str, padrao: bool = False) -> bool:
    valor = os.getenv(nome)
    if valor is None or not valor.strip():
        return padrao
    normalizado = valor.strip().lower()
    if normalizado in {"true", "1", "yes", "on"}:
        return True
    if normalizado in {"false", "0", "no", "off"}:
        return False
    raise ValueError(f"{nome} deve ser true ou false")


def _tmdb(caminho: str, *, cache_con: sqlite3.Connection | None = None, **params) -> dict:
    params.setdefault("language", "en-US")
    cache_params = {key: value for key, value in params.items() if key != "api_key"}
    cache_key = sha256(json.dumps([caminho, cache_params], sort_keys=True,
                                  ensure_ascii=False).encode("utf-8")).hexdigest()
    owner = cache_con or _con()
    close_owner = cache_con is None
    try:
        cached = owner.execute("SELECT payload,obtido FROM tmdb_en_cache WHERE chave=?",
                               (cache_key,)).fetchone()
        if cached:
            payload = json.loads(cached["payload"])
            if close_owner:
                owner.close()
            return payload
    except (sqlite3.Error, ValueError, TypeError):
        pass
    headers = {"accept": "application/json", "user-agent": UA}
    if TOKEN:
        headers["Authorization"] = f"Bearer {TOKEN}"
    else:
        params["api_key"] = API_KEY
    try:
        r = requests.get(f"https://api.themoviedb.org/3/{caminho}", params=params,
                         headers=headers, timeout=(5, 25))
        r.raise_for_status()
        payload = r.json()
        try:
            owner.execute("INSERT OR REPLACE INTO tmdb_en_cache(chave,payload,obtido) VALUES(?,?,?)",
                          (cache_key, json.dumps(payload, ensure_ascii=False), int(time.time())))
            owner.commit()
        except sqlite3.Error:
            pass
        return payload
    finally:
        if close_owner:
            owner.close()


def _vixsrc_registros(payload: object) -> list:
    """Aceita lista direta ou os wrappers JSON mais comuns de endpoints de catálogo."""
    if isinstance(payload, list):
        return payload
    if not isinstance(payload, dict):
        return []
    for chave in ("results", "result", "data", "items", "list", "catalog",
                  "titles", "entries", "ids", "movies", "shows", "tv"):
        if chave in payload:
            registros = _vixsrc_registros(payload[chave])
            if registros:
                return registros
    if any(chave in payload for chave in
           ("tmdb_id", "tmdbId", "tmdb", "imdb_id", "imdbId", "imdb", "id")):
        return [payload]
    # Alguns feeds representam o catálogo como um objeto indexado pelo ID.
    registros = []
    for chave, valor in payload.items():
        if re.fullmatch(r"(?:tt\d+|\d+)", str(chave), re.IGNORECASE):
            registros.append({"id": chave, **(valor if isinstance(valor, dict) else {})})
    return registros


def _vixsrc_lista(tipo: str) -> list:
    # O endpoint de catálogo rejeita `lang=en`; idioma é filtrado pelos metadados TMDb.
    resposta = requests.get(f"{VIXSRC}/api/list/{tipo}",
                           headers={"accept": "application/json", "user-agent": UA},
                           timeout=(5, 30))
    resposta.raise_for_status()
    try:
        payload = resposta.json()
    except ValueError as exc:
        raise RuntimeError(f"A API do VixSrc retornou JSON inválido para {tipo}") from exc
    registros = _vixsrc_registros(payload)
    if not registros and payload not in ([], {}, None):
        raise RuntimeError(f"Formato inesperado na lista {tipo} da API do VixSrc")
    return registros


def _registro_tem_id(registro: object) -> bool:
    """Descarta linhas sem um ID utilizável antes de tentar enriquecê-las."""
    if isinstance(registro, (str, int)):
        valor = str(registro).strip()
        return bool(re.fullmatch(r"tt\d+", valor, re.IGNORECASE) or
                    (re.fullmatch(r"\d+", valor) and int(valor) > 0))
    if not isinstance(registro, dict):
        return False
    for chave in ("tmdb_id", "tmdbId", "tmdb", "id_tmdb", "tmdbid",
                  "imdb_id", "imdbId", "imdb", "imdbID", "id"):
        valor = registro.get(chave)
        if valor is None:
            continue
        texto = str(valor).strip()
        if re.fullmatch(r"tt\d+", texto, re.IGNORECASE):
            return True
        if re.fullmatch(r"\d+", texto) and int(texto) > 0:
            return True
    return False


def _id_tmdb(con: sqlite3.Connection, registro: object, tipo: str) -> int | None:
    """Extrai um ID TMDb ou converte um IMDb ID pela rota /find do TMDb."""
    imdb = None
    candidatos = []
    if isinstance(registro, (str, int)):
        candidatos.append(registro)
    elif isinstance(registro, dict):
        for chave in ("tmdb_id", "tmdbId", "tmdb", "id_tmdb", "tmdbid"):
            if registro.get(chave) is not None:
                candidatos.append(registro[chave])
        for chave in ("imdb_id", "imdbId", "imdb", "imdbID"):
            if registro.get(chave):
                imdb = str(registro[chave]).strip()
                break
        if registro.get("id") is not None:
            candidatos.append(registro["id"])

    for candidato in candidatos:
        valor = str(candidato).strip()
        if re.fullmatch(r"\d+", valor):
            if int(valor) > 0:
                return int(valor)
            continue
        if re.fullmatch(r"tt\d+", valor, re.IGNORECASE):
            imdb = valor
            break
    if not imdb:
        return None

    encontrados = _tmdb(f"find/{imdb}", cache_con=con, external_source="imdb_id")
    resultados = encontrados.get("movie_results" if tipo == "f" else "tv_results") or []
    return int(resultados[0]["id"]) if resultados and resultados[0].get("id") else None


def _fonte(kind: str, tmdb: int, season: int = 0, episode: int = 0) -> list[dict]:
    base = {"kind": kind, "tmdb": tmdb}
    if season:
        base |= {"season": season, "episode": episode}
    return [{"provider": "vixsrc", **base}, {"provider": "vidlink", **base},
            {"provider": "vidsrc", **base}, {"provider": "capture", **base}]


def _capa(con: sqlite3.Connection, item_id: int, caminho: str | None) -> None:
    if not caminho:
        return
    con.execute("UPDATE items SET poster=? WHERE id=? AND (poster IS NULL OR poster='')",
                (f"https://image.tmdb.org/t/p/w500/{caminho.lstrip('/')}", item_id))
    con.commit()


def _upsert(con: sqlite3.Connection, tipo: str, dados: dict, destaque: int) -> int | None:
    titulo = str(dados.get("title") or dados.get("name") or
                 dados.get("original_title") or dados.get("original_name") or "").strip()
    if not titulo:
        return None
    titulo_en = titulo
    ano = str(dados.get("release_date") or dados.get("first_air_date") or "")[:4]
    norm = _norm(titulo)
    norm_en = _norm(titulo_en)
    letra = titulo[0].upper() if titulo[0].upper() in "ABCDEFGHIJKLMNOPQRSTUVWXYZ" else None
    poster_path = str(dados.get("poster_path") or "").strip()
    poster_en = (f"https://image.tmdb.org/t/p/w500/{poster_path.lstrip('/')}"
                 if poster_path else None)
    generos = ", ".join(g.get("name", "") for g in dados.get("genres") or []
                        if isinstance(g, dict) and g.get("name"))
    sinopse = str(dados.get("overview") or "").strip()
    credits = (dados.get("credits") or {})
    atores = list(dict.fromkeys(
        person.get("name", "").strip() for person in (credits.get("cast") or [])[:12]
        if isinstance(person, dict) and person.get("name")))
    diretores = list(dict.fromkeys(
        person.get("name", "").strip() for person in (credits.get("crew") or [])
        if isinstance(person, dict) and person.get("job") == "Director" and person.get("name")))
    if tipo == "s" and not diretores:
        diretores = list(dict.fromkeys(
            person.get("name", "").strip() for person in dados.get("created_by") or []
            if isinstance(person, dict) and person.get("name")))
    fontes_map = {"orig": _fonte("movie" if tipo == "f" else "tv", int(dados["id"]))}
    fontes = json.dumps(fontes_map, ensure_ascii=False)
    tmdb_id = int(dados["id"])
    existing = con.execute("""SELECT id,idioma,fontes FROM items
                              WHERE tipo=? AND tmdb_id=?
                              ORDER BY CASE WHEN instr(',' || ifnull(idioma,'') || ',', ',pt,')>0
                                            THEN 0 ELSE 1 END,id LIMIT 1""",
                           (tipo, tmdb_id)).fetchone()
    if existing:
        languages = set((existing["idioma"] or "pt").split(","))
        languages.add(IDIOMA)
        con.execute("""UPDATE items SET titulo_en=?,titulo_en_norm=?,
                       poster_en=?,tmdb_id=?,idioma=?,
                       atores=?,diretores=?,destaque=? WHERE id=?""",
                    (titulo_en, norm_en, poster_en, tmdb_id,
                     ",".join(sorted(language for language in languages if language)),
                     json.dumps(atores, ensure_ascii=False),
                     json.dumps(diretores, ensure_ascii=False), destaque, existing["id"]))
        item_id = int(existing["id"])
    else:
        con.execute("""INSERT INTO items(tipo,titulo,titulo_norm,ano,letra,generos,sinopse,
                         tmdb_id,atores,diretores,destaque,idioma,fontes,
                         titulo_en,titulo_en_norm,poster_en)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(tipo,titulo,ano) DO UPDATE SET
                         idioma = CASE WHEN instr(',' || ifnull(items.idioma,'') || ',', ',en,') = 0
                                       THEN trim(ifnull(items.idioma,'') || ',en', ',')
                                       ELSE items.idioma END,
                         tmdb_id=excluded.tmdb_id,
                         titulo_en=excluded.titulo_en,
                         titulo_en_norm=excluded.titulo_en_norm,
                         poster_en=excluded.poster_en""",
                    (tipo, titulo, norm, ano, letra, generos, sinopse,
                     tmdb_id, json.dumps(atores, ensure_ascii=False),
                     json.dumps(diretores, ensure_ascii=False), destaque, IDIOMA, fontes,
                     titulo_en, norm_en, poster_en))
        linha = con.execute("SELECT id FROM items WHERE tipo=? AND titulo=? AND ano=?",
                            (tipo, titulo, ano)).fetchone()
        item_id = int(linha["id"]) if linha else None
    if item_id is None:
        return None
    linha = con.execute("SELECT id,fontes FROM items WHERE id=?", (item_id,)).fetchone()
    if not linha:
        return None
    con.execute("UPDATE items SET atores=?,diretores=? WHERE id=?",
                (json.dumps(atores, ensure_ascii=False),
                 json.dumps(diretores, ensure_ascii=False), linha["id"]))
    mapa = {}
    try:
        mapa = json.loads(linha["fontes"] or "{}")
    except ValueError:
        mapa = {}
    if not isinstance(mapa, dict):
        mapa = {}
    mapa["orig"] = fontes_map["orig"]
    con.execute("UPDATE items SET fontes=? WHERE id=?",
                (json.dumps(mapa, ensure_ascii=False), linha["id"]))
    con.commit()
    _capa(con, item_id, poster_path)
    return item_id


def _episodios(con: sqlite3.Connection, item_id: int, tmdb: int, temporadas: int,
               pausa: float = PAUSA) -> int:
    total = 0
    for temporada in range(1, temporadas + 1):
        if _cancelado():
            break
        try:
            dados = _tmdb(f"tv/{tmdb}/season/{temporada}", cache_con=con)
        except requests.RequestException:
            continue
        for ep in dados.get("episodes") or []:
            numero = int(ep.get("episode_number") or 0)
            if not numero:
                continue
            fontes = json.dumps({"orig": _fonte("tv", tmdb, temporada, numero)},
                                ensure_ascii=False)
            con.execute("""INSERT INTO episodes(item_id,temp,ep,versao,fontes)
                           VALUES(?,?,?,'orig',?)
                           ON CONFLICT(item_id,temp,ep,versao) DO UPDATE SET
                             fontes=excluded.fontes""",
                        (item_id, temporada, numero, fontes))
            total += 1
        con.commit()
        time.sleep(pausa)
    return total


def main(args=None, cancel_event: threading.Event | None = None) -> dict:
    global CANCEL
    CANCEL = cancel_event or threading.Event()
    args = args or argparse.Namespace()
    full_sync = _env_bool("SAIMO_EN_FULL_SYNC")
    if full_sync:
        limite = 0
    else:
        limite_config = getattr(args, "limite", None)
        if limite_config is None:
            limite_config = os.getenv("SAIMO_EN_CATALOG_LIMIT", "300")
        limite = int(limite_config)
    if limite < 0:
        raise ValueError("SAIMO_EN_CATALOG_LIMIT deve ser zero ou maior")
    temporadas_max = int(getattr(args, "temporadas", 20) or 20)
    pausa = float(getattr(args, "pausa", PAUSA) or PAUSA)
    so_capas = bool(getattr(args, "somente_capas", False))

    con = _con()
    con.executescript("""
    CREATE TABLE IF NOT EXISTS catalog_sync_status_en(
      id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL DEFAULT 'ocioso',
      fase TEXT, atual TEXT, processados INTEGER NOT NULL DEFAULT 0,
      total INTEGER NOT NULL DEFAULT 0, feed INTEGER NOT NULL DEFAULT 0,
      feeds INTEGER NOT NULL DEFAULT 0, iniciado TEXT, finalizado TEXT,
      ultima_concluida TEXT, erro TEXT, cancelar INTEGER NOT NULL DEFAULT 0);
    INSERT OR IGNORE INTO catalog_sync_status_en(id,status) VALUES(1,'ocioso');
    """)
    _status(con, status="executando", fase="Preparando",
            atual="Atualizando catálogo EN sem cache" if full_sync else "Conectando ao VixSrc",
            processados=0, total=0, feed=0, feeds=2, iniciado=datetime.now().isoformat(),
            finalizado=None, erro=None, cancelar=0)

    try:
        if not TOKEN and not API_KEY:
            raise RuntimeError("Configure SAIMO_TMDB_TOKEN ou SAIMO_TMDB_API_KEY para completar os metadados do catálogo EN")
        if full_sync:
            # Esse cache é exclusivo do catálogo EN; PT e seus dados ficam intactos.
            con.execute("DELETE FROM tmdb_en_cache")
            con.commit()
        alvos: list[tuple[str, dict]] = []
        if not so_capas:
            _status(con, atual="Buscando lista de filmes no VixSrc", feed=1)
            filmes = [registro for registro in _vixsrc_lista("movie")
                      if _registro_tem_id(registro)]
            _status(con, atual="Buscando lista de séries no VixSrc", feed=2)
            series = [registro for registro in _vixsrc_lista("tv")
                      if _registro_tem_id(registro)]
            if not filmes and not series:
                raise RuntimeError("A API do VixSrc retornou as listas de filmes e séries vazias")
            alvos += [("f", d) for d in filmes]
            alvos += [("s", d) for d in series]
            if limite:
                alvos = alvos[:limite]

        _status(con, fase="Completando dados no TMDb", atual="Preparando títulos",
                total=len(alvos), feed=2)
        inseridos = 0
        for indice, (tipo, registro) in enumerate(alvos, 1):
            if _cancelado():
                break
            titulo_feed = (registro.get("title") or registro.get("name") or registro.get("title_en")
                           if isinstance(registro, dict) else registro)
            _status(con, atual=str(titulo_feed or "Resolvendo ID do VixSrc"),
                    processados=indice)
            try:
                tmdb_id = _id_tmdb(con, registro, tipo)
                if tmdb_id is None:
                    continue
                detalhe = _tmdb(f"{'movie' if tipo == 'f' else 'tv'}/{tmdb_id}",
                                cache_con=con, append_to_response="credits")
            except (requests.RequestException, KeyError, ValueError, TypeError):
                continue
            if detalhe.get("original_language") != IDIOMA:
                continue
            destaque = 1 if float((registro.get("popularity") or 0)
                                  if isinstance(registro, dict) else 0) > 80 else 0
            item_id = _upsert(con, tipo, detalhe, destaque)
            if item_id:
                inseridos += 1
                if tipo == "s":
                    _episodios(con, item_id, tmdb_id,
                               min(int(detalhe.get("number_of_seasons") or 1), temporadas_max), pausa)
            time.sleep(pausa)

        if so_capas:
            _status(con, fase="Capas", feed=2)
            query = ("SELECT id,tmdb_id,tipo FROM items "
                     "WHERE instr(idioma,'en')>0 AND (poster IS NULL OR poster='') "
                     "AND tmdb_id IS NOT NULL")
            if limite:
                query += " LIMIT ?"
                capas = con.execute(query, (limite,))
            else:
                capas = con.execute(query)
            for linha in capas:
                try:
                    d = _tmdb(f"{'movie' if linha['tipo'] == 'f' else 'tv'}/{linha['tmdb_id']}", cache_con=con)
                    _capa(con, int(linha["id"]), d.get("poster_path"))
                except requests.RequestException:
                    continue
                time.sleep(pausa)

        _status(con, status="concluido" if not _cancelado() else "interrompido",
                fase="Concluído" if not _cancelado() else "Interrompido",
                atual=f"{inseridos} títulos processados",
                finalizado=datetime.now().isoformat(),
                **({"ultima_concluida": datetime.now().isoformat()} if not _cancelado() else {}))
        return {"processados": inseridos, "cancelado": _cancelado()}
    except Exception as exc:
        _status(con, status="erro", fase="Falhou", erro=str(exc)[:300],
                finalizado=datetime.now().isoformat())
        raise
    finally:
        con.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="sincroniza catálogo EN")
    ap.add_argument("--limite", type=int, default=None)
    ap.add_argument("--temporadas", type=int, default=20)
    ap.add_argument("--pausa", type=float, default=PAUSA)
    ap.add_argument("--somente-capas", action="store_true")
    main(ap.parse_args())

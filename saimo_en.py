#!/usr/bin/env python3
"""Resolvedores EN para o saimo: vixsrc, vidsrc, vidlink e captura HLS via Playwright.

Devolve candidatos {"url","headers","quality","provider","subs"}. Candidatos de
captura saem com provider "ytdlp" para o worker usar baixar_ytdlp deste módulo.

O vixsrc abre a página do episódio, lê o masterPlaylist do iframe e devolve
vídeo + áudio separados; o download muxa os dois com ffmpeg.
"""
from __future__ import annotations

import argparse
import errno
import json
import os
import re
import select
import subprocess
import sys
import threading
import time
import zipfile
from collections import OrderedDict
from io import BytesIO
from pathlib import Path
from typing import Callable, Iterable
from urllib.parse import quote, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
import saimo_core as core

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
TIMEOUT = (5, 25)
MAX_H = int(os.getenv("SAIMO_EN_MAX_H", "1080"))
YTDLP = os.getenv("SAIMO_YTDLP", "yt-dlp")
MAX_PROVIDERS = max(1, min(3, int(os.getenv("SAIMO_EN_PROVIDERS", "3"))))
MAX_CANDIDATOS = 8
OS_API_URL = "https://api.opensubtitles.com/api/v1"
OS_API_KEY = (os.getenv("SAIMO_OPENSUBTITLES_API_KEY") or
              os.getenv("OPENSUBTITLES_API_KEY", "")).strip()
OS_UA = "Saimo Downloader v1.0"

INTERVALO_CAPTURA = float(os.getenv("SAIMO_EN_INTERVALO", "8"))
ESPERA_DOWNLOAD = float(os.getenv("SAIMO_EN_ESPERA", "10"))
TENTATIVAS_429 = max(1, min(5, int(os.getenv("SAIMO_EN_429_RETRIES", "3"))))
TENTATIVAS_DOWNLOAD = max(1, min(4, int(os.getenv("SAIMO_EN_DL_RETRIES", "2"))))
ESTADO_PW = Path(os.getenv("SAIMO_EN_STATE", "./data/pw_state.json")).expanduser()
PROXY_PW = os.getenv("SAIMO_EN_PROXY", "").strip()

RE_HOTLINK = (403, 427, 428, 429)
RE_MIDIA = re.compile(r'https?://[^\s"\'<>\\]+?\.(?:m3u8|mp4)[^\s"\'<>\\]*')
RE_ROTA_MIDIA = re.compile(r"\.(?:mp4|m3u8)(?:\?|$)")
RE_SHARD = re.compile(r"^(bcdn)(\d+)\.(.+)$")
RE_VEGA = re.compile(r'(?:https?:)?//[^\s"\'<>\\]*vixcloud[^\s"\'<>\\]*')
RE_ATRIB = re.compile(r"""(?:src|url|file|playlist)\s*[:=]\s*['"]([^'"]+)['"]""")
IGNORAR_HEADERS = {"host", "content-length", "range", "connection", "accept-encoding",
                   "if-none-match", "if-modified-since", "if-range", "te"}
IGNORAR_EXT = (".js", ".css", ".png", ".jpg", ".jpeg", ".svg", ".ico", ".woff", ".woff2")
PROVEDORES_BAIXADOR = ("vidlink", "capture", "vidsrc", "vixsrc")

_BASE_OK: str | None = None


class ResolveError(Exception):
    def __init__(self, code: str, detalhe: str = ""):
        super().__init__(f"{code}: {detalhe}"[:300])
        self.code = code


# ------------------------------------------------------------------ proxy

def _bases_proxy() -> list[str]:
    vistos: list[str] = []
    for base in (_BASE_OK, os.getenv("SAIMO_EN_PROXY_BASE", ""), getattr(core, "PROXY", ""),
                 "https://saimo-tv.com.br", "https://saimo-tv.pages.dev"):
        base = (base or "").rstrip("/")
        if base and base not in vistos:
            vistos.append(base)
    return vistos


def _proxificar(url: str, referer: str | None = None) -> list[str]:
    alvos = []
    for base in _bases_proxy():
        alvo = f"{base}/api/proxy?url={quote(url, safe='')}"
        if referer:
            alvo += f"&referer={quote(referer, safe='')}"
        alvos.append(alvo)
    return alvos


def _marcar_base(alvo: str) -> None:
    global _BASE_OK
    partes = urlparse(alvo)
    if partes.scheme and partes.netloc:
        _BASE_OK = f"{partes.scheme}://{partes.netloc}"


def _ja_proxied(url: str) -> bool:
    return any(url.startswith(base) for base in _bases_proxy())


# ------------------------------------------------------------------ utilidades

def _get(url: str, referer: str | None = None, **kw) -> requests.Response:
    headers = {"User-Agent": UA, "Accept": "*/*"}
    headers.update(kw.pop("headers", {}) or {})
    tentativas = max(1, int(kw.pop("attempts", 2)))
    if referer:
        headers["Referer"] = referer
    last = None
    for tentativa in range(tentativas):
        try:
            r = _session().get(url, headers=headers, timeout=TIMEOUT, **kw)
            if r.status_code < 500:
                return r
            last = ResolveError("http_5xx", str(r.status_code))
        except requests.RequestException as exc:
            last = ResolveError("rede", type(exc).__name__)
        if tentativa + 1 < tentativas:
            time.sleep(min(5.0, 0.6 * (2 ** tentativa)))
    raise last or ResolveError("rede")


def _norm(url: str, headers: dict | None = None, quality: int | None = None,
          provider: str = "") -> dict:
    if url.startswith("//"):
        url = "https:" + url
    return {"url": url, "headers": headers or {}, "quality": quality or 0,
            "provider": provider, "subs": []}


def _m3u8s(texto: str) -> list[str]:
    achados = re.findall(r'https?://[^\s"\'\\<>]+?\.m3u8[^\s"\'\\<>]*', texto)
    return list(dict.fromkeys(a.replace("\\/", "/") for a in achados))


def _midias_html(texto: str) -> list[str]:
    return list(dict.fromkeys(a.replace("\\/", "/") for a in RE_MIDIA.findall(texto or "")))


def _playlists(texto: str, base: str) -> list[str]:
    achados = _midias_html(texto)
    achados += [a.replace("\\/", "/") for a in RE_VEGA.findall(texto or "")]
    achados += [a.replace("\\/", "/") for a in RE_ATRIB.findall(texto or "")
                if "playlist" in a or ".m3u8" in a or "vixcloud" in a]
    saida = []
    for achado in achados:
        url = urljoin(base, achado)
        if urlparse(url).path.lower().endswith(IGNORAR_EXT):
            continue
        if url not in saida:
            saida.append(url)
    saida.sort(key=lambda u: "/playlist/" not in u)
    return saida


def _com_token(url: str, query: str) -> str:
    if query and not urlparse(url).query:
        url = f"{url}?{query}"
    if "cf=" not in url:
        url += "&cf=1" if "?" in url else "?cf=1"
    return url


def _varrer_midias(obj, achados: list | None = None) -> list[str]:
    achados = achados if achados is not None else []
    if isinstance(obj, dict):
        for valor in obj.values():
            _varrer_midias(valor, achados)
    elif isinstance(obj, list):
        for valor in obj:
            _varrer_midias(valor, achados)
    elif isinstance(obj, str):
        achados.extend(_midias_html(obj))
    return list(dict.fromkeys(achados))


def _fluxo(dados: dict) -> dict:
    atual = dados
    for chave in ("stream", "data", "result"):
        if isinstance(atual.get(chave), dict):
            return atual[chave]
    return atual


def _variantes_cdn(url: str) -> list[str]:
    partes = urlparse(url)
    encontrado = RE_SHARD.match(partes.hostname or "")
    if not encontrado:
        return [url]
    saida = [url]
    for numero in range(1, 5):
        if str(numero) != encontrado.group(2):
            saida.append(partes._replace(
                netloc=f"{encontrado.group(1)}{numero}.{encontrado.group(3)}").geturl())
    return saida


def _expandir(cand: dict) -> list[dict]:
    return [cand] + [_norm(v, dict(cand["headers"]), cand.get("quality"), cand.get("provider", ""))
                     for v in _variantes_cdn(cand["url"])[1:]]


# ------------------------------------------------------------------ hosts

EMBEDS: dict[str, Callable[[str, int, int, int], str]] = {
    "vidsrc": lambda k, t, s, e: (f"https://vidsrc.sh/embed/tv?tmdb={t}&season={s}&episode={e}"
                                  if k == "tv" else f"https://vidsrc.sh/embed/movie?tmdb={t}"),
    "vidlink": lambda k, t, s, e: (f"https://vidlink.pro/tv/{t}/{s}/{e}"
                                   if k == "tv" else f"https://vidlink.pro/movie/{t}"),
    "embed_su": lambda k, t, s, e: (f"https://embed.su/embed/tv/{t}/{s}/{e}"
                                    if k == "tv" else f"https://embed.su/embed/movie/{t}"),
    "moviesapi": lambda k, t, s, e: (f"https://moviesapi.club/tv/{t}-{s}-{e}"
                                     if k == "tv" else f"https://moviesapi.club/movie/{t}"),
}
ORIGENS = {"vidsrc": "https://vidsrc.sh", "vidlink": "https://vidlink.pro",
           "embed_su": "https://embed.su", "moviesapi": "https://moviesapi.club"}

_tls = threading.local()
_lock_captura = threading.Lock()
_ultimo_captura = 0.0
_cache_info: OrderedDict[tuple, tuple[float, bool | None]] = OrderedDict()
_cache_info_lock = threading.Lock()
_CACHE_INFO_LIMIT = 2048


def _vaga_captura() -> None:
    global _ultimo_captura
    with _lock_captura:
        espera = INTERVALO_CAPTURA - (time.monotonic() - _ultimo_captura)
        if espera > 0:
            time.sleep(espera)
        _ultimo_captura = time.monotonic()


def _reset_browser() -> None:
    navegador = getattr(_tls, "browser", None)
    try:
        if navegador is not None:
            navegador.close()
    except Exception:
        pass
    _tls.browser = None


def _session() -> requests.Session:
    value = getattr(_tls, "session", None)
    if value is None:
        value = requests.Session()
        value.headers.update({"User-Agent": UA, "Accept": "*/*"})
        value.mount("http://", HTTPAdapter(pool_connections=4, pool_maxsize=4, pool_block=True))
        value.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=4, pool_block=True))
        _tls.session = value
    return value


def close_thread_resources() -> None:
    _reset_browser()
    playwright = getattr(_tls, "playwright", None)
    try:
        if playwright is not None:
            playwright.stop()
    except Exception:
        pass
    _tls.playwright = None
    value = getattr(_tls, "session", None)
    if value is not None:
        try:
            value.close()
        except Exception:
            pass
        _tls.session = None


def _obter_browser():
    navegador = getattr(_tls, "browser", None)
    if navegador is not None:
        try:
            if navegador.is_connected():
                return navegador
        except Exception:
            _reset_browser()
    try:
        from playwright.sync_api import sync_playwright
    except ImportError as exc:
        raise ResolveError("capture_browser", "playwright_ausente") from exc
    playwright = getattr(_tls, "playwright", None) or sync_playwright().start()
    _tls.playwright = playwright
    opcoes = {"headless": True, "args": ["--no-sandbox", "--mute-audio",
                                         "--disable-dev-shm-usage", "--disable-gpu",
                                         "--no-first-run"]}
    if PROXY_PW:
        opcoes["proxy"] = {"server": PROXY_PW}
    _tls.browser = playwright.chromium.launch(**opcoes)
    return _tls.browser


def _abrir_contexto(navegador):
    estado = str(ESTADO_PW) if ESTADO_PW.is_file() else None
    return navegador.new_context(user_agent=UA, viewport={"width": 1280, "height": 720},
                                 locale="en-US", storage_state=estado)


def _abrir(pagina, url: str):
    for tentativa in range(1, TENTATIVAS_429 + 1):
        try:
            resposta = pagina.goto(url, wait_until="domcontentloaded", timeout=30000)
        except Exception as exc:
            texto = str(exc)
            if any(str(codigo) in texto for codigo in RE_HOTLINK):
                if tentativa >= TENTATIVAS_429:
                    raise ResolveError("capture_http_429")
                time.sleep(min(24, 6 * (2 ** (tentativa - 1))))
                continue
            if "imeout" in texto:
                raise ResolveError("capture_timeout")
            raise ResolveError("capture_navegacao", texto[:80])
        if resposta is not None and resposta.status in RE_HOTLINK:
            if tentativa >= TENTATIVAS_429:
                raise ResolveError("capture_http_429")
            time.sleep(min(24, 6 * (2 ** (tentativa - 1))))
            continue
        return resposta
    raise ResolveError("capture_http_429")


def _info_ok(kind: str, tmdb: int, temporada: int = 0, episodio: int = 0) -> bool | None:
    chave = (kind, int(tmdb), int(temporada), int(episodio))
    agora = time.monotonic()
    with _cache_info_lock:
        guardado = _cache_info.get(chave)
        if guardado and agora - guardado[0] < 3600:
            _cache_info.move_to_end(chave)
            return guardado[1]
        if guardado:
            _cache_info.pop(chave, None)
    rota = (f"https://vidsrc.sh/info/tv/{tmdb}/{temporada}/{episodio}.json"
            if kind == "tv" else f"https://vidsrc.sh/info/movie/{tmdb}.json")
    resultado: bool | None = None
    try:
        r = _session().get(rota, headers={"User-Agent": UA}, timeout=TIMEOUT)
        if r.status_code == 200:
            resultado = True
        elif r.status_code == 404:
            resultado = False
    except requests.RequestException:
        resultado = None
    with _cache_info_lock:
        _cache_info[chave] = (agora, resultado)
        _cache_info.move_to_end(chave)
        while len(_cache_info) > _CACHE_INFO_LIMIT:
            _cache_info.popitem(last=False)
    return resultado


SELETORES = ("[class*=welcome] button", "[class*=consent] button", "[data-center-toggle]",
             ".pl-center-btn", "[data-play]", "button[class*=play]", "button[class*=Play]",
             "[class*=play-btn]", ".vjs-big-play-button")


def _clicar_play(pagina) -> bool:
    for quadro in pagina.frames:
        for seletor in SELETORES:
            try:
                quadro.click(seletor, timeout=350)
                return True
            except Exception:
                continue
        try:
            quadro.evaluate("document.querySelector('video')?.play()")
        except Exception:
            pass
    try:
        tamanho = pagina.viewport_size or {"width": 1280, "height": 720}
        pagina.mouse.click(tamanho["width"] // 2, tamanho["height"] // 2)
    except Exception:
        pass
    return False


def _colher_video(pagina, capturados: list) -> None:
    for quadro in pagina.frames:
        try:
            achados = quadro.evaluate(
                "Array.from(document.querySelectorAll('video,source'))"
                ".map(e => e.currentSrc || e.src || '')")
        except Exception:
            continue
        for url in achados or []:
            if isinstance(url, str) and url.startswith("http") and \
                    (".m3u8" in url.lower() or ".mp4" in url.lower()) and \
                    not any(url == par[0] for par in capturados):
                capturados.append((url, {"Referer": pagina.url or "", "Accept": "*/*",
                                         "User-Agent": UA, "Sec-Fetch-Dest": "video",
                                         "Sec-Fetch-Mode": "no-cors",
                                         "Sec-Fetch-Site": "cross-site"}))


def _desafio(pagina) -> bool:
    try:
        titulo = (pagina.title() or "").lower()
        if "just a moment" in titulo or "atenc" in titulo:
            return True
        corpo = pagina.evaluate(
            "document.body ? document.body.innerText.slice(0,300).toLowerCase() : ''") or ""
    except Exception:
        return False
    return "429" in corpo or "too many requests" in corpo or "verifying" in corpo


def _cookies_para(ctx, url: str) -> str:
    host = (urlparse(url).hostname or "").lower()
    jar = []
    try:
        for cookie in ctx.cookies():
            dominio = str(cookie.get("domain") or "").lstrip(".").lower()
            if host and dominio and (host == dominio or host.endswith("." + dominio)):
                jar.append(f"{cookie['name']}={cookie['value']}")
    except Exception:
        return ""
    return "; ".join(jar)


def _validar(cand: dict) -> bool:
    headers = dict(cand.get("headers") or {})
    headers["Range"] = "bytes=0-0"
    try:
        resposta = _session().get(cand["url"], headers=headers, stream=True,
                                timeout=TIMEOUT, allow_redirects=True)
    except requests.RequestException:
        return False
    try:
        if resposta.status_code not in (200, 206):
            return False
        next(resposta.iter_content(1), None)
        return True
    except (requests.RequestException, StopIteration):
        return False
    finally:
        resposta.close()


def _cabecalho_midia(referer: str, origem: str = "https://vidlink.pro") -> dict:
    return {"Referer": referer, "Origin": origem, "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9", "User-Agent": UA,
            "Sec-Fetch-Dest": "video", "Sec-Fetch-Mode": "no-cors",
            "Sec-Fetch-Site": "cross-site"}


# ------------------------------------------------------------------ vixsrc

def _vixsrc_rota(kind: str, tmdb: int, temporada: int, episodio: int) -> str:
    return (f"https://vixsrc.to/api/tv/{tmdb}/{temporada}/{episodio}" if kind == "tv"
            else f"https://vixsrc.to/api/movie/{tmdb}")


def _pagina_do_episodio(kind: str, tmdb: int, temporada: int, episodio: int) -> str:
    if kind == "tv":
        return f"https://vixsrc.to/tv/{tmdb}/{temporada}/{episodio}?lang=en"
    return f"https://vixsrc.to/movie/{tmdb}?lang=en"


def _fetch_texto(quadro, url: str) -> tuple[int, str]:
    """Busca dentro do frame, herdando o cookie de clearance do contexto."""
    try:
        dados = quadro.evaluate(
            "async (u) => { try { const r = await fetch(u, {credentials: 'include'});"
            " const t = await r.text(); return {s: r.status, t: t}; }"
            " catch (e) { return {s: 0, t: ''}; } }", url)
    except Exception:
        return 0, ""
    if not isinstance(dados, dict):
        return 0, ""
    return int(dados.get("s") or 0), str(dados.get("t") or "")


def _resolver_playlist(pagina_url: str, control) -> dict | None:
    """Abre a página, espera o iframe do embed e devolve vídeo + áudio separados.

    O token do playlist só existe em window.masterPlaylist dentro do iframe, e a
    rota exige o cookie do Cloudflare. O parâmetro que funciona é cf=1; h=1
    devolve 403 text/html.
    """
    _vaga_captura()
    ctx = _abrir_contexto(_obter_browser())
    try:
        pagina = ctx.new_page()
        _abrir(pagina, pagina_url)
        quadro = None
        master = None
        for _ in range(20):
            control.checkpoint()
            for candidato in pagina.frames:
                if "/embed/" not in (candidato.url or ""):
                    continue
                try:
                    achado = candidato.evaluate("() => window.masterPlaylist || null")
                except Exception:
                    achado = None
                if isinstance(achado, dict) and achado.get("url"):
                    quadro, master = candidato, achado
                    break
            if quadro is not None:
                break
            pagina.wait_for_timeout(500)
        if quadro is None or master is None:
            return None

        consulta = "&".join(f"{k}={quote(str(v))}"
                            for k, v in (master.get("params") or {}).items() if v)
        consulta = f"{consulta}&cf=1" if consulta else "cf=1"
        status, corpo = _fetch_texto(quadro, f"{master['url']}?{consulta}")
        if status != 200 or "#EXTM3U" not in corpo:
            return None

        videos: list[tuple[int, str]] = []
        audios: dict[str, str] = {}
        linhas = corpo.splitlines()
        for indice, linha in enumerate(linhas):
            if linha.startswith("#EXT-X-STREAM-INF") and indice + 1 < len(linhas):
                resolucao = re.search(r"RESOLUTION=\d+x(\d+)", linha)
                videos.append((int(resolucao.group(1)) if resolucao else 0,
                               linhas[indice + 1].strip()))
            elif linha.startswith("#EXT-X-MEDIA:"):
                tipo = re.search(r"TYPE=([A-Z]+)", linha)
                idioma = re.search(r'LANGUAGE="([^"]+)"', linha)
                uri = re.search(r'URI="([^"]+)"', linha)
                if tipo and idioma and uri and tipo.group(1) == "AUDIO":
                    audios.setdefault(idioma.group(1).lower(), uri.group(1))

        videos = [par for par in videos if par[1].startswith("http")]
        if not videos:
            return None
        viaveis = [par for par in videos if 0 < par[0] <= MAX_H] or videos
        altura, video_url = max(viaveis, key=lambda par: par[0])

        audio_url = (audios.get("eng") or audios.get("en") or audios.get("ita")
                     or next(iter(audios.values()), None))
        cab = _cabecalho_midia("https://vixsrc.to/", "https://vixsrc.to")
        cookie = _cookies_para(ctx, str(master["url"]))
        if cookie:
            cab["Cookie"] = cookie

        resultado = {"url": video_url, "headers": cab, "quality": altura or 0,
                     "provider": "ytdlp", "subs": [], "hls": True, "sem_proxy": True}
        if audio_url:
            resultado["audio_url"] = audio_url
            resultado["audio_headers"] = dict(cab)
        return resultado
    finally:
        try:
            ESTADO_PW.parent.mkdir(parents=True, exist_ok=True)
            ctx.storage_state(path=str(ESTADO_PW))
        except Exception:
            pass
        try:
            ctx.close()
        except Exception:
            pass


def _vixsrc(src: dict, control, offset: int = 0) -> list[dict]:
    kind, tmdb = src["kind"], int(src["tmdb"])
    temporada = int(src.get("season") or 1)
    episodio = int(src.get("episode") or 1)
    control.checkpoint()
    resposta = _get(_vixsrc_rota(kind, tmdb, temporada, episodio), "https://vixsrc.to/")
    if resposta.status_code != 200:
        raise ResolveError("vixsrc_api", str(resposta.status_code))
    try:
        dados = resposta.json()
    except ValueError as exc:
        raise ResolveError("vixsrc_json") from exc
    if not isinstance(dados, dict):
        raise ResolveError("vixsrc_json")
    bruto = dados.get("src") or dados.get("url") or dados.get("playlist")
    if not bruto:
        achados = _varrer_midias(dados)
        bruto = achados[0] if achados else None
    if not bruto:
        raise ResolveError("vixsrc_sem_fonte", str(list(dados)[:6]))

    embed = urljoin("https://vixsrc.to/", str(bruto))
    token = urlparse(embed).query

    # Prefer the inexpensive HTTP path when the embed exposes its playlists
    # directly. Opening a browser first can spend tens of seconds waiting for
    # the iframe and playback requests before trying this same endpoint.
    control.checkpoint()
    try:
        pagina = _get(embed, "https://vixsrc.to/", timeout=(3, 5), attempts=1)
    except ResolveError:
        pagina = None
    if pagina is not None and pagina.status_code == 200:
        alternativas = [_com_token(url, token) for url in _playlists(pagina.text, embed)]
        if alternativas:
            cab = _cabecalho_midia(embed, "https://vixsrc.to")
            return [_norm(url, dict(cab), 1080, "vixsrc") for url in alternativas[:3]]

    control.checkpoint()
    try:
        achado = _resolver_playlist(_pagina_do_episodio(kind, tmdb, temporada, episodio), control)
    except ResolveError as exc:
        if exc.code in ("capture_browser", "capture_http_429", "capture_timeout"):
            achado = None
        else:
            raise
    if achado:
        return [achado]

    if pagina is None or pagina.status_code != 200:
        raise ResolveError("vixsrc_embed", str(getattr(pagina, "status_code", 0)))
    alternativas = [_com_token(url, token) for url in _playlists(pagina.text, embed)]
    if not alternativas:
        raise ResolveError("vixsrc_sem_playlist")
    cab = _cabecalho_midia(embed, "https://vixsrc.to")
    return [_norm(url, dict(cab), 1080, "vixsrc") for url in alternativas[:3]]


# ------------------------------------------------------------------ vidlink

def _vidlink_urls(kind: str, tmdb: int, temporada: int, episodio: int) -> list[str]:
    base = (f"https://vidlink.pro/api/b/tv/{tmdb}/{temporada}/{episodio}" if kind == "tv"
            else f"https://vidlink.pro/api/b/movie/{tmdb}")
    return [base, base + "?multiLang=0"]


def _legendas_de(fluxo: dict, base: str) -> list[dict]:
    saida = []
    for legenda in fluxo.get("captions") or []:
        if isinstance(legenda, dict):
            uri = legenda.get("file") or legenda.get("url")
            if uri:
                saida.append({"lang": str(legenda.get("language") or "?"),
                              "url": urljoin(base, str(uri))})
    return saida


def _vidlink_api(src: dict, control, offset: int = 0) -> list[dict]:
    kind, tmdb = src["kind"], int(src["tmdb"])
    temporada = int(src.get("season") or 1)
    episodio = int(src.get("episode") or 1)
    cab = {"User-Agent": UA, "Accept": "application/json, text/plain, */*",
           "Referer": "https://vidlink.pro/", "Origin": "https://vidlink.pro"}
    ultimo = "vidlink_api"
    for url in _vidlink_urls(kind, tmdb, temporada, episodio):
        control.checkpoint()
        try:
            r = _session().get(url, headers=cab, timeout=TIMEOUT)
        except requests.RequestException as exc:
            ultimo = type(exc).__name__
            continue
        if r.status_code != 200:
            ultimo = f"http_{r.status_code}"
            continue
        try:
            dados = r.json()
        except ValueError:
            dados = None
        if isinstance(dados, dict) and dados:
            fluxo = _fluxo(dados)
            playlist = fluxo.get("playlist") or fluxo.get("source") or fluxo.get("url")
            if not playlist:
                raise ResolveError("vidlink_sem_fonte", str(list(fluxo)[:6]))
            referer = (f"https://vidlink.pro/{'tv' if kind == 'tv' else 'movie'}/{tmdb}"
                       + (f"/{temporada}/{episodio}" if kind == "tv" else ""))
            cand = _norm(str(playlist), _cabecalho_midia(referer), 1080, "vidlink")
            cand["subs"] = _legendas_de(fluxo, str(playlist))
            return _expandir(cand)
        ultimo = "vazio"
    raise ResolveError("vidlink_api", ultimo)


def _vidlink_pela_pagina(src: dict, control) -> list[dict]:
    kind, tmdb = src["kind"], int(src["tmdb"])
    temporada = int(src.get("season") or 1)
    episodio = int(src.get("episode") or 1)
    pagina_url = (f"https://vidlink.pro/tv/{tmdb}/{temporada}/{episodio}" if kind == "tv"
                  else f"https://vidlink.pro/movie/{tmdb}")
    api = (f"/api/b/tv/{tmdb}/{temporada}/{episodio}" if kind == "tv"
           else f"/api/b/movie/{tmdb}")

    _vaga_captura()
    ctx = _abrir_contexto(_obter_browser())
    try:
        pagina = ctx.new_page()
        pagina.route(re.compile(r"(googletagmanager|histats|doubleclick|analytics)"),
                     lambda rota: rota.abort())
        pagina.route(RE_ROTA_MIDIA, lambda rota: rota.abort())
        _abrir(pagina, pagina_url)
        pagina.wait_for_timeout(2500)
        dados = None
        try:
            dados = pagina.evaluate(
                "async (u) => { try { const r = await fetch(u, {"
                "headers: {accept: 'application/json'}, credentials: 'include'});"
                " if (!r.ok) return null; const t = await r.text();"
                " return t ? JSON.parse(t) : null; } catch (e) { return null; } }", api)
        except Exception:
            dados = None
        fluxo = _fluxo(dados) if isinstance(dados, dict) and dados else {}
        playlist = fluxo.get("playlist") or fluxo.get("source") or fluxo.get("url")
        if playlist:
            cab = _cabecalho_midia(pagina_url)
            cookie = _cookies_para(ctx, str(playlist))
            if cookie:
                cab["Cookie"] = cookie
            cand = _norm(str(playlist), cab, 1080, "vidlink")
            cand["subs"] = _legendas_de(fluxo, str(playlist))
            return _expandir(cand)
        urls = _midias_html(pagina.content() or "")
        if not urls:
            raise ResolveError("vidlink_pagina_vazia")
        return _expandir(_norm(urls[0], _cabecalho_midia(pagina_url), 1080, "vidlink"))
    finally:
        try:
            ctx.close()
        except Exception:
            pass


def _vidlink(src: dict, control, offset: int = 0) -> list[dict]:
    erros = []
    for nome, funcao in (("api", _vidlink_api), ("pagina", _vidlink_pela_pagina)):
        try:
            return funcao(src, control)
        except ResolveError as exc:
            erros.append(f"{nome}:{exc.code}")
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            erros.append(f"{nome}:{type(exc).__name__}")
    raise ResolveError("vidlink", ",".join(erros))


# ------------------------------------------------------------------ captura

def _captura_host(embed: str, origem: str, control) -> list[dict]:
    capturados: list[tuple[str, dict]] = []

    def guardar(url: str, headers: dict) -> None:
        if not any(url == par[0] for par in capturados):
            capturados.append((url, headers))

    def ao_pedir(requisicao) -> None:
        url = requisicao.url
        if ".m3u8" not in url.lower() and ".mp4" not in url.lower():
            return
        headers = {c.title(): v for c, v in requisicao.headers.items()
                   if c.lower() not in IGNORAR_HEADERS}
        headers.setdefault("Referer", origem + "/")
        headers.setdefault("Origin", origem)
        headers.setdefault("Accept", "*/*")
        headers.setdefault("Sec-Fetch-Dest", "video")
        headers.setdefault("Sec-Fetch-Mode", "no-cors")
        headers.setdefault("Sec-Fetch-Site", "cross-site")
        guardar(url, headers)

    _vaga_captura()
    ctx = _abrir_contexto(_obter_browser())
    try:
        ctx.add_init_script(
            "Object.defineProperty(navigator,'webdriver',{get:()=>undefined})")
        pagina = ctx.new_page()
        pagina.route(re.compile(r"(googletagmanager|histats|doubleclick|analytics)"),
                     lambda rota: rota.abort())
        pagina.route(RE_ROTA_MIDIA, lambda rota: (ao_pedir(rota.request), rota.abort()))
        pagina.on("request", ao_pedir)
        try:
            _abrir(pagina, origem + "/")
            pagina.wait_for_timeout(900)
        except ResolveError:
            pass
        _abrir(pagina, embed)
        pagina.wait_for_timeout(1200)
        for _ in range(10):
            if capturados or not _desafio(pagina):
                break
            pagina.wait_for_timeout(1200)
        cab_pagina = {"Referer": embed, "Accept": "*/*", "User-Agent": UA,
                      "Sec-Fetch-Dest": "video", "Sec-Fetch-Mode": "no-cors",
                      "Sec-Fetch-Site": "cross-site"}
        for url in _midias_html(pagina.content() or ""):
            guardar(url, dict(cab_pagina))
        for _ in range(36):
            control.checkpoint()
            if capturados:
                break
            _clicar_play(pagina)
            _colher_video(pagina, capturados)
            pagina.wait_for_timeout(700)
        _colher_video(pagina, capturados)
        if not capturados:
            raise ResolveError("capture_sem_m3u8")
        ordenados = sorted(capturados, key=lambda par: (".m3u8" not in par[0].lower(),
                                                        ".mp4" not in par[0].lower()))
        escolhido: dict | None = None
        for master, headers in ordenados[:4]:
            cookie = _cookies_para(ctx, master)
            if cookie:
                headers["Cookie"] = cookie
            cand = _norm(master, headers, None, "capture")
            if _validar(cand):
                escolhido = cand
                break
            escolhido = escolhido or cand
        if escolhido is None:
            raise ResolveError("capture_invalido")
        try:
            manifest = _get(escolhido["url"], headers=escolhido["headers"]).text
            for linha in manifest.splitlines():
                if "TYPE=SUBTITLES" in linha:
                    nome = re.search(r'NAME="([^"]*)"', linha)
                    uri = re.search(r'URI="([^"]+)"', linha)
                    if uri:
                        escolhido["subs"].append(
                            {"lang": nome.group(1) if nome else "?",
                             "url": urljoin(escolhido["url"], uri.group(1))})
        except (ResolveError, requests.RequestException):
            pass
        return _expandir(escolhido)
    except ResolveError:
        raise
    except Exception as exc:
        _reset_browser()
        raise ResolveError("capture_navegacao", type(exc).__name__)
    finally:
        try:
            ESTADO_PW.parent.mkdir(parents=True, exist_ok=True)
            ctx.storage_state(path=str(ESTADO_PW))
        except Exception:
            pass
        try:
            ctx.close()
        except Exception:
            pass


# ------------------------------------------------------------------ resolvedores

def _ytdlp(src: dict, control, offset: int = 0) -> list[dict]:
    url = str(src["url"])
    altura = max(144, min(int(src.get("max_h") or MAX_H), MAX_H))
    control.checkpoint()
    try:
        proc = subprocess.run(
            [YTDLP, "-J", "--no-warnings", "--no-playlist", "--socket-timeout", "20",
             "-f", f"b[height<={altura}]/bv*[height<={altura}]+ba", url],
            capture_output=True, text=True, timeout=120)
    except (subprocess.TimeoutExpired, FileNotFoundError) as exc:
        raise ResolveError("ytdlp_execucao", type(exc).__name__) from exc
    if proc.returncode:
        raise ResolveError("ytdlp_vazio", proc.stderr[-200:])
    try:
        dados = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise ResolveError("ytdlp_json") from exc
    limite = int(src.get("max_h") or MAX_H)
    if dados.get("url") and int(dados.get("height") or 0) <= limite:
        return [_norm(dados["url"], dados.get("http_headers"), dados.get("height"), "ytdlp")]
    pedacos = dados.get("requested_formats") or []
    if len(pedacos) == 2:
        video = next((f for f in pedacos if f.get("vcodec") != "none"), None)
        audio = next((f for f in pedacos if f.get("acodec") != "none"), None)
        if video and audio and int(video.get("height") or 0) <= limite:
            cand = _norm(video["url"], video.get("http_headers"), video.get("height"), "ytdlp")
            cand["audio_url"] = audio["url"]
            cand["audio_headers"] = audio.get("http_headers", {})
            cand["duration"] = dados.get("duration")
            return [cand]
    formatos = [f for f in dados.get("formats") or []
                if f.get("url") and f.get("vcodec") != "none"
                and (f.get("height") or 0) <= limite]
    if not formatos:
        raise ResolveError("ytdlp_vazio")
    melhor = max(formatos, key=lambda f: f.get("height") or 0)
    return [_norm(melhor["url"], melhor.get("http_headers"), melhor.get("height"), "ytdlp")]


def _vidsrc(src: dict, control, offset: int = 0) -> list[dict]:
    kind, tmdb = src["kind"], int(src["tmdb"])
    temporada = int(src.get("season") or 0)
    episodio = int(src.get("episode") or 0)
    embed = EMBEDS["vidsrc"](kind, tmdb, temporada, episodio)
    cab = {"Referer": embed, "Origin": "https://vidsrc.sh", "Accept": "*/*", "User-Agent": UA}
    try:
        pagina = _get(embed)
    except ResolveError:
        pagina = None
    if pagina is not None and pagina.status_code == 200:
        achado = re.search(r'data-id="([^"]+)"', pagina.text)
        if achado:
            control.checkpoint()
            rota = "movie" if kind == "movie" else "episode"
            try:
                lista = _get(f"https://vidsrc.sh/ajax/embed/{rota}/{achado.group(1)}/sources").json()
            except (ResolveError, ValueError):
                lista = {}
            urls = _varrer_midias(lista)
            if urls:
                return [_norm(u, dict(cab), None, "vidsrc") for u in urls[:3]]
        for url in _midias_html(pagina.text):
            cand = _norm(url, dict(cab), None, "vidsrc")
            if _validar(cand):
                return [cand]
        if _info_ok(kind, tmdb, temporada, episodio) is False:
            raise ResolveError("sem_disponibilidade")
    return _capture(src, control, offset)


def _capture(src: dict, control, offset: int = 0) -> list[dict]:
    kind, tmdb = src["kind"], int(src["tmdb"])
    temporada = int(src.get("season") or 0)
    episodio = int(src.get("episode") or 0)
    erros: list[str] = []

    for nome, funcao in (("vixsrc", _vixsrc), ("vidlink", _vidlink)):
        try:
            return funcao(src, control, offset)
        except ResolveError as exc:
            erros.append(f"{nome}:{exc.code}")
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            erros.append(f"{nome}:{type(exc).__name__}")

    hosts = [h for h in EMBEDS if h != "vidlink"]
    if offset:
        hosts = hosts[offset % len(hosts):] + hosts[:offset % len(hosts)]
    for host in hosts:
        control.checkpoint()
        embed = EMBEDS[host](kind, tmdb, temporada, episodio)
        try:
            return _captura_host(embed, ORIGENS[host], control)
        except ResolveError as exc:
            erros.append(f"{host}:{exc.code}")
        except (RuntimeError, OSError, KeyError) as exc:
            erros.append(f"{host}:{type(exc).__name__}")
    raise ResolveError("capture_sem_m3u8", ",".join(erros[-4:]))


RESOLVEDORES: dict[str, Callable[..., list[dict]]] = {
    "ytdlp": _ytdlp,
    "vidsrc": _vidsrc,
    "capture": _capture,
    "vidlink": _vidlink,
    "vixsrc": _vixsrc,
}


def _preparar_candidatos(cands: list[dict]) -> list[dict]:
    for cand in cands:
        if cand.get("provider") in PROVEDORES_BAIXADOR:
            cand["origem_provider"] = cand.get("provider")
            cand["provider"] = "ytdlp"
    return cands


def resolver_fontes(sources: Iterable[dict], control, provider_offset: int = 0) -> list[dict]:
    saida: list[dict] = []
    descritores = [src for src in sources or [] if isinstance(src, dict)]
    if not descritores:
        raise ResolveError("sem_fontes", "lista de fontes vazia ou inválida")
    if provider_offset:
        inicio = provider_offset % len(descritores)
        descritores = descritores[inicio:] + descritores[:inicio]
    tentadas = 0
    ja_capturou = False
    erros: list[str] = []
    for src in descritores:
        if tentadas >= MAX_PROVIDERS:
            break
        provider = src.get("provider", "")
        if provider in ("vidsrc", "capture"):
            if ja_capturou:
                continue
            ja_capturou = True
        control.checkpoint()
        tentadas += 1
        fn = RESOLVEDORES.get(provider)
        try:
            if fn:
                saida.extend(fn(src, control, provider_offset))
            elif ".m3u8" in str(src.get("url", "")):
                saida.append(_norm(src["url"], src.get("headers")))
            else:
                raise ResolveError("provider_desconhecido", str(provider or "sem provider"))
        except (ResolveError, requests.RequestException, subprocess.SubprocessError,
                OSError, ValueError, KeyError, TypeError) as exc:
            erros.append(f"{provider or 'fonte'}: {str(exc)[:90]}")
            control.checkpoint()
            continue
        except (core.DownloadPaused, core.DownloadCancelled, core.DownloadResolveTimeout):
            raise
        except Exception as exc:
            erros.append(f"{provider or 'fonte'}: {type(exc).__name__}")
            control.checkpoint()
            continue
        control.checkpoint()
        if len(saida) >= MAX_CANDIDATOS:
            break
    if not saida:
        raise ResolveError("sem_fontes", "; ".join(erros[-2:]) or "nenhuma fonte")
    return sorted(_preparar_candidatos(saida),
                  key=lambda c: c.get("quality") or 0, reverse=True)


# ------------------------------------------------------------------ downloader

def _progresso(linha: str) -> tuple[int, int] | None:
    if not linha.startswith("D "):
        return None
    partes = linha.split()
    if len(partes) < 3:
        return None
    try:
        return int(partes[1] or 0), int(partes[2] or 0) or int(partes[3] or 0)
    except (ValueError, IndexError):
        return None


def _headers_download(cand: dict) -> dict:
    headers = cand.get("headers") if isinstance(cand.get("headers"), dict) else {}
    cab = {k: v for k, v in headers.items() if v}
    cab.setdefault("Accept", "*/*")
    cab.setdefault("User-Agent", UA)
    if "Referer" not in cab:
        partes = urlparse(str(cand.get("url", "")))
        cab["Referer"] = f"{partes.scheme}://{partes.netloc}/"
    cab.setdefault("Origin", cab["Referer"].rstrip("/"))
    cab.pop("Accept-Encoding", None)
    return cab


def _espera(cabecalho: str | None, tentativa: int) -> float:
    espera = ESPERA_DOWNLOAD * tentativa
    try:
        if cabecalho:
            espera = max(espera, min(180.0, float(cabecalho)))
    except (TypeError, ValueError):
        pass
    return espera


def _aguardar_com_controle(control, segundos: float) -> None:
    fim = time.monotonic() + max(0.0, segundos)
    while True:
        control.checkpoint()
        restante = fim - time.monotonic()
        if restante <= 0:
            return
        time.sleep(min(0.25, restante))


def _baixar_requests(cand: dict, temporary: Path, progress, control) -> bool:
    cab = _headers_download(cand)
    cab["Range"] = "bytes=0-"
    for tentativa in range(1, 3):
        control.checkpoint()
        try:
            core._check_free_space(str(temporary))
            with _session().get(cand["url"], headers=cab, stream=True, timeout=TIMEOUT,
                              allow_redirects=True) as resposta:
                if resposta.status_code in (403, 429):
                    if tentativa < 2:
                        _aguardar_com_controle(control, _espera(resposta.headers.get("retry-after"), tentativa))
                        continue
                    return False
                if resposta.status_code not in (200, 206):
                    return False
                total = int(resposta.headers.get("content-length") or 0)
                if total:
                    core._check_free_space(str(temporary), total)
                feito = 0
                last_space_check = 0
                with temporary.open("wb") as arquivo:
                    for pedaco in resposta.iter_content(1 << 18):
                        control.checkpoint()
                        if pedaco:
                            arquivo.write(pedaco)
                            feito += len(pedaco)
                            if feito - last_space_check >= (64 << 20):
                                core._check_free_space(str(temporary))
                                last_space_check = feito
                            progress(feito, total or feito, feito, total or feito)
                return temporary.is_file() and temporary.stat().st_size > 0
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                raise
            if tentativa >= 2:
                return False
            _aguardar_com_controle(control, _espera(None, tentativa))
        except requests.RequestException:
            if tentativa >= 2:
                return False
            _aguardar_com_controle(control, _espera(None, tentativa))
    return False


def _baixar_proxy(cand: dict, temporary: Path, progress, control) -> bool:
    url = str(cand["url"])
    if _ja_proxied(url):
        return False
    referer = (cand.get("headers") or {}).get("Referer")
    for alvo in _proxificar(url, referer):
        for tentativa in range(1, 3):
            control.checkpoint()
            try:
                core._check_free_space(str(temporary))
                with _session().get(alvo, headers={"Accept": "*/*", "User-Agent": UA},
                                  stream=True, timeout=(10, 60)) as resposta:
                    if resposta.status_code not in (200, 206):
                        if tentativa < 2:
                            _aguardar_com_controle(control, _espera(resposta.headers.get("retry-after"), tentativa))
                            continue
                        break
                    tipo = (resposta.headers.get("Content-Type") or "").lower()
                    if tipo.startswith("text/") or "json" in tipo:
                        break
                    total = int(resposta.headers.get("content-length") or 0)
                    if total:
                        core._check_free_space(str(temporary), total)
                    feito = 0
                    last_space_check = 0
                    with temporary.open("wb") as arquivo:
                        for pedaco in resposta.iter_content(1 << 16):
                            control.checkpoint()
                            if pedaco:
                                arquivo.write(pedaco)
                                feito += len(pedaco)
                                if feito - last_space_check >= (64 << 20):
                                    core._check_free_space(str(temporary))
                                    last_space_check = feito
                                progress(feito, total or feito, feito, total or feito)
                    if temporary.is_file() and temporary.stat().st_size > 0:
                        _marcar_base(alvo)
                        return True
                    break
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    raise
                if tentativa >= 2:
                    break
                _aguardar_com_controle(control, _espera(None, tentativa))
            except requests.RequestException:
                if tentativa >= 2:
                    break
                _aguardar_com_controle(control, _espera(None, tentativa))
    return False


def _baixar_ffmpeg(cand: dict, temporary: Path, progress, control, url: str | None = None) -> bool:
    core._check_free_space(str(temporary))
    cab = _headers_download(cand)
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-rw_timeout", "25000000",
           "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "8",
           "-headers", _format_headers(cab), "-i", url or str(cand["url"])]
    if cand.get("audio_url"):
        cmd += ["-rw_timeout", "25000000",
                "-headers", _format_headers(cand.get("audio_headers") or cab),
                "-i", str(cand["audio_url"]), "-map", "0:v:0", "-map", "1:a:0"]
    cmd += ["-c", "copy", "-movflags", "+faststart", "-progress", "pipe:1", "-nostats"]
    if str(temporary).endswith(".mp4.part"):
        cmd += ["-f", "mp4"]
    cmd.append(str(temporary))
    duration = float(cand.get("duration") or 0)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            text=True, bufsize=1)
    try:
        last_space_check = time.monotonic()
        while proc.poll() is None:
            control.checkpoint()
            if time.monotonic() - last_space_check >= 30:
                core._check_free_space(str(temporary))
                last_space_check = time.monotonic()
            if proc.stdout is None:
                break
            ready, _, _ = select.select([proc.stdout], [], [], 0.25)
            if not ready:
                continue
            linha = proc.stdout.readline()
            if not linha:
                continue
            linha = linha.strip()
            if linha.startswith("out_time_ms="):
                try:
                    elapsed = int(linha.split("=", 1)[1])
                    total = int(duration * 1_000_000) if duration > 0 else 0
                    feito = min(elapsed, total) if total else elapsed
                    progress(feito, total, 0, 0)
                except ValueError:
                    pass
    except (core.DownloadPaused, core.DownloadResolveTimeout):
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        raise
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    return proc.returncode == 0 and temporary.is_file() and temporary.stat().st_size > 0


def _baixar_ytdlp(cand: dict, alvo: Path, progress, control) -> str | None:
    core._check_free_space(str(alvo) + ".mp4")
    cab = _headers_download(cand)
    cmd = [YTDLP, "-c", "--newline", "--no-warnings", "--no-playlist",
           "--socket-timeout", "20", "--retries", "5", "--fragment-retries", "5",
           "--progress-template", "download:D %(progress.downloaded_bytes)s "
           "%(progress.total_bytes)s %(progress.total_bytes_estimate)s",
           "-f", f"b[height<={cand.get('quality') or MAX_H}]/b",
           "-o", str(alvo) + ".%(ext)s", "--referer", cab.get("Referer", ""),
           "--add-header", f"Origin: {cab.get('Origin', '')}"]
    for chave in ("Cookie", "User-Agent"):
        if cab.get(chave):
            cmd += ["--add-header", f"{chave}: {cab[chave]}"]
    cmd.append(cand["url"])
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    try:
        last_space_check = time.monotonic()
        while proc.poll() is None:
            control.checkpoint()
            if time.monotonic() - last_space_check >= 30:
                core._check_free_space(str(alvo) + ".mp4")
                last_space_check = time.monotonic()
            if proc.stdout is None:
                break
            ready, _, _ = select.select([proc.stdout], [], [], 0.25)
            if not ready:
                continue
            linha = proc.stdout.readline()
            if not linha:
                continue
            medido = _progresso(linha.strip())
            if medido and medido[0] > 0:
                progress(medido[0], medido[1], medido[0], medido[1])
    except (core.DownloadPaused, core.DownloadResolveTimeout):
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        raise
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
    if proc.returncode != 0:
        return None
    for extensao in (".mp4", ".mkv", ".webm", ".m4a"):
        achado = Path(str(alvo) + extensao)
        if achado.is_file() and achado.stat().st_size:
            return str(achado)
    return None


def baixar_ytdlp(cand: dict, output_base: str, progress, control) -> str | None:
    alvo = Path(output_base)
    alvo.parent.mkdir(parents=True, exist_ok=True)
    final = Path(str(alvo) + ".mp4")
    temporary = Path(str(final) + ".part")
    hls = (bool(cand.get("hls")) or ".m3u8" in str(cand.get("url", "")).lower()
           or _ja_proxied(str(cand.get("url", ""))))
    if ESPERA_DOWNLOAD > 0:
        _aguardar_com_controle(control, ESPERA_DOWNLOAD)
    if hls:
        if not cand.get("sem_proxy") and not _ja_proxied(str(cand["url"])):
            for alvo_prox in _proxificar(str(cand["url"]),
                                         (cand.get("headers") or {}).get("Referer")):
                if _baixar_ffmpeg(cand, temporary, progress, control, alvo_prox):
                    _marcar_base(alvo_prox)
                    os.replace(temporary, final)
                    return str(final)
                temporary.unlink(missing_ok=True)
        if _baixar_ffmpeg(cand, temporary, progress, control):
            os.replace(temporary, final)
            return str(final)
        temporary.unlink(missing_ok=True)
    for tentativa in range(1, TENTATIVAS_DOWNLOAD + 1):
        temporary.unlink(missing_ok=True)
        if _baixar_requests(cand, temporary, progress, control):
            os.replace(temporary, final)
            return str(final)
        temporary.unlink(missing_ok=True)
        if _baixar_proxy(cand, temporary, progress, control):
            os.replace(temporary, final)
            return str(final)
        temporary.unlink(missing_ok=True)
        if tentativa < TENTATIVAS_DOWNLOAD:
            _aguardar_com_controle(control, _espera(None, tentativa))
    if not hls and _baixar_ffmpeg(cand, temporary, progress, control):
        os.replace(temporary, final)
        return str(final)
    temporary.unlink(missing_ok=True)
    return _baixar_ytdlp(cand, alvo, progress, control)


def _format_headers(headers: dict) -> str:
    return "".join(f"{k}: {str(v).replace(chr(13), '').replace(chr(10), '')}\r\n"
                   for k, v in headers.items() if v is not None)


# ------------------------------------------------------------------ legendas

def buscar_legenda(tmdb: int, kind: str, season: int = 0, episode: int = 0) -> str | None:
    if not OS_API_KEY:
        return None
    params = {"languages": "pt-br", "tmdb_id": int(tmdb)}
    if kind == "tv":
        params["season_number"] = int(season)
        params["episode_number"] = int(episode)
    try:
        resultados = _opensubtitles("GET", "/subtitles", params=params).get("data") or []
    except (ResolveError, requests.RequestException, ValueError, AttributeError):
        return None
    candidatos = []
    for resultado in resultados:
        atributos = resultado.get("attributes") if isinstance(resultado, dict) else None
        arquivos = atributos.get("files") if isinstance(atributos, dict) else None
        if not arquivos or not isinstance(arquivos, list):
            continue
        if str(atributos.get("language") or "").lower().startswith("pt"):
            candidatos.append((int(atributos.get("download_count") or 0), arquivos[0]))
    if not candidatos:
        return None
    candidatos.sort(key=lambda item: item[0], reverse=True)
    try:
        resposta = _opensubtitles("POST", "/download",
                                  body={"file_id": candidatos[0][1]["file_id"],
                                        "sub_format": "srt"})
        url = str(resposta.get("link") or "")
        if not url.startswith(("https://", "http://")):
            return None
        data = _get(url).content
        if zipfile.is_zipfile(BytesIO(data)):
            with zipfile.ZipFile(BytesIO(data)) as archive:
                nome = next((n for n in archive.namelist()
                             if n.lower().endswith((".srt", ".vtt", ".sub"))), None)
                if not nome:
                    return None
                data = archive.read(nome)
        return data.decode("utf-8-sig", "replace")
    except (ResolveError, requests.RequestException, ValueError, KeyError,
            OSError, zipfile.BadZipFile):
        return None


def _opensubtitles(method: str, path: str, params: dict | None = None,
                   body: dict | None = None) -> dict:
    if not OS_API_KEY:
        return {}
    headers = {"Api-Key": OS_API_KEY, "Accept": "application/json", "User-Agent": OS_UA}
    last_error = "OpenSubtitles indisponível"
    for tentativa in range(2):
        try:
            response = requests.request(method, f"{OS_API_URL}{path}",
                                        params=sorted((params or {}).items()),
                                        json=body, headers=headers, timeout=TIMEOUT)
            if response.status_code == 429 and tentativa == 0:
                time.sleep(1)
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            last_error = type(exc).__name__
            if tentativa == 0:
                time.sleep(0.5)
        except ValueError as exc:
            raise ResolveError("opensubtitles_json") from exc
    raise ResolveError("opensubtitles", last_error)


# ------------------------------------------------------------------ cli

def diagnostico(tmdb: int, kind: str, season: int = 1, episode: int = 1) -> int:
    class Controle:
        def checkpoint(self): pass

    pagina = _pagina_do_episodio(kind, tmdb, season, episode)
    print(json.dumps({"pagina": pagina}))
    try:
        candidato = _resolver_playlist(pagina, Controle())
    except Exception as exc:
        print(json.dumps({"navegador": type(exc).__name__}))
        return 1
    if not candidato:
        print(json.dumps({"navegador": "sem_master"}))
        return 1
    print(json.dumps({"video": candidato["url"][:110], "quality": candidato.get("quality"),
                      "audio": bool(candidato.get("audio_url")),
                      "cookie": bool((candidato.get("headers") or {}).get("Cookie"))}))
    print(json.dumps({"probe": _validar(candidato)}))
    return 0


def _cli() -> int:
    ap = argparse.ArgumentParser(description="teste de resolvedores EN")
    ap.add_argument("acao", choices=["teste", "baixar", "diagnostico"])
    ap.add_argument("--provider", default="ytdlp")
    ap.add_argument("--url", default="")
    ap.add_argument("--tmdb", type=int, default=0)
    ap.add_argument("--kind", default="movie")
    ap.add_argument("--season", type=int, default=1)
    ap.add_argument("--episode", type=int, default=1)
    ap.add_argument("--out", default="./teste")
    args = ap.parse_args()

    if args.acao == "diagnostico":
        return diagnostico(args.tmdb, args.kind, args.season, args.episode)

    class Controle:
        def checkpoint(self): pass

    src = ({"provider": "ytdlp", "url": args.url} if args.provider == "ytdlp" else
           {"provider": args.provider, "kind": args.kind, "tmdb": args.tmdb,
            "season": args.season, "episode": args.episode})
    try:
        cands = resolver_fontes([src], Controle())
    except Exception as exc:
        print(f"falhou: {exc}", file=sys.stderr)
        return 1
    for c in cands:
        print(json.dumps({"provider": c.get("origem_provider") or c.get("provider"),
                          "quality": c.get("quality"), "url": c.get("url")},
                         ensure_ascii=False))
    if args.acao == "baixar" and cands:
        def prog(d, t, *_):
            print(f"\r{d * 100 / t:5.1f}%", end="", flush=True)
        print()
        for cand in cands:
            saida = baixar_ytdlp(cand, args.out, prog, Controle())
            if saida:
                print(saida)
                return 0
        print("falhou")
        return 1
    return 0 if cands else 1


if __name__ == "__main__":
    raise SystemExit(_cli())

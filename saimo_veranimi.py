#!/usr/bin/env python3
"""Integração com o catálogo de anime Veranimi/Verani.me."""
from __future__ import annotations

import base64
import html
import json
import re
import threading
import time
from urllib.parse import urljoin, urlparse

import requests

SITE = "https://verani.me"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
TIMEOUT = (8, 30)
CATALOG_RETRY_DELAYS = (1, 2, 4)
_thread_sessions = threading.local()


def session() -> requests.Session:
    value = getattr(_thread_sessions, "value", None)
    if value is None:
        value = requests.Session()
        value.headers.update({"User-Agent": UA, "Accept": "*/*"})
        _thread_sessions.value = value
    return value


def close_thread_session() -> None:
    value = getattr(_thread_sessions, "value", None)
    if value is not None:
        value.close()
        _thread_sessions.value = None


def catalog_page(page: int, per_page: int = 100) -> tuple[list[dict], int, int]:
    """Lê uma página do post type anime da API REST do WordPress."""
    url = f"{SITE}/wp-json/wp/v2/anime"
    params = {
        "page": max(1, int(page)),
        "per_page": max(1, min(100, int(per_page))),
        "_embed": "1",
    }
    response = None
    for attempt in range(len(CATALOG_RETRY_DELAYS) + 1):
        try:
            response = session().get(url, params=params, timeout=TIMEOUT)
        except requests.RequestException:
            if attempt == len(CATALOG_RETRY_DELAYS):
                raise
            time.sleep(CATALOG_RETRY_DELAYS[attempt])
            continue
        if response.status_code < 500 or attempt == len(CATALOG_RETRY_DELAYS):
            break
        response.close()
        time.sleep(CATALOG_RETRY_DELAYS[attempt])

    assert response is not None
    if response.status_code == 400 and page > 1:
        # WordPress usa 400 quando a página pedida já ultrapassa X-WP-TotalPages.
        try:
            if response.json().get("code") == "rest_post_invalid_page_number":
                return [], 0, 0
        except (ValueError, AttributeError):
            pass
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, list):
        raise RuntimeError("A API Veranimi retornou uma lista de animes inválida")
    try:
        pages = int(response.headers.get("X-WP-TotalPages") or 0)
    except (ValueError, TypeError):
        pages = 0
    try:
        total = int(response.headers.get("X-WP-Total") or 0)
    except (ValueError, TypeError):
        total = 0
    return payload, pages, total


def _plain(value: object) -> str:
    text = re.sub(r"<[^>]*>", " ", str(value or ""))
    return " ".join(html.unescape(text).split())


def catalog_record(record: dict) -> dict | None:
    title = _plain((record.get("title") or {}).get("rendered"))
    link = str(record.get("link") or "").strip()
    if not title or not link or urlparse(link).hostname not in ("verani.me", "www.verani.me"):
        return None
    excerpt = _plain((record.get("excerpt") or {}).get("rendered"))
    poster = ""
    embedded = record.get("_embedded") or {}
    media = embedded.get("wp:featuredmedia") or []
    if media and isinstance(media[0], dict):
        poster = str(media[0].get("source_url") or "").strip()
    if not poster:
        meta = record.get("yoast_head_json") or {}
        images = meta.get("og_image") or []
        if images and isinstance(images[0], dict):
            poster = str(images[0].get("url") or "").strip()
    return {"id": int(record.get("id") or 0), "title": title, "url": link,
            "overview": excerpt, "poster": poster}


def _decoded_scripts(page_html: str) -> list[str]:
    decoded = []
    for blob in re.findall(r"data:text/javascript;base64,([A-Za-z0-9+/=]+)", page_html):
        try:
            decoded.append(base64.b64decode(blob).decode("utf-8", "replace"))
        except (ValueError, TypeError):
            continue
    return decoded


def _modal_credentials(page_html: str) -> tuple[str | None, list[str]]:
    texts = [page_html, *_decoded_scripts(page_html)]
    nonce = None
    ids: list[str] = []
    # O site costuma entregar a configuração do modal num script base64.
    modal_texts = [text for text in texts if "veranimeEpisodesModal" in text]
    for text in modal_texts + texts:
        if nonce is None:
            match = re.search(r'["\']nonce["\']\s*:\s*["\']([A-Za-z0-9]+)', text)
            if match:
                nonce = match.group(1)
        for pattern in (
            r"data-capitulo-id\s*=\s*[\"'](\d+)",
            r"data-capitulo_id\s*=\s*[\"'](\d+)",
            r"(?:current_)?capitulo[_-]?id[\"']?\s*[:=]\s*[\"']?(\d+)",
            r"(?:current_)?capituloId[\"']?\s*[:=]\s*[\"']?(\d+)",
            r"data-episode-id\s*=\s*[\"'](\d+)",
        ):
            ids.extend(re.findall(pattern, text, re.IGNORECASE))
    return nonce, list(dict.fromkeys(ids))


def _episode_page_link(page_html: str) -> str | None:
    match = re.search(
        r"(?:href|data-url)\s*=\s*[\"']([^\"']*/capitulo-\d+-episodio-\d+-\d+/?)",
        page_html, re.IGNORECASE)
    return urljoin(SITE, html.unescape(match.group(1))) if match else None


def _chapter_id_from_link(chapter_link: str) -> str | None:
    """Extrai o ID WordPress do sufixo do permalink de capítulo do Veranimi."""
    match = re.search(
        r"(?:^|/)capitulo-\d+-episodio-\d+-(\d+)/?$",
        urlparse(chapter_link).path, re.IGNORECASE)
    return match.group(1) if match else None


def episodes_for_anime(anime_id: int, anime_url: str) -> list[dict]:
    """Pede ao modal do site todos os episódios e devolve temporadas ordenadas."""
    if urlparse(anime_url).hostname not in ("verani.me", "www.verani.me"):
        raise RuntimeError("endereço de anime Veranimi inválido")
    response = session().get(anime_url, timeout=TIMEOUT)
    response.raise_for_status()
    page_html = response.text
    nonce, chapter_ids = _modal_credentials(page_html)
    if not nonce or not chapter_ids:
        chapter_link = _episode_page_link(page_html)
        if chapter_link and urlparse(chapter_link).hostname in ("verani.me", "www.verani.me"):
            chapter_response = session().get(chapter_link, timeout=TIMEOUT)
            chapter_response.raise_for_status()
            extra_nonce, extra_ids = _modal_credentials(chapter_response.text)
            nonce = extra_nonce or nonce
            chapter_ids = list(dict.fromkeys([*extra_ids, *chapter_ids]))
            permalink_id = _chapter_id_from_link(chapter_link)
            if permalink_id and permalink_id not in chapter_ids:
                chapter_ids.append(permalink_id)
    if not nonce:
        raise RuntimeError("não foi possível encontrar o nonce do modal de episódios Veranimi")
    if not chapter_ids:
        raise RuntimeError("não foi possível encontrar o ID de um capítulo para abrir a lista de episódios")

    headers = {"Referer": anime_url, "Origin": SITE, "X-Requested-With": "XMLHttpRequest"}
    last_error = "modal de episódios Veranimi não respondeu"
    for chapter_id in chapter_ids:
        response = session().post(
            f"{SITE}/wp-admin/admin-ajax.php", headers=headers,
            files={"action": (None, "veranime_get_episodes_modal"),
                   "nonce": (None, nonce), "anime_id": (None, str(int(anime_id))),
                   "capitulo_id": (None, str(chapter_id))}, timeout=TIMEOUT)
        if response.status_code != 200:
            last_error = f"HTTP {response.status_code} ao consultar episódios Veranimi"
            continue
        try:
            payload = response.json()
        except ValueError:
            last_error = "resposta JSON inválida do modal Veranimi"
            continue
        if not payload.get("success") or not isinstance(payload.get("data"), dict):
            last_error = str((payload.get("data") or {}).get("message") or "modal Veranimi recusou a consulta")
            continue
        seasons = payload["data"].get("seasons") or []
        result = []
        for season_index, season in enumerate(seasons, start=1):
            season_number = int(season.get("num") or season.get("id") or season_index)
            for episode in season.get("chapters") or []:
                raw_permalink = str(episode.get("permalink") or "").strip()
                permalink = urljoin(SITE, raw_permalink)
                try:
                    number = int(episode.get("numero"))
                except (TypeError, ValueError):
                    continue
                if not raw_permalink or urlparse(permalink).hostname not in ("verani.me", "www.verani.me"):
                    continue
                result.append({"season": season_number, "episode": number,
                               "title": _plain(episode.get("titulo") or f"Episodio {number}"),
                               "url": permalink})
        return sorted(result, key=lambda row: (row["season"], row["episode"]))
    raise RuntimeError(last_error)


def load_item_episodes(con, item_id: int, anime_id: int, anime_url: str) -> list[dict]:
    rows = con.execute(
        "SELECT temp,ep,versao,fontes FROM episodes WHERE item_id=? AND versao='veranimi' ORDER BY temp,ep",
        (item_id,)).fetchall()
    site_row = con.execute(
        "SELECT episodios_atualizado FROM veranimi_items WHERE item_id=?", (item_id,)).fetchone()
    checked_at = int(site_row["episodios_atualizado"] or 0) if site_row else 0
    if rows and checked_at and int(time.time()) - checked_at < 24 * 60 * 60:
        return [dict(row) for row in rows]
    try:
        episodes = episodes_for_anime(anime_id, anime_url)
    except (requests.RequestException, RuntimeError, ValueError):
        if rows:
            return [dict(row) for row in rows]
        raise
    con.execute("DELETE FROM episodes WHERE item_id=? AND versao='veranimi'", (item_id,))
    for episode in episodes:
        descriptor = [{"provider": "veranimi", "url": episode["url"], "title": episode["title"]}]
        con.execute(
            "INSERT OR REPLACE INTO episodes(item_id,temp,ep,versao,fontes) VALUES(?,?,?,?,?)",
            (item_id, episode["season"], episode["episode"], "veranimi",
             json.dumps(descriptor, ensure_ascii=False)))
    con.execute("UPDATE items SET eps=? WHERE id=?", (len(episodes), item_id))
    con.execute("UPDATE veranimi_items SET episodios_atualizado=? WHERE item_id=?",
                (int(time.time()), item_id))
    return [dict(row) for row in con.execute(
        "SELECT temp,ep,versao,fontes FROM episodes WHERE item_id=? AND versao='veranimi' ORDER BY temp,ep",
        (item_id,))]


def resolve_episode(source: dict, control=None) -> dict:
    """Resolve o Servidor 1 Byse/Ahetxy ou o manifesto legado do Zilla."""
    page_url = str(source.get("url") or "").strip()
    if urlparse(page_url).hostname not in ("verani.me", "www.verani.me"):
        raise RuntimeError("endereço de episódio Veranimi inválido")
    if control:
        control.checkpoint()
    response = None
    for attempt in range(3):
        try:
            response = session().get(page_url, timeout=TIMEOUT)
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(attempt + 1)
            continue
        if response.status_code < 500 or attempt == 2:
            break
        time.sleep(attempt + 1)
    if response is None:
        raise RuntimeError("não foi possível carregar o episódio Veranimi")
    response.raise_for_status()
    embeds = [html.unescape(value) for value in re.findall(
        r'data-url=["\']([^"\']+)["\']', response.text, re.IGNORECASE)]
    bysekoze_url = next((value for value in embeds
                        if urlparse(value).hostname in (
                            "bysekoze.com", "www.bysekoze.com", "byse.sx", "www.byse.sx",
                            "ahetxy.org", "www.ahetxy.org")
                        and re.fullmatch(r"/(?:e|download)/[a-z0-9]{12}/?",
                                         urlparse(value).path, re.IGNORECASE)), None)
    if bysekoze_url:
        import saimo_byse

        return saimo_byse.resolve_sync(source, bysekoze_url, control)
    else:
        zilla_url = next((value for value in embeds
                          if urlparse(value).hostname == "player.zilla-networks.com"
                          and urlparse(value).path.startswith("/m3u8/")), None)
        if not zilla_url:
            raise RuntimeError("não foi encontrado um servidor de vídeo compatível no episódio Veranimi")
        playlist_url = zilla_url
        headers = {"User-Agent": UA, "Accept": "*/*", "Referer": playlist_url,
                   "Sec-Fetch-Site": "same-origin", "Sec-Fetch-Dest": "video",
                   "Sec-Fetch-Mode": "no-cors", "Accept-Language": "es-MX,es;q=0.9"}
    if control:
        control.checkpoint()
    manifest_response = session().get(playlist_url, headers=headers, timeout=TIMEOUT)
    if manifest_response.status_code not in (200, 206) or "#EXTM3U" not in manifest_response.text[:200]:
        raise RuntimeError(f"manifesto HLS Veranimi indisponível: HTTP {manifest_response.status_code}")
    manifest_text = manifest_response.text
    variant_url = None
    manifest_lines = manifest_text.splitlines()
    for index, line in enumerate(manifest_lines):
        if line.startswith("#EXT-X-STREAM-INF:"):
            variant_url = next((urljoin(playlist_url, value.strip())
                                for value in manifest_lines[index + 1:]
                                if value.strip() and not value.lstrip().startswith("#")), None)
            if variant_url:
                break
    if variant_url:
        variant_response = session().get(variant_url, headers=headers, timeout=TIMEOUT)
        if variant_response.status_code not in (200, 206) or "#EXTM3U" not in variant_response.text[:200]:
            raise RuntimeError(
                f"playlist de mídia Veranimi indisponível: HTTP {variant_response.status_code}")
        manifest_text = variant_response.text
    duration = sum(float(value) for value in re.findall(r"#EXTINF:([0-9.]+)", manifest_text))
    if duration and duration < 120:
        raise RuntimeError(
            f"o Servidor 1 retornou uma mídia de apenas {int(duration)} s; "
            "o player pode estar bloqueando a reprodução incorporada")
    return {"provider": "veranimi", "url": playlist_url, "headers": headers,
            "title": str(source.get("title") or "")}


def _resolve_bysekoze(page_url: str, embed_url: str,
                      control=None) -> tuple[str, dict[str, str]]:
    """Captura o HLS mantendo o Servidor 1 dentro da página original."""
    try:
        from playwright.sync_api import Error as PlaywrightError, sync_playwright
    except ImportError as exc:
        raise RuntimeError("Playwright é necessário para abrir o Servidor 1 Veranimi") from exc

    captured: dict[str, object] = {}
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--mute-audio", "--disable-dev-shm-usage",
                      "--disable-gpu", "--no-first-run"])
            context = browser.new_context(
                user_agent=UA, viewport={"width": 1280, "height": 720}, locale="en-US")
            page = context.new_page()

            def on_response(result):
                parsed = urlparse(result.url)
                if not parsed.path.lower().endswith(".m3u8"):
                    return
                request_headers = result.request.headers
                found = {
                    "url": result.url,
                    "status": result.status,
                    "headers": {
                        "User-Agent": request_headers.get("user-agent") or UA,
                        "Accept": request_headers.get("accept") or "*/*",
                        "Referer": request_headers.get("referer") or "https://ahetxy.org/",
                    },
                }
                if parsed.path.lower().endswith("/master.m3u8") or not captured:
                    captured.update(found)

            page.on("response", on_response)
            if control:
                control.checkpoint()
            navigation = None
            for attempt in range(3):
                if control:
                    control.checkpoint()
                navigation = page.goto(page_url, wait_until="domcontentloaded", timeout=45000)
                if navigation is not None and navigation.status < 500:
                    break
                if attempt < 2:
                    page.wait_for_timeout(1000 * (attempt + 1))
            if navigation is None or navigation.status != 200:
                status = navigation.status if navigation is not None else "sem resposta"
                raise RuntimeError(f"página do episódio Veranimi indisponível: HTTP {status}")
            button_selector = f'button.servidor-tab[data-url="{embed_url}"]'
            server_button = page.locator(button_selector).first
            if not server_button.count():
                raise RuntimeError("o Servidor 1 não aparece na página original do episódio")
            try:
                server_button.evaluate("element => element.scrollIntoView({block: 'center'})")
                page.wait_for_timeout(300)
                server_button.click(timeout=10000, force=True)
            except PlaywrightError as exc:
                raise RuntimeError("não foi possível ativar o Servidor 1 na página do Veranimi") from exc

            embed_id = urlparse(embed_url).path.rstrip("/").rsplit("/", 1)[-1]
            iframe_selector = (f'iframe[data-src="{embed_url}"],'
                               f'iframe[src="{embed_url}"]')
            iframe = page.locator(iframe_selector).first
            if iframe.count():
                try:
                    iframe.evaluate("element => element.scrollIntoView({block: 'center'})")
                except PlaywrightError:
                    pass
            deadline = time.monotonic() + 45
            clicked = False
            player_frame = None
            while time.monotonic() < deadline and "url" not in captured:
                if control:
                    control.checkpoint()
                bysekoze_frames = [
                    frame for frame in page.frames
                    if urlparse(frame.url).hostname in ("bysekoze.com", "www.bysekoze.com")
                    and embed_id in urlparse(frame.url).path
                ]
                for frame in page.frames:
                    if frame == page.main_frame:
                        continue
                    try:
                        button = frame.locator('button[aria-label="Play video"]')
                        if button.is_visible(timeout=200):
                            player_frame = frame
                            if not clicked:
                                button.click(timeout=15000, force=True)
                                clicked = True
                            break
                    except PlaywrightError:
                        continue
                if "url" not in captured:
                    page.wait_for_timeout(400)
            if not bysekoze_frames:
                raise RuntimeError("o embed do Servidor 1 não carregou dentro da página Veranimi")
            if "url" not in captured:
                raise RuntimeError("o Servidor 1 não liberou uma playlist HLS após iniciar a reprodução")
            if int(captured.get("status") or 0) not in (200, 206):
                raise RuntimeError(f"playlist do Servidor 1 indisponível: HTTP {captured['status']}")

            # A reprodução isolada pode devolver um preview curto com a tela
            # anti-hotlink após alguns segundos. Não o aceite como episódio.
            if player_frame is not None:
                for _ in range(10):
                    if control:
                        control.checkpoint()
                    try:
                        duration = player_frame.evaluate(
                            "() => { const video = document.querySelector('video'); "
                            "return video ? video.duration : NaN; }")
                        if duration == duration and duration > 0:
                            if duration < 120:
                                player_host = urlparse(player_frame.url).hostname or "ahetxy.org"
                                download_url = f"https://{player_host}/download/{embed_id}"
                                raise RuntimeError(
                                    f"prévia/bloqueio de {int(duration)} s; download oficial "
                                    f"(reCAPTCHA): {download_url}")
                            break
                    except PlaywrightError:
                        pass
                    page.wait_for_timeout(400)
            return str(captured["url"]), dict(captured["headers"])
        except PlaywrightError as exc:
            raise RuntimeError(f"não foi possível abrir o Servidor 1: {str(exc)[:180]}") from exc
        finally:
            try:
                if "context" in locals():
                    context.close()
            except PlaywrightError:
                pass
            try:
                if "browser" in locals():
                    browser.close()
            except PlaywrightError:
                pass


def resolver_fontes(sources: list, control=None) -> list[dict]:
    resolved = []
    errors = []
    for source in sources or []:
        if control:
            control.checkpoint()
        if not isinstance(source, dict) or source.get("provider") != "veranimi":
            continue
        try:
            resolved.append(resolve_episode(source, control))
        except (requests.RequestException, RuntimeError, ValueError) as exc:
            errors.append(str(exc)[:120])
    if not resolved:
        raise RuntimeError("Veranimi: " + (errors[-1] if errors else "nenhuma fonte de episódio disponível"))
    return resolved


def main() -> int:
    """Exibe metadados Byse sem iniciar um download quando chamado em dry-run."""
    import argparse
    import saimo_byse

    parser = argparse.ArgumentParser(description="Inspeciona um arquivo Byse/Ahetxy")
    parser.add_argument("--code", required=True, help="código de 12 caracteres do arquivo")
    parser.add_argument("--dry-run", action="store_true", help="consulta metadados e sai")
    args = parser.parse_args()
    try:
        data = saimo_byse.inspect_code_sync(args.code)
    except Exception as exc:
        parser.exit(1, f"erro: {str(exc)}\n")
    if not args.dry_run:
        data["layer"] += " (nenhum download iniciado; use a fila do Saimo)"
    print(json.dumps(data, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

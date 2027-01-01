#!/usr/bin/env python3
"""Resolvedor Byse/Ahetxy para fontes de episódio Veranimi."""
from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import urljoin, urlparse

import httpx

API_BASE = os.getenv("BYSE_BASE_URL", "https://api.byse.sx/v2").rstrip("/")
PROFILE_DIR = Path(os.getenv("BYSE_PROFILE_DIR", "/app/data/byse-profile"))
STATE_PATH = Path(os.getenv("BYSE_STATE_PATH", "/app/data/byse-state.json"))
CAPTCHA_WAIT_SECONDS = max(1, int(os.getenv("CAPTCHA_WAIT_SECONDS", "45")))
MAX_QUALITY = os.getenv("BYSE_MAX_QUALITY", "1080p")
TOTAL_TIMEOUT_SECONDS = 15 * 60
API_TIMEOUT = httpx.Timeout(30.0)
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
HOST_MAP = {"bysekoze.com": "ahetxy.org", "www.bysekoze.com": "ahetxy.org",
            "byse.sx": "ahetxy.org", "www.byse.sx": "ahetxy.org",
            "ahetxy.org": "ahetxy.org", "www.ahetxy.org": "ahetxy.org"}
_browser_lock = threading.Semaphore(1)
_cache_lock = threading.Lock()
_account_cache: tuple[float, bool] | None = None
_egress_cache: tuple[float, str] | None = None
_download_cooldowns: dict[str, tuple[int, float]] = {}


@dataclass(frozen=True)
class ResolvedMedia:
    kind: str
    path_ou_url: str
    duration_s: float
    quality: str
    subtitles: tuple[str, ...]
    source_layer: str


class ByseError(RuntimeError):
    """Falha do provedor sem incluir URL de autenticação ou chave."""


class NotReady(ByseError):
    pass


class PreviewOnly(ByseError):
    pass


class FileNotFound(ByseError):
    pass


class FileBlocked(ByseError):
    pass


def _event(event: str, **fields: Any) -> None:
    """Escreve um evento JSON sem dados de autenticação."""
    safe = {key: value for key, value in fields.items()
            if key not in {"key", "api_key", "authorization", "headers"}}
    print(json.dumps({"component": "byse", "event": event, **safe},
                     ensure_ascii=False, separators=(",", ":")), flush=True)


def _api_key() -> str:
    try:
        key = os.environ["BYSE_API_KEY"].strip()
    except KeyError:
        key = ""
    if not key:
        raise ByseError("BYSE_API_KEY não está configurada no ambiente")
    return key


def _api_error_code(payload: Any) -> str:
    if not isinstance(payload, dict):
        return ""
    error = payload.get("error") or payload.get("code")
    if isinstance(error, dict):
        error = error.get("code") or error.get("type")
    return str(error or "").strip().lower()


async def _request_json(
    client: httpx.AsyncClient,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> dict[str, Any]:
    """Aplica retries definidos pelo provedor sem imprimir headers ou corpo."""
    backoffs = (2.0, 8.0, 30.0)
    rate_limit_retried = False
    for attempt in range(4):
        try:
            response = await client.request(method, path, json=body)
        except httpx.HTTPError as exc:
            if attempt < len(backoffs):
                await sleeper(backoffs[attempt])
                continue
            raise ByseError(f"falha HTTP da API Byse ({type(exc).__name__})") from None

        try:
            payload: Any = response.json()
        except (ValueError, json.JSONDecodeError):
            payload = {}
        code = _api_error_code(payload)
        if response.status_code == 429:
            if not rate_limit_retried:
                retry_after = response.headers.get("Retry-After", "1")
                try:
                    delay = max(0.0, min(120.0, float(retry_after)))
                except (TypeError, ValueError):
                    delay = 1.0
                rate_limit_retried = True
                await sleeper(delay)
                continue
            raise ByseError("API Byse limitou as tentativas (429)")
        if response.status_code >= 500:
            if attempt < len(backoffs):
                await sleeper(backoffs[attempt])
                continue
            raise ByseError(f"API Byse indisponível (HTTP {response.status_code})")
        if code in {"key_missing", "key_invalid"}:
            raise ByseError("chave BYSE_API_KEY inválida ou sem autorização")
        if code == "file_not_found" or response.status_code == 404:
            raise FileNotFound("arquivo não encontrado na Byse")
        if code == "file_blocked":
            raise FileBlocked("arquivo bloqueado pelo provedor Byse")
        if code == "still_processing":
            raise NotReady("arquivo ainda está sendo processado")
        if code in {"stream_links_off", "no_premium_bandwidth"}:
            raise ByseError(code)
        if code and code not in {"ok", "success"}:
            if code == "cloning_off":
                raise ByseError(code)
            raise ByseError(f"API Byse retornou {code[:64]}")
        if response.status_code in (401, 403):
            raise ByseError("chave BYSE_API_KEY inválida ou sem autorização")
        if response.is_error:
            raise ByseError(f"API Byse retornou HTTP {response.status_code}")
        if not isinstance(payload, dict):
            raise ByseError("resposta JSON inválida da API Byse")
        data = payload.get("data")
        return data if isinstance(data, dict) else payload
    raise ByseError("API Byse esgotou as tentativas")


def _new_api_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=API_BASE,
        timeout=API_TIMEOUT,
        headers={"Authorization": f"Bearer {_api_key()}", "Accept": "application/json"},
    )


def _extract_code(embed_url: str) -> tuple[str, str]:
    parsed = urlparse(embed_url)
    match = re.fullmatch(r"/(?:e|download)/([a-z0-9]{12})/?", parsed.path, re.I)
    if not match:
        raise ByseError("código Byse ausente ou em formato inválido")
    code = match.group(1).lower()
    host = (parsed.hostname or "").lower()
    canonical = HOST_MAP.get(host, "ahetxy.org")
    return code, f"https://{canonical}/e/{code}"


def _metadata_data(data: dict[str, Any]) -> dict[str, Any]:
    value = data.get("file") if isinstance(data.get("file"), dict) else data
    return value


async def _metadata(client: httpx.AsyncClient, code: str) -> dict[str, Any]:
    for attempt in range(3):
        try:
            data = _metadata_data(await _request_json(client, "GET", f"/files/{code}"))
        except NotReady:
            if attempt == 2:
                raise
            _event("file_processing", code=code, retry=attempt + 1)
            await asyncio.sleep(300)
            continue
        status = str(data.get("status") or "").lower()
        if status != "ready":
            if status in {"processing", "still_processing", "queued"} and attempt < 2:
                _event("file_processing", code=code, retry=attempt + 1)
                await asyncio.sleep(300)
                continue
            raise NotReady(f"arquivo Byse não está pronto (status {status or 'ausente'})")
        return data
    raise NotReady("arquivo Byse não ficou pronto")


async def _clone_in_background(client: httpx.AsyncClient, code: str) -> None:
    try:
        await _request_json(client, "POST", "/files/clone", {"code": code})
        _event("clone_requested", code=code)
    except ByseError as exc:
        if "cloning_off" not in str(exc):
            _event("clone_ignored", code=code, reason=type(exc).__name__)


def _clone_done(task: asyncio.Task[None]) -> None:
    if task.cancelled():
        return
    try:
        task.result()
    except Exception:
        _event("clone_ignored", reason="background_error")


async def _account_stream_enabled(client: httpx.AsyncClient) -> bool:
    global _account_cache
    now = time.monotonic()
    with _cache_lock:
        if _account_cache and now - _account_cache[0] < 6 * 60 * 60:
            return _account_cache[1]
    try:
        account = await _request_json(client, "GET", "/account")
    except ByseError as exc:
        if "chave BYSE_API_KEY" in str(exc):
            raise
        return False
    band = account.get("premium_bandwidth")
    enabled = isinstance(band, dict) and band.get("stream_links_enabled") is True
    with _cache_lock:
        _account_cache = (now, enabled)
    return enabled


async def _egress_ip() -> str:
    global _egress_cache
    now = time.monotonic()
    with _cache_lock:
        if _egress_cache and now - _egress_cache[0] < 6 * 60 * 60:
            return _egress_cache[1]
    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.get("https://api.ipify.org?format=json")
        response.raise_for_status()
        ip = str(response.json().get("ip") or "")
    if not ip:
        raise ByseError("não foi possível detectar o IP de saída")
    with _cache_lock:
        _egress_cache = (now, ip)
    return ip


def _quality_number(value: str) -> int:
    match = re.search(r"(\d{3,4})", value)
    return int(match.group(1)) if match else 1080


def _quality_for(data: dict[str, Any]) -> str:
    available = data.get("qualities")
    target = _quality_number(MAX_QUALITY)
    options: list[tuple[int, str]] = []
    if isinstance(available, list):
        for item in available:
            label = str(item.get("label") or item.get("quality") or item.get("name") or "") \
                if isinstance(item, dict) else str(item)
            number = _quality_number(label)
            if label:
                options.append((number, label))
    eligible = [item for item in options if item[0] <= target] or options
    return max(eligible, default=(target, MAX_QUALITY), key=lambda item: item[0])[1]


def _subtitles_from_metadata(data: dict[str, Any]) -> list[dict[str, Any]]:
    subtitles = data.get("subtitles")
    if not isinstance(subtitles, list):
        return []
    return [item for item in subtitles if isinstance(item, dict)]


def _find_player_embed(page_html: str) -> str | None:
    for value in re.findall(r'data-url=["\']([^"\']+)["\']', page_html, re.I):
        if re.search(r"/(?:e|download)/[a-z0-9]{12}/?$", value, re.I):
            return value
    return None


def _check_control(control: Any | None) -> None:
    if control is not None:
        control.checkpoint()


def _duration_from_playlist(text: str) -> float:
    return sum(float(value) for value in re.findall(r"#EXTINF:([0-9.]+)", text))


def _choose_variant(master: str, master_url: str) -> tuple[str | None, str]:
    variants: list[tuple[int, str, str]] = []
    lines = master.splitlines()
    for index, line in enumerate(lines):
        if not line.startswith("#EXT-X-STREAM-INF:"):
            continue
        uri = next((value.strip() for value in lines[index + 1:]
                    if value.strip() and not value.lstrip().startswith("#")), None)
        if not uri:
            continue
        attributes = line.split(":", 1)[-1]
        resolution = re.search(r"RESOLUTION=\d+x(\d+)", attributes)
        height = int(resolution.group(1)) if resolution else 0
        variants.append((height, urljoin(master_url, uri), f"{height}p" if height else MAX_QUALITY))
    if not variants:
        return None, MAX_QUALITY
    target = _quality_number(MAX_QUALITY)
    eligible = [variant for variant in variants if variant[0] <= target]
    height, url, label = max(eligible or variants, key=lambda variant: variant[0])
    return url, label


def _manifest_uris(text: str, base_url: str) -> tuple[list[tuple[str, str]], list[str]]:
    """Returns media and subtitle URLs in manifest order."""
    media: list[tuple[str, str]] = []
    subtitles: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("#EXT-X-MAP:"):
            match = re.search(r'URI="([^"]+)"', line)
            if match:
                media.append(("map", urljoin(base_url, match.group(1))))
        elif line.startswith("#EXT-X-MEDIA:") and "TYPE=SUBTITLES" in line:
            match = re.search(r'URI="([^"]+)"', line)
            if match:
                subtitles.append(urljoin(base_url, match.group(1)))
        elif not line.startswith("#"):
            media.append(("segment", urljoin(base_url, line)))
    return media, subtitles


def _blocked_html(body: bytes) -> bool:
    prefix = body.lstrip()[:96].lower()
    return prefix.startswith((b"<!doctype html", b"<html", b"<head", b"<body"))


async def _download_bytes(request_context: Any, url: str, referer: str) -> bytes:
    response = await request_context.get(
        url, headers={"User-Agent": UA, "Referer": referer}, timeout=30_000)
    if not response.ok:
        raise ByseError(f"segmento HLS recusado (HTTP {response.status})")
    body = await response.body()
    if not body or _blocked_html(body):
        raise ByseError("resposta do segmento não contém mídia")
    return body


async def _capture_layer_a(
    page_url: str,
    embed_url: str,
    expected_duration: float,
    metadata_subtitles: list[dict[str, Any]],
    workdir: Path,
    control: Any | None,
) -> tuple[Path, float, list[str], str]:
    """Captures the complete HLS while the official episode page owns the iframe."""
    from playwright.async_api import Error as PlaywrightError, async_playwright

    PROFILE_DIR.mkdir(parents=True, exist_ok=True)
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    storage_state = None
    if STATE_PATH.is_file():
        try:
            storage_state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            storage_state = None
    manifests: dict[str, bytes] = {}
    bodies: dict[str, Path] = {}
    capture_lock = asyncio.Lock()
    sequence = 0
    page = None
    browser_context = None

    async with async_playwright() as playwright:
        launch_args = ["--headless=new", "--disable-blink-features=AutomationControlled",
                       "--no-sandbox", "--disable-dev-shm-usage"]
        launch_options: dict[str, Any] = {
            "user_data_dir": str(PROFILE_DIR), "headless": True,
            "accept_downloads": True, "user_agent": UA, "locale": "pt-BR",
            "args": launch_args, "service_workers": "block",
        }
        if storage_state:
            launch_options["storage_state"] = storage_state
        try:
            browser_context = await playwright.chromium.launch_persistent_context(
                channel="chrome", **launch_options)
        except PlaywrightError:
            browser_context = await playwright.chromium.launch_persistent_context(**launch_options)
        page = browser_context.pages[0] if browser_context.pages else await browser_context.new_page()

        async def tee(route: Any) -> None:
            nonlocal sequence
            try:
                response = await route.fetch()
                body = await response.body()
                request_url = route.request.url
                path = urlparse(request_url).path.lower()
                async with capture_lock:
                    if path.endswith(".m3u8"):
                        manifests[request_url] = body
                    elif "/segs/" in path or path.endswith((".ts", ".m4s")):
                        sequence += 1
                        target = workdir / f"tee-{sequence:07d}.bin"
                        target.write_bytes(body)
                        bodies[request_url] = target
                await route.fulfill(response=response, body=body)
            except PlaywrightError:
                try:
                    await route.continue_()
                except PlaywrightError:
                    pass

        await page.route(re.compile(r"^https?://.*(?:\.m3u8|\.ts|\.m4s|/segs/[^?]+)(?:\?.*)?$", re.I), tee)
        _check_control(control)
        response = await page.goto(page_url, wait_until="domcontentloaded", timeout=45_000)
        if response is None or response.status != 200:
            raise ByseError(f"página do episódio indisponível (HTTP {response.status if response else 'sem resposta'})")
        button = page.locator("button.servidor-tab")
        activated = await page.evaluate("""(url) => {
          const button = Array.from(document.querySelectorAll('button.servidor-tab'))
            .find(item => item.dataset.url === url);
          if (!button) return false;
          button.scrollIntoView({block:'center'}); button.click(); return true;
        }""", embed_url)
        if not activated:
            raise ByseError("Servidor 1 não aparece na página do episódio")
        deadline = time.monotonic() + 45
        clicked = False
        player_frame = None
        while time.monotonic() < deadline:
            _check_control(control)
            for frame in page.frames:
                if frame == page.main_frame:
                    continue
                if urlparse(frame.url).hostname not in {"bysekoze.com", "www.bysekoze.com", "ahetxy.org"}:
                    continue
                try:
                    play = frame.locator('button[aria-label="Play video"]')
                    if await play.is_visible(timeout=200):
                        player_frame = frame
                        if not clicked:
                            await play.click(timeout=10_000, force=True)
                            clicked = True
                        break
                except PlaywrightError:
                    continue
            if manifests and any(b"#EXTINF:" in body for body in manifests.values()):
                break
            await page.wait_for_timeout(300)
        if not player_frame:
            raise ByseError("o player Byse não carregou dentro da página Veranimi")
        if not manifests:
            raise ByseError("o player não entregou um manifesto HLS")

        manifest_url, manifest_body = max(
            manifests.items(), key=lambda item: _duration_from_playlist(item[1].decode("utf-8", "replace")))
        playlist = manifest_body.decode("utf-8", "replace")
        quality = MAX_QUALITY
        if "#EXT-X-STREAM-INF:" in playlist:
            variant_url, quality = _choose_variant(playlist, manifest_url)
            if not variant_url:
                raise ByseError("master HLS sem playlist de mídia")
            if variant_url not in manifests:
                variant_response = await browser_context.request.get(
                    variant_url, headers={"User-Agent": UA, "Referer": player_frame.url}, timeout=30_000)
                if not variant_response.ok:
                    raise ByseError(f"playlist de mídia recusada (HTTP {variant_response.status})")
                manifest_body = await variant_response.body()
                manifests[variant_url] = manifest_body
            manifest_url = variant_url
            playlist = manifest_body.decode("utf-8", "replace")

        duration = _duration_from_playlist(playlist)
        if duration < 120 or (expected_duration > 0 and duration < expected_duration * 0.9):
            raise PreviewOnly(f"manifesto HLS tem {int(duration)} s; não atende à duração completa do episódio")
        if any(line.startswith("#EXT-X-KEY:") and "METHOD=NONE" not in line
               for line in playlist.splitlines()):
            raise ByseError("playlist HLS criptografada não pode ser remuxada localmente")
        media, subtitle_urls = _manifest_uris(playlist, manifest_url)
        if not media:
            raise ByseError("playlist HLS vazia")

        local_lines: list[str] = []
        media_names: dict[str, str] = {}
        for index, (kind, remote_url) in enumerate(media):
            _check_control(control)
            local_path = bodies.get(remote_url)
            if local_path is None:
                body = await _download_bytes(browser_context.request, remote_url, player_frame.url)
                local_path = workdir / f"media-{index:07d}.bin"
                local_path.write_bytes(body)
            media_names[remote_url] = local_path.name
        for line in playlist.splitlines():
            stripped = line.strip()
            if stripped.startswith("#EXT-X-MEDIA:") and "TYPE=SUBTITLES" in stripped:
                continue
            if stripped.startswith("#EXT-X-MAP:"):
                match = re.search(r'URI="([^"]+)"', stripped)
                if match:
                    remote = urljoin(manifest_url, match.group(1))
                    local = media_names.get(remote)
                    if local:
                        line = re.sub(r'URI="[^"]+"', f'URI="{local}"', line)
            elif stripped and not stripped.startswith("#"):
                remote = urljoin(manifest_url, stripped)
                local = media_names.get(remote)
                if local:
                    line = local
            local_lines.append(line)
        local_playlist = workdir / "captured.m3u8"
        local_playlist.write_text("\n".join(local_lines) + "\n", encoding="utf-8")
        output = workdir / "layer-a.mp4"
        await _ffmpeg_local(local_playlist, output, control)

        for item in metadata_subtitles:
            subtitle_url = (item.get("url") or item.get("src") or item.get("playlist_url")
                            or item.get("file_url") or item.get("download_url"))
            if isinstance(subtitle_url, str) and subtitle_url.startswith(("http://", "https://")):
                subtitle_urls.append(subtitle_url)
        subtitle_paths = await _capture_subtitles(
            browser_context.request, subtitle_urls, player_frame.url, workdir)
        if metadata_subtitles and not subtitle_paths:
            _event("subtitles_unavailable", count=len(metadata_subtitles))
        await _mux_subtitles(output, subtitle_paths, control)
        await _save_storage_state(browser_context)
        return output, duration, [path.name for path in subtitle_paths], quality


async def _save_storage_state(context: Any) -> None:
    try:
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        await context.storage_state(path=str(STATE_PATH))
    except Exception:
        _event("storage_state_save_failed")


def _quality_from_resolution(playlist: str) -> str:
    values = [int(value) for value in re.findall(r"RESOLUTION=\d+x(\d+)", playlist)]
    return f"{max(values)}p" if values else MAX_QUALITY


async def _capture_subtitles(request_context: Any, urls: list[str], referer: str,
                             workdir: Path) -> list[Path]:
    paths: list[Path] = []
    for index, url in enumerate(dict.fromkeys(urls)):
        try:
            response = await request_context.get(
                url, headers={"User-Agent": UA, "Referer": referer}, timeout=30_000)
            if not response.ok:
                continue
            body = await response.body()
            if not body or _blocked_html(body):
                continue
            text = body.decode("utf-8-sig", "replace")
            if text.lstrip().startswith("#EXTM3U"):
                playlist_url = url
                cues: list[str] = []
                for segment in text.splitlines():
                    segment = segment.strip()
                    if not segment or segment.startswith("#"):
                        continue
                    segment_url = urljoin(playlist_url, segment)
                    segment_response = await request_context.get(
                        segment_url, headers={"User-Agent": UA, "Referer": referer}, timeout=30_000)
                    if not segment_response.ok:
                        continue
                    segment_text = (await segment_response.body()).decode("utf-8-sig", "replace")
                    if segment_text.lstrip().startswith("WEBVTT"):
                        cues.append("\n".join(segment_text.splitlines()[1:]).strip())
                text = "WEBVTT\n\n" + "\n\n".join(cue for cue in cues if cue)
            if not (text.lstrip().startswith("WEBVTT") or re.search(r"\d\d:\d\d:\d\d[,\.]\d{3}", text)):
                continue
            suffix = ".vtt" if text.lstrip().startswith("WEBVTT") else ".srt"
            path = workdir / f"subtitle-{index + 1}{suffix}"
            path.write_text(text, encoding="utf-8")
            paths.append(path)
        except Exception:
            continue
    return paths


async def _ffmpeg_local(input_path: Path, output_path: Path, control: Any | None) -> None:
    command = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(input_path),
               "-map", "0:v:0?", "-map", "0:a:0?", "-c", "copy", "-movflags", "+faststart",
               "-f", "mp4", str(output_path)]
    await _run_process(command, control)


async def _ffmpeg_remote(url: str, page_url: str, output_path: Path,
                         control: Any | None) -> None:
    headers = f"User-Agent: {UA}\r\nReferer: {page_url}\r\n"
    command = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-headers", headers,
               "-i", url, "-map", "0:v:0?", "-map", "0:a:0?", "-c", "copy",
               "-movflags", "+faststart", "-f", "mp4", str(output_path)]
    await _run_process(command, control)


async def _run_process(command: list[str], control: Any | None) -> None:
    process = await asyncio.create_subprocess_exec(
        *command, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
    stderr_task = asyncio.create_task(process.stderr.read()) if process.stderr else None
    try:
        while process.returncode is None:
            _check_control(control)
            try:
                await asyncio.wait_for(process.wait(), timeout=0.25)
            except asyncio.TimeoutError:
                continue
        stderr_bytes = await stderr_task if stderr_task else b""
        stderr = stderr_bytes.decode("utf-8", "replace")
        if process.returncode:
            raise ByseError(f"ffmpeg falhou: {stderr[-300:].strip() or 'erro de remux'}")
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
        if stderr_task and not stderr_task.done():
            await stderr_task


async def _mux_subtitles(video: Path, subtitle_paths: list[Path], control: Any | None) -> None:
    if not subtitle_paths:
        return
    temporary = video.with_name(video.stem + "-subtitles.mp4")
    command = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(video)]
    for path in subtitle_paths:
        command.extend(["-i", str(path)])
    command.extend(["-map", "0:v:0?", "-map", "0:a:0?"])
    for index in range(len(subtitle_paths)):
        command.extend(["-map", f"{index + 1}:0"])
    command.extend(["-c:v", "copy", "-c:a", "copy", "-c:s", "mov_text", "-movflags", "+faststart",
                    str(temporary)])
    try:
        await _run_process(command, control)
        os.replace(temporary, video)
    except Exception:
        temporary.unlink(missing_ok=True)
        _event("subtitle_mux_failed")


async def _ffprobe(path: Path) -> tuple[float, list[str]]:
    command = ["ffprobe", "-v", "error", "-show_entries", "format=duration:stream=codec_name,codec_type",
               "-of", "json", str(path)]
    process = await asyncio.create_subprocess_exec(
        *command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        out, _ = await asyncio.wait_for(process.communicate(), timeout=30)
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()
        raise ByseError("ffprobe excedeu o tempo limite") from None
    if process.returncode:
        raise ByseError("ffprobe rejeitou o artefato gerado")
    try:
        data = json.loads(out.decode("utf-8", "replace"))
        duration = float((data.get("format") or {}).get("duration") or 0)
        codecs = [str(item.get("codec_name") or "") for item in data.get("streams") or []]
    except (ValueError, TypeError, AttributeError):
        raise ByseError("saída inválida do ffprobe") from None
    return duration, codecs


async def _validate_artifact(path: Path, expected_duration: float) -> float:
    duration, _ = await _ffprobe(path)
    if duration < 120 or (expected_duration > 0 and duration < expected_duration * 0.9):
        path.unlink(missing_ok=True)
        raise PreviewOnly(f"artefato tem {int(duration)} s; mínimo exigido: 120 s e 90% do episódio")
    if not path.is_file() or path.stat().st_size <= 0:
        raise ByseError("ffmpeg não gerou um arquivo válido")
    return duration


async def _premium_media(client: httpx.AsyncClient, code: str, page_url: str,
                         workdir: Path, control: Any | None) -> tuple[Path, float] | None:
    if not await _account_stream_enabled(client):
        return None
    try:
        viewer_ip = await _egress_ip()
        data = await _request_json(client, "POST", f"/files/{code}/stream", {
            "viewer_ip": viewer_ip, "viewer_user_agent": UA, "page_url": page_url,
            "max_quality": MAX_QUALITY,
        })
    except ByseError as exc:
        if str(exc) in {"stream_links_off", "no_premium_bandwidth"}:
            return None
        if "chave BYSE_API_KEY" in str(exc):
            raise
        _event("premium_unavailable", reason=type(exc).__name__)
        return None
    url = str(data.get("url") or "")
    if not url.startswith(("https://", "http://")):
        return None
    output = workdir / "premium.mp4"
    await _ffmpeg_remote(url, page_url, output, control)
    return output, float(data.get("length_seconds") or 0)


async def _official_download(
    code: str,
    page_url: str,
    expected_duration: float,
    metadata_subtitles: list[dict[str, Any]],
    workdir: Path,
    control: Any | None,
) -> tuple[Path, float, list[str]]:
    """Uses the provider's download page and its published CAPTCHA/countdown."""
    from playwright.async_api import Error as PlaywrightError, async_playwright

    PROFILE_DIR.mkdir(parents=True, exist_ok=True)
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    storage_state = None
    if STATE_PATH.is_file():
        try:
            storage_state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            storage_state = None
    options: dict[str, Any] = {
        "user_data_dir": str(PROFILE_DIR), "headless": True, "accept_downloads": True,
        "user_agent": UA, "locale": "pt-BR",
        "args": ["--headless=new", "--disable-blink-features=AutomationControlled",
                 "--no-sandbox", "--disable-dev-shm-usage"],
    }
    if storage_state:
        options["storage_state"] = storage_state
    async with async_playwright() as playwright:
        try:
            context = await playwright.chromium.launch_persistent_context(channel="chrome", **options)
        except PlaywrightError:
            context = await playwright.chromium.launch_persistent_context(**options)
        try:
            page = context.pages[0] if context.pages else await context.new_page()
            await page.goto(f"https://ahetxy.org/download/{code}", wait_until="domcontentloaded", timeout=45_000)
            try:
                checkbox = page.frame_locator('iframe[title="reCAPTCHA"]').locator("#recaptcha-anchor")
                await checkbox.click(timeout=5_000)
            except PlaywrightError:
                pass
            marked = False
            deadline = time.monotonic() + CAPTCHA_WAIT_SECONDS
            while time.monotonic() < deadline:
                _check_control(control)
                try:
                    marked = await page.frame_locator('iframe[title="reCAPTCHA"]') \
                        .locator('#recaptcha-anchor[aria-checked="true"]').count() > 0
                except PlaywrightError:
                    marked = False
                if marked:
                    break
                await page.wait_for_timeout(500)
            if not marked:
                raise ByseError(
                    f"reCAPTCHA não foi confirmado em {CAPTCHA_WAIT_SECONDS} s; camada oficial encerrada")
            await page.wait_for_timeout(31_000)
            button = page.locator('button[aria-label^="Download"]').first
            enabled = False
            for _ in range(60):
                _check_control(control)
                if await button.count() and await button.is_enabled():
                    enabled = True
                    break
                await page.wait_for_timeout(500)
            if not enabled:
                raise ByseError("botão oficial de download permaneceu desabilitado")
            async with page.expect_download(timeout=60_000) as download_info:
                await button.click()
            download = await download_info.value
            output = workdir / "layer-b.mp4"
            await download.save_as(output)
            await _save_storage_state(context)

            subtitle_urls = []
            for item in metadata_subtitles:
                candidate = item.get("url") or item.get("src") or item.get("playlist_url")
                if isinstance(candidate, str) and candidate.startswith(("http://", "https://")):
                    subtitle_urls.append(candidate)
            subtitle_paths = await _capture_subtitles(context.request, subtitle_urls,
                                                      f"https://ahetxy.org/download/{code}", workdir)
            if metadata_subtitles and not subtitle_paths:
                _event("subtitles_unavailable", count=len(metadata_subtitles))
            await _mux_subtitles(output, subtitle_paths, control)
            duration = await _validate_artifact(output, expected_duration)
            return output, duration, [path.name for path in subtitle_paths]
        finally:
            await context.close()


def _cooldown(host: str) -> bool:
    with _cache_lock:
        value = _download_cooldowns.get(host)
        return bool(value and value[1] > time.monotonic())


def _record_download_failure(host: str) -> None:
    with _cache_lock:
        count, _ = _download_cooldowns.get(host, (0, 0.0))
        count += 1
        _download_cooldowns[host] = (count, time.monotonic() + 2 * 60 * 60 if count >= 3 else 0.0)


def _record_download_success(host: str) -> None:
    with _cache_lock:
        _download_cooldowns.pop(host, None)


def _serve_artifact(path: Path, workdir: Path, quality: str,
                    duration: float, subtitles: list[str], layer: str) -> dict[str, Any]:
    """Hands a validated browser artifact to the existing HTTP downloader."""
    token = uuid.uuid4().hex

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *_args: Any) -> None:
            return

        def do_GET(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] != f"/{token}.mp4":
                self.send_error(404)
                return
            size = path.stat().st_size
            start = 0
            end = size - 1
            range_header = self.headers.get("Range", "")
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", range_header.strip())
            partial = False
            if match:
                start = int(match.group(1))
                end = int(match.group(2)) if match.group(2) else end
                if start >= size or end < start:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.end_headers()
                    return
                end = min(end, size - 1)
                partial = True
            length = end - start + 1
            self.send_response(206 if partial else 200)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(length))
            if partial:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            sent = 0
            try:
                with path.open("rb") as media:
                    media.seek(start)
                    while sent < length:
                        block = media.read(min(1 << 16, length - sent))
                        if not block:
                            break
                        self.wfile.write(block)
                        sent += len(block)
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                return
            if sent == length and end + 1 == size:
                server = self.server
                def stop_and_clean() -> None:
                    server.shutdown()
                    server.server_close()
                    shutil.rmtree(workdir, ignore_errors=True)
                threading.Thread(target=stop_and_clean, daemon=True).start()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="byse-artifact")
    thread.start()

    def expire() -> None:
        try:
            server.shutdown()
            server.server_close()
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    timer = threading.Timer(60 * 60, expire)
    timer.daemon = True
    timer.start()
    media = ResolvedMedia("file", f"http://127.0.0.1:{server.server_port}/{token}.mp4",
                          duration, quality, tuple(subtitles), layer)
    return {"url": media.path_ou_url, "quality": _quality_number(media.quality),
            "duration_s": media.duration_s, "subtitles": list(media.subtitles),
            "source_layer": media.source_layer}


async def _resolve(source: dict[str, Any], embed_url: str,
                   control: Any | None = None) -> dict[str, Any]:
    code, canonical_embed = _extract_code(embed_url)
    page_url = str(source.get("url") or "")
    if urlparse(page_url).hostname not in {"verani.me", "www.verani.me"}:
        raise ByseError("página de episódio Veranimi inválida")
    workdir = Path(tempfile.mkdtemp(prefix="saimo-byse-"))
    keep_workdir = False
    try:
        async with _new_api_client() as client:
            metadata = await _metadata(client, code)
            title = str(metadata.get("title") or source.get("title") or "Episódio Veranimi")
            expected = float(metadata.get("length_seconds") or 0)
            quality = _quality_for(metadata)
            subtitles = _subtitles_from_metadata(metadata)
            clone_task = asyncio.create_task(_clone_in_background(client, code))
            clone_task.add_done_callback(_clone_done)
            _event("metadata_ready", code=code, length_seconds=expected,
                   qualities=metadata.get("qualities") or [], subtitles=len(subtitles))

            premium_only = bool(metadata.get("premium_only"))
            try_premium = await _account_stream_enabled(client)
            if try_premium:
                try:
                    premium = await _premium_media(client, code, page_url, workdir, control)
                    if premium:
                        media_path, _ = premium
                        duration = await _validate_artifact(media_path, expected)
                        result = _serve_artifact(media_path, workdir, quality, duration, [], "premium")
                        keep_workdir = True
                        return result
                except PreviewOnly:
                    (workdir / "premium.mp4").unlink(missing_ok=True)
                    _event("premium_preview_rejected", code=code)
                except ByseError as exc:
                    _event("premium_failed", code=code, reason=type(exc).__name__)
            elif premium_only:
                _event("premium_required", code=code)

            host = urlparse(canonical_embed).hostname or "ahetxy.org"
            errors: list[str] = []
            try:
                media_path, _, subtitle_names, actual_quality = await _capture_layer_a(
                    page_url, canonical_embed, expected, subtitles, workdir, control)
                duration = await _validate_artifact(media_path, expected)
                result = _serve_artifact(media_path, workdir, actual_quality or quality,
                                         duration, subtitle_names, "layer-a")
                keep_workdir = True
                return result
            except (PreviewOnly, ByseError, OSError) as exc:
                errors.append(str(exc)[:160])
                _event("layer_a_failed", code=code, reason=type(exc).__name__)

            if _cooldown(host):
                raise PreviewOnly("camada oficial em cooldown após falhas repetidas; " + errors[-1])
            for attempt in range(3):
                _check_control(control)
                try:
                    media_path, duration, subtitle_names = await _official_download(
                        code, page_url, expected, subtitles, workdir, control)
                    result = _serve_artifact(media_path, workdir, quality, duration,
                                             subtitle_names, "layer-b")
                    _record_download_success(host)
                    keep_workdir = True
                    return result
                except (PreviewOnly, ByseError, OSError) as exc:
                    errors.append(str(exc)[:160])
                    _record_download_failure(host)
                    _event("layer_b_failed", code=code, attempt=attempt + 1,
                           reason=type(exc).__name__)
            raise PreviewOnly("nenhuma camada entregou o episódio completo: " + errors[-1])
    finally:
        if not keep_workdir:
            shutil.rmtree(workdir, ignore_errors=True)


def resolve_sync(source: dict[str, Any], embed_url: str,
                 control: Any | None = None) -> dict[str, Any]:
    """Runs one episode resolution from the app's synchronous worker thread."""
    with _browser_lock:
        try:
            return asyncio.run(asyncio.wait_for(
                _resolve(source, embed_url, control), timeout=TOTAL_TIMEOUT_SECONDS))
        except asyncio.TimeoutError:
            raise ByseError("resolução Byse excedeu 15 minutos") from None


async def inspect_code(code: str) -> dict[str, Any]:
    """Reads file metadata for the command-line dry run."""
    if not re.fullmatch(r"[a-z0-9]{12}", code, re.I):
        raise ByseError("código Byse inválido")
    async with _new_api_client() as client:
        metadata = await _metadata(client, code.lower())
        account_enabled = await _account_stream_enabled(client)
        return {
            "code": code.lower(),
            "length_seconds": metadata.get("length_seconds"),
            "qualities": metadata.get("qualities") or [],
            "subtitles": metadata.get("subtitles") or [],
            "premium_only": bool(metadata.get("premium_only")),
            "layer": "premium" if account_enabled else "A → B",
        }


def inspect_code_sync(code: str) -> dict[str, Any]:
    return asyncio.run(inspect_code(code))


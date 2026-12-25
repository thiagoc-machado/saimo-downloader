#!/usr/bin/env python3
"""Configuração, resolução e download de mídia para o catálogo local."""
from __future__ import annotations

import os
import errno
import hashlib
import re
import select
import shutil
import subprocess
import threading
import time
from pathlib import Path
from urllib.parse import quote, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from dotenv import load_dotenv

load_dotenv()

CATALOGO = os.getenv("SAIMO_CATALOGO", "https://filmes-saimo.pages.dev").rstrip("/")
PROXY = os.getenv("SAIMO_PROXY", "https://saimo-tv.pages.dev").rstrip("/")
DESTINO = str(Path(os.getenv("SAIMO_DOWNLOAD_DIR", "./downloads")).expanduser().resolve())
QUALIDADE = max(144, int(os.getenv("SAIMO_QUALITY", "1080")))
SEGMENTOS = max(1, min(32, int(os.getenv("SAIMO_SEGMENTOS", "4"))))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
REF_EMBED = "https://embedplayer2.xyz/"
TIMEOUT = max(5, int(os.getenv("SAIMO_HTTP_TIMEOUT_SECONDS", "30")))
TENTATIVAS = max(1, min(6, int(os.getenv("SAIMO_HTTP_RETRIES", "4"))))
CHUNK = max(1 << 14, min(1 << 20, int(os.getenv("SAIMO_DOWNLOAD_CHUNK_BYTES", str(1 << 16)))))
MIN_FREE_SPACE = max(0, int(os.getenv("SAIMO_MIN_FREE_SPACE_BYTES", str(64 << 20))))
MIN_DOWNLOAD_FILESYSTEM_BYTES = max(
    0, int(os.getenv("SAIMO_DOWNLOAD_MIN_TOTAL_BYTES", "0")))
SEM_PROXY = ("/api/curtitv", "curtitv://", "s23-cloudfront-net.lat", "s25-cloudfront-net.lat")
PRECISA_RESOLVE = ("dbonline.tech-cdn.top", "hubby-dmca.com", "desativado.invalid")
HOST_OK = (".77zzhf54vdll71.com", "dark-glade-b156.aa4f20382505.workers.dev")

_thread_sessions = threading.local()
Path(DESTINO).mkdir(parents=True, exist_ok=True)


class DownloadPaused(Exception):
    """Sinaliza uma pausa cooperativa sem remover o progresso parcial."""


class DownloadCancelled(Exception):
    """Sinaliza cancelamento; o worker remove os dados do job."""


class DownloadResolveTimeout(Exception):
    """Sinaliza que a resolução de fontes passou do limite de tempo."""


class DownloadAttemptTimeout(DownloadResolveTimeout):
    """Sinaliza que uma tentativa de download ultrapassou seu limite."""


class DownloadControl:
    def __init__(self):
        self._lock = threading.Lock()
        self._paused = False
        self._cancelled = False
        self._resolve_deadline: float | None = None
        self._download_deadline: float | None = None
        self._download_timeout_seconds = 0.0

    def pause(self) -> None:
        with self._lock:
            self._paused = True

    def resume(self) -> None:
        with self._lock:
            self._paused = False

    def cancel(self) -> None:
        with self._lock:
            self._cancelled = True
            self._paused = False

    def start_resolving(self, timeout_seconds: float) -> None:
        with self._lock:
            self._resolve_deadline = time.monotonic() + max(0, timeout_seconds)

    def confirm_download_started(self) -> None:
        """Stop the startup timeout once the first real download progress arrives."""
        with self._lock:
            if self._cancelled:
                raise DownloadCancelled()
            if self._paused:
                raise DownloadPaused()
            if self._resolve_deadline is not None and time.monotonic() >= self._resolve_deadline:
                raise DownloadResolveTimeout()
            if self._download_deadline is not None and time.monotonic() >= self._download_deadline:
                raise DownloadAttemptTimeout()
            self._resolve_deadline = None
            self._download_deadline = time.monotonic() + self._download_timeout_seconds

    def start_download(self, timeout_seconds: float) -> None:
        """Start the download inactivity window after a worker claims its slot."""
        with self._lock:
            if self._cancelled:
                raise DownloadCancelled()
            if self._paused:
                raise DownloadPaused()
            self._resolve_deadline = None
            self._download_timeout_seconds = max(0, timeout_seconds)
            self._download_deadline = time.monotonic() + max(0, timeout_seconds)

    def report_download_progress(self) -> None:
        """Extend the inactivity deadline only when the transfer advances."""
        with self._lock:
            if self._cancelled:
                raise DownloadCancelled()
            if self._paused:
                raise DownloadPaused()
            now = time.monotonic()
            if self._resolve_deadline is not None and now >= self._resolve_deadline:
                raise DownloadResolveTimeout()
            if self._download_deadline is not None and now >= self._download_deadline:
                raise DownloadAttemptTimeout()
            self._resolve_deadline = None
            self._download_deadline = now + self._download_timeout_seconds

    def finish_resolving(self) -> None:
        """Clear the resolution timeout while a resolved job waits for a download slot."""
        with self._lock:
            if self._cancelled:
                raise DownloadCancelled()
            if self._paused:
                raise DownloadPaused()
            if self._resolve_deadline is not None and time.monotonic() >= self._resolve_deadline:
                raise DownloadResolveTimeout()
            self._resolve_deadline = None

    def finish_download(self) -> None:
        """Check the inactivity deadline and clear it when downloading ends."""
        with self._lock:
            if self._cancelled:
                raise DownloadCancelled()
            if self._paused:
                raise DownloadPaused()
            if self._download_deadline is not None and time.monotonic() >= self._download_deadline:
                raise DownloadAttemptTimeout()
            self._resolve_deadline = None
            self._download_deadline = None

    def checkpoint(self) -> None:
        with self._lock:
            if self._cancelled:
                raise DownloadCancelled()
            if self._paused:
                raise DownloadPaused()
            if self._resolve_deadline is not None and time.monotonic() >= self._resolve_deadline:
                raise DownloadResolveTimeout()
            if self._download_deadline is not None and time.monotonic() >= self._download_deadline:
                raise DownloadAttemptTimeout()


def session() -> requests.Session:
    """Cada worker/thread usa sua própria sessão HTTP."""
    value = getattr(_thread_sessions, "value", None)
    if value is None:
        value = requests.Session()
        value.headers.update({"User-Agent": UA, "Accept": "*/*"})
        value.mount("http://", HTTPAdapter(pool_connections=4, pool_maxsize=4, pool_block=True))
        value.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=4, pool_block=True))
        _thread_sessions.value = value
    return value


def close_thread_session() -> None:
    value = getattr(_thread_sessions, "value", None)
    if value is not None:
        try:
            value.close()
        finally:
            _thread_sessions.value = None


def check_download_filesystem(path: str | None = None):
    target = path or DESTINO
    usage = shutil.disk_usage(target)
    if MIN_DOWNLOAD_FILESYSTEM_BYTES and usage.total < MIN_DOWNLOAD_FILESYSTEM_BYTES:
        raise OSError(errno.ENOSPC, "download filesystem is below the configured capacity", target)
    return usage


def _check_free_space(path: str, expected_bytes: int = 0) -> None:
    usage = check_download_filesystem(os.path.dirname(path) or ".")
    required = MIN_FREE_SPACE + max(0, int(expected_bytes))
    if usage.free < required:
        raise OSError(errno.ENOSPC, "insufficient free space for download", path)


def get(url: str, referer: str | None = None, binary: bool = False, stream: bool = False,
        cookies=None, extra_headers: dict[str, str] | None = None,
        attempts: int | None = None):
    headers = {"Referer": referer} if referer else {}
    if extra_headers:
        headers.update(extra_headers)
    last_error = "falha de rede"
    retries = max(1, int(attempts or TENTATIVAS))
    for attempt in range(retries):
        try:
            response = session().get(url, headers=headers, timeout=TIMEOUT, stream=stream,
                                     cookies=cookies)
            if response.status_code in (200, 206):
                return response if stream else (response.content if binary else response.text)
            last_error = f"HTTP {response.status_code}"
            response.close()
            if response.status_code in (403, 404, 410, 451):
                break
        except requests.RequestException as exc:
            last_error = type(exc).__name__
        if attempt < retries - 1:
            time.sleep(min(8.0, 0.8 * (2 ** attempt)))
    raise RuntimeError(last_error)


def prox(url: str, referer: str | None = None) -> str:
    target = f"{PROXY}/api/proxy?url={quote(url, safe='')}"
    return target + (f"&referer={quote(referer, safe='')}" if referer else "")


def usar_proxy(url: str) -> bool:
    low = url.lower()
    if any(marker in low for marker in SEM_PROXY):
        return False
    if low.startswith("http://"):
        return True
    path = urlparse(low).path
    return path.endswith((".txt", ".m3u8")) or "dadinhodetapioca.fun" in low


def get_fonte(url: str, referer: str | None = None, stream: bool = False,
              cookies=None, extra_headers: dict[str, str] | None = None,
              attempts: int | None = None):
    """Tenta a fonte original primeiro; usa o proxy como fallback para fontes bloqueadas."""
    targets = [url]
    if attempts is None and usar_proxy(url):
        proxied = prox(url, referer)
        if proxied != url:
            targets.append(proxied)
    errors = []
    for target in targets:
        try:
            response = get(target, referer=referer, stream=stream, cookies=cookies,
                           extra_headers=extra_headers, attempts=attempts)
            if stream:
                content_type = response.headers.get("Content-Type", "").lower()
                if content_type.startswith("text/") or "application/json" in content_type:
                    response.close()
                    raise RuntimeError("a fonte retornou uma página, não mídia")
                return response
            if urlparse(url).path.lower().endswith((".txt", ".m3u8")):
                content = response.lower() if isinstance(response, str) else ""
                if "<html" in content[:2048] or "<!doctype html" in content[:2048]:
                    raise RuntimeError("a fonte retornou uma página HTML, não uma playlist")
            return response
        except RuntimeError as exc:
            errors.append(str(exc))
    raise RuntimeError("; ".join(errors[-2:]) or "falha ao acessar a fonte")


def referer_de(url: str) -> str | None:
    return REF_EMBED if "embedplayer2.xyz" in url else None


def resolver_stream(url: str) -> str | None:
    separator = "&" if "?" in url else "?"
    try:
        response = session().get(f"{url}{separator}json=1", timeout=TIMEOUT)
        if response.ok:
            result = response.json().get("url")
            return result if isinstance(result, str) and result.startswith(("http://", "https://")) else None
    except (requests.RequestException, ValueError, AttributeError):
        pass
    return None


def resolver_vod(url: str) -> str | None:
    host = (urlparse(url).hostname or "").lower()
    if not any(host == candidate or host.endswith("." + candidate) for candidate in PRECISA_RESOLVE):
        return None
    try:
        response = session().get(f"{PROXY}/api/resolve-vod?url={quote(url, safe='')}", timeout=TIMEOUT)
        if not response.ok:
            return None
        candidate = (response.json() or {}).get("url")
        candidate_host = (urlparse(candidate or "").hostname or "").lower()
        if candidate and candidate.startswith("https://") and any(
                candidate_host == host.lstrip(".") or
                candidate_host.endswith(host if host.startswith(".") else "." + host)
                for host in HOST_OK):
            return candidate
    except (requests.RequestException, ValueError, AttributeError):
        pass
    return None


def resolver_fontes(fontes: list[str], control: DownloadControl | None = None) -> list[str]:
    resolved: list[str] = []
    for url in fontes:
        if control:
            control.checkpoint()
        if urlparse(url).path == "/api/stream":
            url = resolver_stream(url) or ""
            if not url:
                continue
        url = resolver_vod(url) or url
        if url not in resolved:
            resolved.append(url)
    if control:
        control.checkpoint()
    return resolved


def limpar(nome: str) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "-", nome)
    return re.sub(r"\s+", " ", cleaned).strip(" .")[:140] or "download"


def escolher_variante(master: str, qualidade: int) -> str | None:
    variants = []
    lines = master.splitlines()
    for index, line in enumerate(lines):
        if line.startswith("#EXT-X-STREAM-INF"):
            match = re.search(r"RESOLUTION=(\d+)x(\d+)", line)
            height = int(match.group(2)) if match else 0
            for candidate in lines[index + 1:]:
                candidate = candidate.strip()
                if candidate and not candidate.startswith("#"):
                    variants.append((height, candidate))
                    break
    if not variants:
        return None
    variants.sort(key=lambda item: item[0])
    eligible = [item for item in variants if item[0] <= qualidade] or variants
    return eligible[-1][1]


def baixar_mp4(url: str, destino: str, cb=None, referer: str | None = None,
               control: DownloadControl | None = None,
               headers: dict[str, str] | None = None,
               attempts: int | None = None) -> None:
    temporary = destino + ".part"
    offset = os.path.getsize(temporary) if os.path.exists(temporary) else 0
    base_headers = dict(headers or {})
    if control:
        control.checkpoint()
    try:
        _check_free_space(destino)
        request_headers = dict(base_headers)
        if offset:
            request_headers["Range"] = f"bytes={offset}-"
        response = get_fonte(url, referer=referer, stream=True, extra_headers=request_headers,
                             attempts=attempts)
        if offset and response.status_code != 206:
            response.close()
            offset = 0
            response = get_fonte(url, referer=referer, stream=True, extra_headers=base_headers,
                                 attempts=attempts)
        with response, open(temporary, "ab" if offset else "wb") as output:
            length = int(response.headers.get("Content-Length") or 0)
            total = offset + length if length else 0
            if length:
                _check_free_space(destino, length)
            done = offset
            last_space_check = done
            for chunk in response.iter_content(CHUNK):
                if control:
                    control.checkpoint()
                if chunk:
                    output.write(chunk)
                    done += len(chunk)
                    if done - last_space_check >= (64 << 20):
                        _check_free_space(destino)
                        last_space_check = done
                    if cb:
                        cb(done, total)
        os.replace(temporary, destino)
    except (DownloadPaused, DownloadCancelled, DownloadResolveTimeout):
        raise
    except OSError as exc:
        if exc.errno != errno.ENOSPC and os.path.exists(temporary):
            os.remove(temporary)
        raise
    except Exception:
        if os.path.exists(temporary):
            os.remove(temporary)
        raise


def baixar_hls(master_url: str, destino: str, cb=None, referer: str | None = None,
               control: DownloadControl | None = None, headers: dict[str, str] | None = None,
               qualidade: int | None = None, attempts: int | None = None) -> None:
    from concurrent.futures import ThreadPoolExecutor

    ref = referer or referer_de(master_url)
    master = get_fonte(master_url, referer=ref, extra_headers=headers, attempts=attempts)
    playlist_url = master_url
    if "#EXT-X-STREAM-INF" in master:
        variant = escolher_variante(master, qualidade or QUALIDADE)
        if not variant:
            raise RuntimeError("master sem variantes")
        playlist_url = urljoin(master_url, variant)
        playlist = get_fonte(playlist_url, referer=ref, extra_headers=headers, attempts=attempts)
    else:
        playlist = master
    segment_cookies = session().cookies.copy()
    encrypted = any(re.search(r"METHOD=(?!NONE(?:,|$))", line)
                    for line in playlist.splitlines() if line.startswith("#EXT-X-KEY:"))
    if encrypted:
        raise RuntimeError("playlist HLS criptografada não é suportada por este downloader")
    if "#EXT-X-MAP" in playlist or "#EXT-X-BYTERANGE" in playlist:
        raise RuntimeError("playlist HLS com mapa ou faixas de bytes não é suportada")
    segments = [urljoin(playlist_url, line.strip()) for line in playlist.splitlines()
                if line.strip() and not line.startswith("#")]
    if not segments:
        raise RuntimeError("playlist vazia")
    folder = destino + ".segs"
    os.makedirs(folder, exist_ok=True)
    _check_free_space(destino)

    completed = 0
    downloaded_bytes = 0
    completed_lock = threading.Lock()

    def download_segment(item):
        nonlocal completed, downloaded_bytes
        index, segment_url = item
        if control:
            control.checkpoint()
        path = os.path.join(folder, f"{index:06d}.ts")
        downloaded_existing = os.path.exists(path) and os.path.getsize(path) > 0
        if not downloaded_existing:
            _check_free_space(path)
            temporary = path + ".part"
            with get_fonte(segment_url, referer=ref, stream=True, cookies=segment_cookies,
                           extra_headers=headers, attempts=attempts) as response, open(temporary, "wb") as output:
                segment_bytes = 0
                for chunk in response.iter_content(CHUNK):
                    if control:
                        control.checkpoint()
                    if chunk:
                        output.write(chunk)
                        segment_bytes += len(chunk)
                        if segment_bytes >= (64 << 20):
                            _check_free_space(path)
                            segment_bytes = 0
                        with completed_lock:
                            downloaded_bytes += len(chunk)
                            if cb:
                                cb(completed, len(segments), downloaded_bytes, 0)
            os.replace(temporary, path)
        with completed_lock:
            completed += 1
            if downloaded_existing:
                downloaded_bytes += os.path.getsize(path)
            if cb:
                cb(completed, len(segments), downloaded_bytes, 0)
        return path

    try:
        if control:
            control.checkpoint()
        with ThreadPoolExecutor(max_workers=SEGMENTOS) as pool:
            list(pool.map(download_segment, enumerate(segments)))
        concat = os.path.join(folder, "lista.txt")
        with open(concat, "w", encoding="utf-8") as output:
            for index in range(len(segments)):
                path = os.path.join(folder, f"{index:06d}.ts").replace("'", "'\\''")
                output.write(f"file '{path}'\n")
        process = subprocess.Popen(["ffmpeg", "-y", "-loglevel", "error", "-f", "concat", "-safe", "0",
                                    "-i", concat, "-c", "copy", "-bsf:a", "aac_adtstoasc", destino])
        try:
            while process.poll() is None:
                if control:
                    try:
                        control.checkpoint()
                    except (DownloadPaused, DownloadCancelled, DownloadResolveTimeout):
                        try:
                            process.terminate()
                        except ProcessLookupError:
                            pass
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait()
                        raise
                time.sleep(0.2)
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, process.args)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    except FileNotFoundError as exc:
        shutil.rmtree(folder, ignore_errors=True)
        if os.path.exists(destino):
            os.remove(destino)
        raise RuntimeError("ffmpeg não encontrado; instale ffmpeg para juntar vídeos HLS") from exc
    except (DownloadPaused, DownloadCancelled, DownloadResolveTimeout):
        if os.path.exists(destino):
            os.remove(destino)
        raise
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        if os.path.exists(destino):
            os.remove(destino)
        raise
    else:
        shutil.rmtree(folder, ignore_errors=True)


def baixar_hls_ffmpeg(master_url: str, destino: str, cb=None,
                      headers: dict[str, str] | None = None,
                      qualidade: int | None = None,
                      control: DownloadControl | None = None) -> None:
    """Baixa HLS no ffmpeg, enviando os mesmos cabeçalhos à playlist e aos segmentos."""
    ref = (headers or {}).get("Referer") or referer_de(master_url)
    master = get_fonte(master_url, referer=ref, extra_headers=headers, attempts=2)
    playlist_url = master_url
    if "#EXT-X-STREAM-INF" in master:
        variants = []
        lines = master.splitlines()
        for index, line in enumerate(lines):
            if not line.startswith("#EXT-X-STREAM-INF"):
                continue
            match = re.search(r"RESOLUTION=(\d+)x(\d+)", line)
            height = int(match.group(2)) if match else 0
            variant = next((candidate.strip() for candidate in lines[index + 1:]
                            if candidate.strip() and not candidate.strip().startswith("#")), None)
            if variant:
                variants.append((height, variant))
        eligible = [entry for entry in variants if entry[0] <= (qualidade or QUALIDADE)]
        if not eligible:
            raise RuntimeError("nenhuma variante HLS dentro da qualidade selecionada")
        eligible.sort(key=lambda entry: entry[0])
        playlist_url = urljoin(master_url, eligible[-1][1])
    manifest = get_fonte(playlist_url, referer=ref, extra_headers=headers, attempts=2)
    duration = sum(float(value) for value in re.findall(r"#EXTINF:([0-9.]+)", manifest))
    temporary = destino + ".part"
    _check_free_space(destino)
    try:
        os.remove(temporary)
    except FileNotFoundError:
        pass
    command = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
               "-rw_timeout", "25000000"]
    if headers:
        header_text = "".join(
            f"{key}: {str(value).replace(chr(13), '').replace(chr(10), '')}\r\n"
            for key, value in headers.items() if value is not None)
        command += ["-headers", header_text]
    command += ["-i", playlist_url, "-c", "copy", "-progress", "pipe:1", "-nostats",
                "-f", "mp4", temporary]
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                   text=True, bufsize=1)
    except FileNotFoundError as exc:
        raise RuntimeError("ffmpeg não encontrado; instale ffmpeg para baixar HLS") from exc
    try:
        buffer = ""
        last_space_check = time.monotonic()
        while process.poll() is None:
            if control:
                control.checkpoint()
            if time.monotonic() - last_space_check >= 30:
                _check_free_space(temporary)
                last_space_check = time.monotonic()
            ready, _, _ = select.select([process.stdout], [], [], 0.25)
            if not ready or process.stdout is None:
                continue
            chunk = process.stdout.readline()
            if not chunk:
                continue
            buffer += chunk
            if buffer.startswith("out_time_ms="):
                try:
                    elapsed = int(buffer.split("=", 1)[1]) / 1_000_000
                    if cb:
                        total = duration if duration > 0 else 0
                        cb(min(elapsed, total) if total else elapsed, total, 0, 0)
                except ValueError:
                    pass
            buffer = ""
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, command)
        if not os.path.isfile(temporary) or not os.path.getsize(temporary):
            raise RuntimeError("ffmpeg não gerou o arquivo HLS")
        os.replace(temporary, destino)
    except (DownloadPaused, DownloadCancelled, DownloadResolveTimeout):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        try:
            os.remove(temporary)
        except FileNotFoundError:
            pass
        raise
    except Exception:
        try:
            os.remove(temporary)
        except FileNotFoundError:
            pass
        raise
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def baixar_hls_veranimi(master_url: str, destino: str, cb=None,
                        headers: dict[str, str] | None = None,
                        control: DownloadControl | None = None) -> None:
    """Estagia os segmentos Veranimi por HTTP e usa ffmpeg apenas para o remux local."""
    request_headers = dict(headers or {})
    referer = request_headers.get("Referer") or master_url
    manifest = get_fonte(master_url, referer=referer, extra_headers=request_headers, attempts=2)
    playlist_url = master_url
    if "#EXT-X-STREAM-INF" in manifest:
        variant = escolher_variante(manifest, QUALIDADE)
        if not variant:
            raise RuntimeError("playlist Veranimi sem variantes HLS utilizáveis")
        playlist_url = urljoin(master_url, variant)
        manifest = get_fonte(playlist_url, referer=referer,
                             extra_headers=request_headers, attempts=2)
    if "#EXTM3U" not in manifest[:200]:
        raise RuntimeError("playlist HLS Veranimi inválida")
    lines = manifest.splitlines()
    if any(line.startswith("#EXT-X-KEY:") and re.search(r"METHOD=(?!NONE(?:,|$))", line)
           for line in lines):
        raise RuntimeError("playlist HLS Veranimi criptografada não é suportada")
    if any(line.startswith("#EXT-X-BYTERANGE:") for line in lines):
        raise RuntimeError("playlist HLS Veranimi com faixas de bytes não é suportada")

    map_uri = None
    for line in lines:
        if line.startswith("#EXT-X-MAP:"):
            found = re.search(r'URI="([^"]+)"', line)
            if not found:
                raise RuntimeError("playlist HLS Veranimi com mapa inválido")
            map_uri = urljoin(playlist_url, found.group(1))
            break
    segment_urls = [urljoin(playlist_url, line.strip()) for line in lines
                    if line.strip() and not line.lstrip().startswith("#")]
    if not segment_urls:
        raise RuntimeError("playlist HLS Veranimi vazia")
    folder = destino + ".segs"
    fingerprint = hashlib.sha256((playlist_url + "\n" + manifest).encode("utf-8")).hexdigest()
    marker = os.path.join(folder, "manifest.sha256")
    try:
        previous = Path(marker).read_text(encoding="ascii").strip()
    except OSError:
        previous = ""
    if previous != fingerprint:
        shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder, exist_ok=True)
    Path(marker).write_text(fingerprint, encoding="ascii")

    map_name = "init.mp4" if map_uri else None
    local_lines = []
    segment_index = 0
    for line in lines:
        if line.startswith("#EXT-X-MAP:") and map_name:
            local_lines.append(re.sub(r'URI="[^"]+"', f'URI="{map_name}"', line))
        elif line.strip() and not line.lstrip().startswith("#"):
            local_lines.append(f"segment-{segment_index:06d}.m4s")
            segment_index += 1
        else:
            local_lines.append(line)
    local_playlist = os.path.join(folder, "playlist.m3u8")
    Path(local_playlist).write_text("\n".join(local_lines) + "\n", encoding="utf-8")

    byte_lock = threading.Lock()
    progress = {"complete": 0, "bytes": 0}

    def save_remote(url: str, path: str) -> int:
        if control:
            control.checkpoint()
        if os.path.isfile(path) and os.path.getsize(path) > 0:
            return os.path.getsize(path)
        temporary = path + ".part"
        try:
            os.remove(temporary)
        except FileNotFoundError:
            pass
        _check_free_space(path)
        # Veranimi serves genuine fMP4 segments from *.html URLs and labels
        # them as text/html. Use the raw streaming response here, then reject
        # actual HTML error pages by inspecting the body instead of trusting
        # the incorrect MIME type.
        with get(url, referer=referer, stream=True, extra_headers=request_headers,
                 attempts=2) as response:
            if response.status_code not in (200, 206):
                raise RuntimeError(f"HTTP {response.status_code} ao baixar segmento Veranimi")
            length = int(response.headers.get("Content-Length") or 0)
            if length:
                _check_free_space(path, length)
            chunks = iter(response.iter_content(CHUNK))
            first_chunk = next(chunks, b"")
            if not first_chunk:
                raise RuntimeError("segmento HLS Veranimi vazio")
            prefix = first_chunk.lstrip()[:32].lower()
            if prefix.startswith((b"<!doctype html", b"<html", b"<head", b"<body")):
                raise RuntimeError("segmento HLS Veranimi retornou uma página HTML")
            amount = len(first_chunk)
            with open(temporary, "wb") as output:
                output.write(first_chunk)
                if cb:
                    with byte_lock:
                        progress["bytes"] += len(first_chunk)
                        cb(progress["complete"], len(segment_urls), progress["bytes"], 0)
                for chunk in chunks:
                    if control:
                        control.checkpoint()
                    if chunk:
                        output.write(chunk)
                        amount += len(chunk)
                        if cb:
                            with byte_lock:
                                progress["bytes"] += len(chunk)
                                cb(progress["complete"], len(segment_urls), progress["bytes"], 0)
            if amount <= 0:
                raise RuntimeError("segmento HLS Veranimi vazio")
        os.replace(temporary, path)
        return amount

    try:
        if map_uri:
            save_remote(map_uri, os.path.join(folder, map_name))
        from concurrent.futures import ThreadPoolExecutor

        def save_segment(item):
            index, url = item
            if control:
                control.checkpoint()
            path = os.path.join(folder, f"segment-{index:06d}.m4s")
            existed = os.path.isfile(path) and os.path.getsize(path) > 0
            amount = save_remote(url, path)
            with byte_lock:
                progress["complete"] += 1
                if existed:
                    progress["bytes"] += amount
                if cb:
                    cb(progress["complete"], len(segment_urls), progress["bytes"], 0)
            return path

        with ThreadPoolExecutor(max_workers=SEGMENTOS) as pool:
            list(pool.map(save_segment, enumerate(segment_urls)))
        _check_free_space(destino)
        temporary_output = destino + ".part"
        try:
            os.remove(temporary_output)
        except FileNotFoundError:
            pass
        duration = sum(float(value) for value in re.findall(r"#EXTINF:([0-9.]+)", manifest))
        command = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", local_playlist,
                   "-c", "copy", "-movflags", "+faststart", "-progress", "pipe:1", "-nostats",
                   "-f", "mp4", temporary_output]
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   text=True, bufsize=1)
        try:
            while process.poll() is None:
                if control:
                    control.checkpoint()
                ready, _, _ = select.select([process.stdout], [], [], 0.25)
                if not ready or process.stdout is None:
                    continue
                line = process.stdout.readline()
                if line.startswith("out_time_ms=") and cb:
                    try:
                        elapsed = int(line.split("=", 1)[1]) / 1_000_000
                        cb(min(elapsed, duration) if duration else elapsed, duration, 0, 0)
                    except ValueError:
                        pass
            stderr = process.stderr.read() if process.stderr else ""
            if process.returncode:
                raise RuntimeError(f"ffmpeg não conseguiu juntar os segmentos Veranimi: {stderr[-300:]}")
            if not os.path.isfile(temporary_output) or not os.path.getsize(temporary_output):
                raise RuntimeError("ffmpeg não gerou o arquivo Veranimi")
            os.replace(temporary_output, destino)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            if process.stdout:
                process.stdout.close()
            if process.stderr:
                process.stderr.close()
    except (DownloadPaused, DownloadCancelled, DownloadResolveTimeout):
        try:
            os.remove(destino + ".part")
        except FileNotFoundError:
            pass
        raise
    except Exception:
        try:
            os.remove(destino + ".part")
        except FileNotFoundError:
            pass
        raise
    else:
        shutil.rmtree(folder, ignore_errors=True)


def baixar(fontes: list[str | dict], destino_base: str, cb=None,
           control: DownloadControl | None = None) -> str | None:
    errors = []
    _check_free_space(destino_base + ".mp4")
    for fonte in fontes:
        candidato = fonte if isinstance(fonte, dict) else {}
        url = str(candidato.get("url") or fonte)
        headers = candidato.get("headers") if isinstance(candidato.get("headers"), dict) else {}
        qualidade = int(candidato.get("quality") or QUALIDADE)
        referer = headers.get("Referer") or referer_de(url)
        parsed = urlparse(url.lower())
        output = destino_base + ".mp4"
        try:
            if control:
                control.checkpoint()
            if candidato.get("provider") == "veranimi":
                baixar_hls_veranimi(url, output, cb, headers, control)
            elif parsed.path.endswith((".m3u8", ".txt")):
                if isinstance(fonte, dict):
                    baixar_hls_ffmpeg(url, output, cb, headers, qualidade, control)
                else:
                    baixar_hls(url, output, cb, referer, control)
            elif parsed.path.endswith(".mpd"):
                errors.append("fonte DASH (.mpd) não suportada")
                continue
            else:
                baixar_mp4(url, output, cb, referer, control, headers,
                           attempts=2 if isinstance(fonte, dict) else None)
            return output
        except (DownloadPaused, DownloadCancelled, DownloadResolveTimeout):
            raise
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                raise
            errors.append(f"{type(exc).__name__}: {str(exc)[:120]}")
            if os.path.exists(output):
                os.remove(output)
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {str(exc)[:120]}")
            if os.path.exists(output):
                os.remove(output)
    if errors:
        if control:
            control.checkpoint()
        raise RuntimeError("; ".join(errors[-3:]))
    if control:
        control.checkpoint()
    raise RuntimeError("nenhuma fonte de download disponível")

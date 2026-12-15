"""sources: media decoded to PCM for audio_out: a file, an HTTP(S) URL, an HLS playlist or an
RTMP stream, through FFmpeg (PyAV), with seek and pause. Every source gives float frames
(samples, 2) at 48 kHz (the ``Source`` protocol of audio_out). Video frames are not decoded yet.

    player.enqueue(MediaSource("https://example.com/live/playlist.m3u8"), title="radio")
    player.enqueue(MediaSource("/srv/music/song.flac", start_s=30))

Decoding runs on a thread with a bounded buffer (``buffer_s``), so a slow network never blocks
the bot's 20 ms output clock: a starved live source plays silence until data arrives.

HTTPS and RTMPS certificates are checked against ``ca_file()``: PyAV's wheels bundle a GnuTLS
that looks for the system's CA bundle only where Red Hat keeps it, so FFmpeg gets one. FFmpeg's
HLS reader does not hand that option on to segments: the kit fetches an HLS playlist, its
segments and its keys itself (``_HlsFetch``).
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import ipaddress
import logging
import os
import queue
import re
import ssl
import threading
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin, urlsplit

import av
import certifi
import httpx
import numpy as np
from cryptography.hazmat.primitives import padding
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from beam_network_sdk.media.bot._pcm import OUTPUT_RATE, Frames, silence

logger = logging.getLogger("beam_network_sdk.media.bot.sources")

__all__ = [
    "SOURCE_FILE",
    "SOURCE_HLS",
    "SOURCE_RTMP",
    "SOURCE_URL",
    "TRUSTED",
    "ArraySource",
    "LocationPolicy",
    "LocationRefused",
    "MediaSource",
    "ToneSource",
    "ca_file",
    "detect_source_kind",
    "is_live_location",
    "private_address",
]

SOURCE_FILE, SOURCE_URL, SOURCE_HLS, SOURCE_RTMP = "file", "url", "hls", "rtmp"
#: FFmpeg protocols each kind may use (``protocol_whitelist``), as in the Go kit.
PROTOCOLS = {
    SOURCE_FILE: "file",
    SOURCE_URL: "http,https,tcp,tls,crypto",
    SOURCE_HLS: "http,https,tcp,tls,crypto,hls",
    SOURCE_RTMP: "rtmp,rtmps,tcp,tls",
}
#: The most bytes the kit fetches for one HLS playlist, segment or key.
HLS_FETCH_MAX = 64 * 1024 * 1024


def ca_file() -> str:
    """The CA bundle HTTPS and RTMPS sources are checked against: ``SSL_CERT_FILE`` when set,
    else certifi's."""
    return os.environ.get("SSL_CERT_FILE") or certifi.where()


def detect_source_kind(location: str) -> str:
    """``rtmp`` for rtmp(s) URLs, ``hls`` for http(s) URLs of a ``.m3u8``, ``url`` for other
    http(s) URLs, ``file`` for paths and ``file://``; another scheme is ``other``."""
    parsed = urlsplit(location)
    scheme = parsed.scheme.lower()
    if not scheme or len(scheme) == 1:  # a path (C:\ on Windows)
        return SOURCE_FILE
    if scheme in ("rtmp", "rtmps"):
        return SOURCE_RTMP
    if scheme in ("http", "https"):
        return SOURCE_HLS if parsed.path.lower().endswith(".m3u8") else SOURCE_URL
    if scheme == "file":
        return SOURCE_FILE
    return "other"


def is_live_location(location: str) -> bool:
    """RTMP streams and HLS playlists may be live (no end, no seek)."""
    return detect_source_kind(location) in (SOURCE_RTMP, SOURCE_HLS)


class LocationRefused(ValueError):
    """A location the policy does not allow: ``code`` is ``forbidden`` or ``invalid_args``."""

    def __init__(self, message: str, code: str = "forbidden") -> None:
        super().__init__(message)
        self.code = code


# Shared address space 100.64/10 (RFC 6598), written as an integer.
_SHARED_ADDRESS_SPACE = ipaddress.IPv4Network((0x64400000, 10))


def private_address(address: str) -> bool:
    """Loopback, private (RFC 1918, fc00::/7), shared (100.64/10), link-local or unspecified."""
    ip = ipaddress.ip_address(address.split("%", 1)[0])
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return (
        ip.is_loopback
        or ip.is_private
        or ip.is_link_local
        or ip.is_unspecified
        or (ip.is_multicast and not ip.is_global)
        or (isinstance(ip, ipaddress.IPv4Address) and ip in _SHARED_ADDRESS_SPACE)
    )


def _host_matches(host: str, entries: Sequence[str]) -> bool:
    for entry in entries:
        entry = entry.strip().lstrip(".").lower()
        if entry and (host == entry or host.endswith("." + entry)):
            return True
    return False


Resolver = Callable[[str], Awaitable[list[str]]]


async def _resolve(host: str) -> list[str]:
    infos = await asyncio.get_running_loop().getaddrinfo(host, None)
    return [str(info[4][0]) for info in infos]


@dataclass(frozen=True)
class LocationPolicy:
    """What a MediaSource may open (the same rules and settings as the Go kit).

    - ``remote``: http(s), HLS and rtmp(s) URLs (``allow_remote``), whose host passes
      ``deny_hosts`` (refused first), ``allow_hosts`` (when not empty, the only hosts allowed;
      an entry matches the host and its subdomains) and, unless ``allow_private``, resolves to
      public addresses only (loopback, private, shared 100.64/10 and link-local are refused:
      no request forgery towards the bot's network). Settings ``BEAM_BOT_SOURCE_ALLOW_HOSTS``,
      ``BEAM_BOT_SOURCE_DENY_HOSTS`` (comma-separated), ``BEAM_BOT_SOURCE_ALLOW_PRIVATE``.
    - ``file``: a path *below* ``file_root`` (None: no files); ``..`` and symlinks that leave
      the root are refused.

    Commands from the customer's backend go through a policy; code in the bot itself may use
    ``TRUSTED`` (any file or URL FFmpeg opens, still limited to its kind's protocols). The host
    is resolved again when the source opens the URL; a resolver answering differently then
    (DNS rebinding), redirects and an HLS playlist's segment hosts are not checked: use
    ``allow_hosts`` for strict setups."""

    allow_remote: bool = True
    file_root: str | None = None
    allow_hosts: tuple[str, ...] = ()
    deny_hosts: tuple[str, ...] = ()
    allow_private: bool = False
    trusted: bool = False

    @classmethod
    def from_settings(cls, settings: Any, *, file_root: str | None = None) -> LocationPolicy:
        return cls(
            file_root=file_root,
            allow_hosts=tuple(settings.items("source_allow_hosts")),
            deny_hosts=tuple(settings.items("source_deny_hosts")),
            allow_private=settings.flag("source_allow_private"),
        )

    def remote_kind(self, location: str) -> str:
        """Check the kind only (no host check): a remote URL."""
        kind = detect_source_kind(location)
        if kind not in (SOURCE_URL, SOURCE_HLS, SOURCE_RTMP):
            raise LocationRefused("url is an http(s), HLS or rtmp(s) URL", "invalid_args")
        if not self.allow_remote:
            raise LocationRefused("remote sources are not allowed")
        return location

    async def remote(self, location: str, resolve: Resolver = _resolve) -> str:
        """A remote URL that passes the kind and host rules (resolving its host)."""
        self.remote_kind(location)
        host = (urlsplit(location).hostname or "").rstrip(".").lower()
        if not host:
            raise LocationRefused("the source URL has no host", "invalid_args")
        if _host_matches(host, self.deny_hosts):
            raise LocationRefused(f"host {host} is denied")
        if self.allow_hosts and not _host_matches(host, self.allow_hosts):
            raise LocationRefused(f"host {host} is not allowed")
        if self.allow_private:
            return location
        try:
            addresses = [host] if _is_address(host) else await resolve(host)
        except OSError as error:
            raise LocationRefused(f"cannot resolve {host}: {error}", "invalid_args") from None
        if not addresses or any(private_address(address) for address in addresses):
            raise LocationRefused(f"host {host} resolves to a private address")
        return location

    def file(self, name: str) -> str:
        """The real path of ``name`` (relative to the root, or absolute inside it)."""
        if self.file_root is None:
            raise LocationRefused("files are not allowed")
        root = os.path.realpath(self.file_root)
        if name.startswith("file://"):
            name = name[len("file://") :]
        candidate = os.path.realpath(name if os.path.isabs(name) else os.path.join(root, name))
        try:
            inside = os.path.commonpath([root, candidate]) == root
        except ValueError:  # another drive
            inside = False
        if not inside or candidate == root:
            raise LocationRefused("the file is outside the allowed folder")
        return candidate

    def check(self, location: str) -> str:
        """Synchronous check used by MediaSource: the kind, and files against the root (the
        host rules need ``remote``, which the play command awaits first)."""
        if self.trusted:
            if detect_source_kind(location) == "other":
                raise LocationRefused(f"unsupported location {location!r}", "invalid_args")
            return location
        if detect_source_kind(location) == SOURCE_FILE:
            return self.file(location)
        return self.remote_kind(location)


def _is_address(host: str) -> bool:
    try:
        ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return False
    return True


#: Commands from outside: remote URLs only, no files.
REMOTE_ONLY = LocationPolicy()
#: The bot's own code: files and URLs.
TRUSTED = LocationPolicy(file_root=None, trusted=True)


class ArraySource:
    """Float frames already in memory (tests, generated sounds)."""

    def __init__(self, frames: Frames) -> None:
        if frames.ndim == 1:
            frames = frames.reshape(-1, 1)
        if frames.shape[1] == 1:
            frames = np.repeat(frames, 2, axis=1)
        self._frames = frames.astype(np.float32, copy=False)
        self._position = 0
        self.paused = False

    @property
    def position_s(self) -> float:
        return self._position / OUTPUT_RATE

    @property
    def duration_s(self) -> float | None:
        return len(self._frames) / OUTPUT_RATE

    def seek(self, seconds: float) -> None:
        self._position = max(0, min(len(self._frames), int(seconds * OUTPUT_RATE)))

    def pause(self) -> None:
        self.paused = True

    def resume(self) -> None:
        self.paused = False

    def read(self, samples: int) -> Frames | None:
        if self.paused:
            return silence(samples, 2)
        if self._position >= len(self._frames):
            return None
        chunk = self._frames[self._position : self._position + samples]
        self._position += len(chunk)
        return chunk

    def close(self) -> None:
        self._position = len(self._frames)


class ToneSource(ArraySource):
    """A sine tone (a beep, a test signal)."""

    def __init__(self, frequency: float = 440.0, seconds: float = 1.0, level: float = 0.3) -> None:
        count = int(seconds * OUTPUT_RATE)
        wave = (level * np.sin(2 * np.pi * frequency * np.arange(count) / OUTPUT_RATE)).astype(
            np.float32
        )
        super().__init__(wave)


#: A URI in an HLS playlist: a line that is not a tag, or a tag's ``URI="…"`` attribute.
_PLAYLIST_URI = re.compile(r'^(?!#)(\S.*)$|URI="([^"]*)"', re.MULTILINE)


class _HlsFetch:
    """PyAV's ``io_open`` for an HLS source: fetches the playlist, its segments and its keys
    with httpx, checking certificates against ``ca_file``, up to ``HLS_FETCH_MAX`` bytes each.

    With a custom ``io_open`` FFmpeg's ``protocol_whitelist`` no longer applies, so any scheme
    but http(s) is refused here. An AES-128 segment comes as ``crypto+<url>`` with the ``key``
    and ``iv`` FFmpeg passes (hex), and is decrypted. FFmpeg cannot see a redirect through a
    custom open, so a playlist's relative URIs are made absolute against the URL it came from."""

    def __init__(self, ca_file: str, timeout_s: float) -> None:
        self._client = httpx.Client(
            verify=ssl.create_default_context(cafile=ca_file),
            follow_redirects=True,
            timeout=timeout_s,
        )

    def __enter__(self) -> _HlsFetch:
        return self

    def __exit__(self, *_: object) -> None:
        self._client.close()

    def __call__(self, url: str, flags: int, options: dict[str, str]) -> io.BytesIO:
        crypto = url.startswith(("crypto+", "crypto:"))
        target = url[len("crypto+") :] if crypto else url
        if urlsplit(target).scheme not in ("http", "https"):
            raise PermissionError(f"an HLS source opens http(s) URLs only, not {url!r}")
        body = bytearray()
        with self._client.stream("GET", target) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                body += chunk
                if len(body) > HLS_FETCH_MAX:
                    raise OSError(f"{target} is larger than {HLS_FETCH_MAX} bytes")
            final = str(response.url)
        if crypto:
            decryptor = Cipher(
                algorithms.AES(bytes.fromhex(options["key"])),
                modes.CBC(bytes.fromhex(options["iv"])),
            ).decryptor()
            unpadder = padding.PKCS7(128).unpadder()
            plain = decryptor.update(bytes(body)) + decryptor.finalize()
            return io.BytesIO(unpadder.update(plain) + unpadder.finalize())
        if body.startswith(b"#EXTM3U"):
            return io.BytesIO(_absolute_uris(body.decode("utf-8"), final).encode("utf-8"))
        return io.BytesIO(bytes(body))


def _absolute_uris(playlist: str, base: str) -> str:
    def absolute(match: re.Match[str]) -> str:
        line: str | None = match.group(1)
        if line is not None:
            return urljoin(base, line.strip())
        uri: str = match.group(2)
        return f'URI="{urljoin(base, uri)}"'

    return _PLAYLIST_URI.sub(absolute, playlist)


class MediaSource:
    """Decodes ``location`` (a file path, an http(s) URL, an HLS playlist or an rtmp(s) URL) to
    48 kHz stereo on a background thread.

    ``policy`` (default ``TRUSTED``) checks the location; FFmpeg is limited to the protocols
    of its kind (``protocol_whitelist``), and an HLS source's playlist, segments and keys come
    through the kit's own fetch (http(s) only). ``start_s`` seeks before playing; ``loop``
    restarts a finite source at its end; ``options`` go to FFmpeg's demuxer and protocols
    (``ca_file`` defaults to ``ca_file()``)."""

    def __init__(
        self,
        location: str,
        *,
        start_s: float = 0.0,
        loop: bool = False,
        buffer_s: float = 2.0,
        options: dict[str, str] | None = None,
        title: str | None = None,
        policy: LocationPolicy = TRUSTED,
    ) -> None:
        location = policy.check(location)
        self.kind = detect_source_kind(location)
        if self.kind == SOURCE_FILE and location.startswith("file://"):
            location = location[len("file://") :]
        self.location, self.loop, self.title = location, loop, title or location
        self.live = self.kind in (SOURCE_RTMP, SOURCE_HLS)
        self._options = dict(options or {})
        self._options["protocol_whitelist"] = PROTOCOLS[self.kind]
        if self.kind == SOURCE_URL:
            self._options.setdefault("reconnect", "1")
            self._options.setdefault("reconnect_streamed", "1")
        if self.kind != SOURCE_FILE:
            self._options.setdefault("rw_timeout", "15000000")
            self._options.setdefault("ca_file", ca_file())
        if self.kind == SOURCE_HLS:
            # The kit's fetch keeps its own connections. FFmpeg's keep-alive would reuse an HTTP
            # context that a custom open does not have (the FFmpeg 8.0 of PyAV 18 aborts on it).
            self._options["http_persistent"] = "0"
        # Items are (generation, frames or None for the end); a seek starts a new generation.
        self._chunks: queue.Queue[tuple[int, Frames | None]] = queue.Queue(
            maxsize=max(2, int(buffer_s * 50))
        )
        self._buffer: Frames = silence(0, 2)
        self._lock = threading.Lock()
        self._seek_to: float | None = start_s if start_s > 0 else None
        self._generation = 0
        self._exiting = False
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._ended = False
        self._position_samples = int(start_s * OUTPUT_RATE)
        self.duration_s: float | None = None
        self.error: BaseException | None = None
        self.paused = False

    # -- control --

    @property
    def position_s(self) -> float:
        return self._position_samples / OUTPUT_RATE

    def seek(self, seconds: float) -> None:
        """Jump to ``seconds`` (finite sources); the buffered audio is dropped."""
        if self.live:
            raise ValueError("a live source cannot seek")
        with self._lock:
            self._seek_to = max(0.0, seconds)
            self._generation += 1
            self._buffer = silence(0, 2)
            self._ended = False
            self._position_samples = int(max(0.0, seconds) * OUTPUT_RATE)
            if self._thread is not None and (self._exiting or not self._thread.is_alive()):
                # Decoding has ended (or is ending): the next read starts a new thread.
                self._thread, self._exiting = None, False
        self._drain()

    def pause(self) -> None:
        self.paused = True

    def resume(self) -> None:
        self.paused = False

    def _drain(self) -> None:
        while True:
            try:
                self._chunks.get_nowait()
            except queue.Empty:
                return

    # -- Source --

    def read(self, samples: int) -> Frames | None:
        with self._lock:
            if self._thread is None and not self._stop.is_set():
                self._thread = threading.Thread(
                    target=self._decode, name=f"media-source:{self.title[:40]}", daemon=True
                )
                self._thread.start()
            generation = self._generation
        if self.paused:
            return silence(samples, 2)
        buffer = self._buffer
        ended = self._ended
        while len(buffer) < samples and not ended:
            try:
                item_generation, chunk = self._chunks.get_nowait()
            except queue.Empty:
                break
            if item_generation != generation:
                continue  # from before a seek
            if chunk is None:
                ended = True
                break
            buffer = np.concatenate((buffer, chunk))
        with self._lock:
            if generation != self._generation:
                return silence(samples, 2)  # a seek happened meanwhile
            self._ended = ended
            out, self._buffer = buffer[:samples], buffer[samples:]
            self._position_samples += len(out)
        if len(out) < samples:
            if ended:
                return out if len(out) else None
            # Starved (network, live): silence keeps the clock and the source goes on.
            return np.concatenate((out, silence(samples - len(out), 2)))
        return out

    def close(self) -> None:
        self._stop.set()
        self._drain()

    # -- decoding thread --

    def _decode(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                attempt = self._generation
            try:
                finished = self._decode_once()
            except Exception as error:  # noqa: BLE001 - the error ends the source, not the bot
                with self._lock:
                    if self._generation != attempt:
                        continue  # a newer seek arrived during the attempt: try from there
                    # An open or decode error ends the source: the pending seek (a start
                    # offset whose open failed) is dropped, never retried in a loop.
                    self._seek_to = None
                self.error = error
                logger.warning("media source %s failed: %s", self.title, error)
                finished = True
            with self._lock:
                if self._seek_to is not None:
                    continue  # a seek came in meanwhile: decode from there
                if finished and self.loop and not self.live and self.error is None:
                    self._seek_to = 0.0
                    continue
                generation = self._generation
                self._exiting = True
            # The end marker carries its generation: after a later seek it is ignored and the
            # seek starts a new thread (``_exiting``), so the new position is never cut short.
            self._put(None, generation)
            return

    def _put(self, item: Frames | None, generation: int) -> bool:
        while not self._stop.is_set():
            if generation != self._generation:
                return False
            try:
                self._chunks.put((generation, item), timeout=0.1)
                return True
            except queue.Full:
                continue
        return False

    def _open(self, stack: contextlib.ExitStack[Any]) -> Any:
        io_open = None
        if self.kind == SOURCE_HLS:
            timeout_s = int(self._options["rw_timeout"]) / 1_000_000
            io_open = stack.enter_context(_HlsFetch(self._options["ca_file"], timeout_s))
        return stack.enter_context(
            av.open(self.location, options=self._options, timeout=15.0, io_open=io_open)
        )

    def _decode_once(self) -> bool:
        """Decode from the pending seek to the end (True), or until a seek or stop (False)."""
        with contextlib.ExitStack() as stack:
            container = self._open(stack)
            stream = container.streams.audio[0]
            if stream.duration is not None and stream.time_base is not None:
                self.duration_s = float(stream.duration * stream.time_base)
            elif container.duration is not None:
                self.duration_s = container.duration / 1_000_000
            with self._lock:
                seek_to, generation = self._seek_to, self._generation
                self._seek_to = None
            if seek_to is not None:
                container.seek(int(seek_to * 1_000_000), any_frame=False)
            resampler = av.AudioResampler(format="flt", layout="stereo", rate=OUTPUT_RATE)
            for frame in container.decode(stream):
                if self._stop.is_set() or generation != self._generation:
                    return False
                frame.pts = None
                for out in resampler.resample(frame):
                    array = np.frombuffer(out.planes[0], dtype=np.float32)
                    if not self._put(array[: out.samples * 2].reshape(-1, 2).copy(), generation):
                        return False
            for out in resampler.resample(None):
                array = np.frombuffer(out.planes[0], dtype=np.float32)
                self._put(array[: out.samples * 2].reshape(-1, 2).copy(), generation)
            return True

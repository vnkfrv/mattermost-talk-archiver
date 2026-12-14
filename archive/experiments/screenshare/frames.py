"""
frames.py — Этап 1 пайплайна детекции демонстрации экрана.

Потоковый декодер: гонит видео через ffmpeg с прореживанием по времени и
уменьшением кадра, отдаёт кадры прямо в память (numpy), без промежуточных файлов.

Использование:
    from frames import probe, frames
    info = probe("video.mp4")                 # длительность и размеры
    for t, img in frames("video.mp4", step_s=8, width=320):
        ...   # img: np.uint8[H, W, 3] в RGB, t — секунда сэмпла
"""

import json
import subprocess
from dataclasses import dataclass

import numpy as np


@dataclass
class VideoInfo:
    duration: float      # секунды
    width: int           # исходная ширина
    height: int          # исходная высота
    fps: float           # средний fps исходника


def probe(path: str) -> VideoInfo:
    """Достаёт длительность и размеры видеодорожки через ffprobe."""
    out = subprocess.run(
        ["ffprobe", "-v", "error",
         "-select_streams", "v:0",
         "-show_entries", "stream=width,height,avg_frame_rate:format=duration",
         "-of", "json", path],
        capture_output=True, text=True, check=True,
    ).stdout
    data = json.loads(out)
    st = data["streams"][0]
    num, _, den = st.get("avg_frame_rate", "0/1").partition("/")
    fps = (float(num) / float(den)) if den and float(den) else 0.0
    return VideoInfo(
        duration=float(data["format"]["duration"]),
        width=int(st["width"]),
        height=int(st["height"]),
        fps=fps,
    )


def _target_size(info: VideoInfo, width: int) -> tuple[int, int]:
    """Ширина фиксирована, высота — по аспекту исходника, округлена до чётного."""
    h = round(width * info.height / info.width)
    if h % 2:
        h += 1
    return width, h


def frames(path: str, step_s: float = 8.0, width: int = 320,
           start: float | None = None, end: float | None = None):
    """
    Генератор (t_sec, img). Один непрерывный проход ffmpeg.

    step_s : период сэмплирования по времени (сек). fps фильтра = 1/step_s.
    width  : ширина уменьшенного кадра (высота — по аспекту).
    start/end : необязательное окно (для локального уточнения границ, этап 4).
    """
    info = probe(path)
    w, h = _target_size(info, width)
    frame_bytes = w * h * 3

    cmd = ["ffmpeg", "-v", "error"]
    if start is not None:
        cmd += ["-ss", f"{start:.3f}"]        # seek до -i — быстрый по ключевым кадрам
    cmd += ["-i", path]
    if end is not None:
        dur = end - (start or 0.0)
        cmd += ["-t", f"{max(dur, 0):.3f}"]
    cmd += [
        "-vf", f"scale={w}:{h},fps=1/{step_s}",
        "-f", "rawvideo", "-pix_fmt", "rgb24", "-",
    ]

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    base = start or 0.0
    idx = 0
    try:
        while True:
            # ВАЖНО: read(n) на канале может вернуть МЕНЬШЕ n байт (короткое чтение),
            # это не признак EOF. Дочитываем кадр до конца, иначе поток рвётся рано.
            buf = _read_exact(proc.stdout, frame_bytes)
            if buf is None:
                break  # настоящий EOF — неполный/пустой хвост отбрасываем
            img = np.frombuffer(buf, dtype=np.uint8).reshape(h, w, 3)
            yield base + idx * step_s, img
            idx += 1
    finally:
        proc.stdout.close()
        proc.wait()


def _read_exact(stream, n: int):
    """Читает ровно n байт (склеивая короткие чтения). None — если поток кончился."""
    buf = bytearray()
    while len(buf) < n:
        chunk = stream.read(n - len(buf))
        if not chunk:
            return None if len(buf) < n else bytes(buf)
        buf += chunk
    return bytes(buf)


if __name__ == "__main__":
    import sys
    p = sys.argv[1]
    info = probe(p)
    print(f"duration={info.duration:.1f}s  src={info.width}x{info.height}  fps={info.fps:.1f}")
    step = float(sys.argv[2]) if len(sys.argv) > 2 else 8.0
    n = 0
    for t, img in frames(p, step_s=step):
        n += 1
        print(f"  t={t:6.1f}s  frame={img.shape}  mean_rgb={img.reshape(-1,3).mean(0).round(1)}")
    print(f"кадров: {n}  (ожидалось ~{int(info.duration/step)+1})")

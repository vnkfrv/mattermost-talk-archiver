"""diag_coverage.py — почему расшифровка кончается раньше записи: проверка по САМОМУ ЗВУКУ.

Текстовая проверка (fix_broken_md.py, раздел «подозрительные») видит только, что последние
слова — на 12-й минуте из 50. Это бывает и честно (дальше тишина: запись забыли выключить), и
от потери звука. Этот скрипт заново скачивает звук записи из Толка (как демон: аудиоархив, а
если его нет — видео), посекундно меряет громкость и сравнивает с расшифровкой:
  • «в архиве нет файлов дорожек» — info.json перечисляет дорожки, которых в архиве нет;
  • «звук только до X мин» — дорожки архива короче записи (тогда смотрим и звук видео);
  • «после последнего слова ещё N мин звука» — звук есть, а слов нет: сбой распознавания;
  • «дальше тишина» — расшифровка полная, тревога ложная.
Ничего не меняет (ни базу, ни файлы); скачанное удаляет сразу после каждой записи.

Запуск в контейнере демона (из папки проекта):
  docker compose exec -T talk-daemon python - КЛЮЧ1 КЛЮЧ2 ... < diag_coverage.py
  docker compose exec -T talk-daemon python - --report data/fix_md_report-….txt --limit 10 < diag_coverage.py
--no-video — не скачивать видео для сравнения (видео бывает в гигабайтах).
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile
import warnings
from datetime import datetime

import db
import store
from config import load_cfg
from talk_api import NoAudio, TalkClient
from transcribe import _mixed_files

with warnings.catch_warnings():          # audioop помечен устаревшим, но в Python 3.11 есть
    warnings.simplefilter("ignore", DeprecationWarning)
    import audioop

RATE = 8000                  # Гц: для громкости хватает, вдвое меньше данных, чем у ASR
LOUD = 300                   # RMS (int16) от которого секунда считается «со звуком» (~ −40 дБ)
TAIL_SOUND_SEC = 60          # столько секунд звука после последнего слова — уже не тишина
TS = re.compile(r"\[\d\d:\d\d:\d\d-(\d\d):(\d\d):(\d\d)\]")
FFMPEG = shutil.which("ffmpeg") or "ffmpeg"


def loudness(path):
    """Громкость по секундам: список RMS (int16). Декодирует файл целиком — длина списка и
    есть реальная длина звука (а не то, что написано в заголовке файла)."""
    p = subprocess.Popen([FFMPEG, "-nostdin", "-v", "error", "-i", path, "-vn", "-ac", "1",
                          "-ar", str(RATE), "-f", "s16le", "-"],
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, stdin=subprocess.DEVNULL)
    out = []
    while True:
        chunk = p.stdout.read(RATE * 2)
        if not chunk:
            break
        out.append(audioop.rms(chunk, 2))
    err = p.stderr.read().decode("utf-8", "replace").strip().splitlines()
    p.wait()
    return out, (err[-1] if err else "")


def last_word_sec(row):
    path = store.existing_path(row, "asr")
    if not path:
        return None
    with open(path, encoding="utf-8", errors="replace") as f:
        ends = TS.findall(f.read())
    if not ends:
        return 0
    h, m, s = map(int, ends[-1])
    return h * 3600 + m * 60 + s


def profile(sound, total):
    """Звук по 10-минуткам: доля секунд со звуком -> символ."""
    bars = " ▁▂▃▄▅▆▇█"
    out = []
    for start in range(0, max(total, 1), 600):
        part = sound[start:start + 600]
        share = sum(part) / 600 if part else 0
        out.append(bars[min(8, round(share * 8))] if share else "·")
    return "".join(out)


def timeline(tracks, total):
    """Секунды со звуком на общей шкале: tracks — [(смещение, [rms…])]."""
    sound = [0] * total
    for off, rms in tracks:
        for i, v in enumerate(rms):
            t = int(off) + i
            if 0 <= t < total and v >= LOUD:
                sound[t] = 1
    return sound


def diag(client, row, use_video):
    key = row["recording_key"]
    dur = int(row.get("duration_sec") or 0)
    last = last_word_sec(row)
    lines, verdicts = [], []
    work = tempfile.mkdtemp(prefix="diag_")
    try:
        try:
            info, names = client.download_audio(key, work)
        except NoAudio:
            info, names = None, []
        tracks, source, missing = [], None, []
        if info is not None:
            for ch in info.get("channels") or []:
                for f in ch.get("files", []):
                    p = os.path.join(work, f["path"])
                    if not os.path.exists(p):
                        missing.append(f"{ch.get('name', '?')}: {f['path']}")
                        continue
                    rms, err = loudness(p)
                    off = float(f.get("startAt", 0))
                    tracks.append((off, rms))
                    lines.append(f"    дорожка {ch.get('name', '?')}: с {off / 60:.0f} мин, длина "
                                 f"{len(rms) / 60:.0f} мин{' (ffmpeg: ' + err + ')' if err else ''}")
            source = "дорожки спикеров" if tracks else None
            if not tracks:
                off = 0.0
                for p in _mixed_files(info, work):
                    rms, err = loudness(p)
                    tracks.append((off, rms))
                    lines.append(f"    общая дорожка {os.path.basename(p)}: с {off / 60:.0f} мин, "
                                 f"длина {len(rms) / 60:.0f} мин{' (ffmpeg: ' + err + ')' if err else ''}")
                    off += len(rms)
                source = "общая дорожка" if tracks else None
        end = int(max((o + len(r) for o, r in tracks), default=0))
        if missing:
            verdicts.append(("нет файлов дорожек", f"В АРХИВЕ НЕТ {len(missing)} файлов дорожек из "
                             f"info.json — при расшифровке пропущены: " + "; ".join(missing[:5])))
        if source and dur and end < dur * 0.9:
            verdicts.append(("звук короче записи", f"ЗВУК В АРХИВЕ ТОЛЬКО ДО {end // 60} мин из {dur // 60}"))
        if source == "общая дорожка" and len(tracks) > 1:
            lines.append(f"    частей общей дорожки: {len(tracks)} — таймкоды в файле расшифровки "
                         f"сдвинуты (известная ошибка), сравнение по времени неточное")
        video_end = None
        if use_video and (not source or missing or (dur and end < dur * 0.9)):
            vpath = os.path.join(work, "video.mp4")
            shutil.rmtree(os.path.join(work, "channels"), ignore_errors=True)   # место под видео
            try:
                client.download_video(key, vpath)
                rms, err = loudness(vpath)
                os.remove(vpath)
                video_end = len(rms)
                lines.append(f"    звук видео: длина {video_end / 60:.0f} мин"
                             f"{' (ffmpeg: ' + err + ')' if err else ''}")
                if not source:
                    tracks, source, end = [(0.0, rms)], "звук видео", video_end
                else:
                    # есть ли в видео РЕЧЬ после последнего распознанного слова — иначе там
                    # просто тишина, и короткий архив ничего не потерял
                    vsound = timeline([(0.0, rms)], max(video_end, 1))
                    lines.append(f"    звук видео по 10-минуткам: |{profile(vsound, video_end)}|")
                    vafter = sum(vsound[(last or 0) + 30:])
                    if vafter >= TAIL_SOUND_SEC:
                        verdicts.append(("в видео есть потерянное", f"В ВИДЕО ПОСЛЕ ПОСЛЕДНЕГО СЛОВА "
                                         f"ЕЩЁ ~{vafter // 60} мин ЗВУКА — в архиве дорожек его нет, "
                                         f"расшифровка неполная"))
                    elif video_end > end + 60:
                        verdicts.append(("в видео дальше тишина", f"в видео звук до {video_end // 60} "
                                         f"мин, но после последнего слова там тишина — потерь нет"))
            except Exception as ex:
                lines.append(f"    видео скачать не удалось: {type(ex).__name__}: {str(ex)[:150]}")
        total = max(end, dur, 1)
        sound = timeline(tracks, total)
        lines.insert(0, f"  источник: {source or 'нет звука'}; запись по Толку {dur // 60} мин; "
                        f"звук до {end // 60} мин; последние слова на "
                        f"{'—' if last is None else f'{last // 60} мин'}")
        lines.insert(1, f"    звук по 10-минуткам: |{profile(sound, total)}|")
        if last is not None:
            after = sum(sound[last + 30:])
            if after >= TAIL_SOUND_SEC:
                first = next(t for t in range(last + 30, total) if sound[t])
                verdicts.append(("звук без слов", f"ПОСЛЕ ПОСЛЕДНЕГО СЛОВА ЕЩЁ ~{after // 60} мин "
                                 f"ЗВУКА (с {first // 60} мин) — распознавание его не дало"))
        if not verdicts:
            verdicts.append(("тишина — ложная тревога", "дальше тишина — расшифровка полная, тревога ложная"))
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return lines, verdicts


def main(argv):
    use_video = "--no-video" not in argv
    keys, limit = [], None
    it = iter(a for a in argv if a != "--no-video")
    for a in it:
        if a == "--report":
            with open(next(it), encoding="utf-8") as f:
                section = False
                for line in f:
                    if line.startswith("==="):
                        section = "подозрительные" in line
                    elif section and line.strip():
                        keys.append(line.split()[0])
        elif a == "--limit":
            limit = int(next(it))
        else:
            keys.append(a)
    keys = keys[:limit] if limit else keys
    if not keys:
        print(__doc__)
        return
    cfg = load_cfg()
    conn = db.connect(cfg.db_path)
    client = TalkClient()
    stamp = f"{datetime.now():%Y%m%d-%H%M%S}"
    report_path = os.path.join(os.path.dirname(os.path.abspath(cfg.db_path)), f"diag_coverage-{stamp}.txt")
    summary = {}
    with open(report_path, "w", encoding="utf-8") as rep:
        for i, key in enumerate(keys, 1):
            row = db.get(conn, key)
            if row is None:
                out = [f"[{i}/{len(keys)}] {key}: записи нет в базе"]
            else:
                try:
                    lines, verdicts = diag(client, row, use_video)
                except Exception as ex:
                    lines, verdicts = [], [("проверка не удалась", f"ПРОВЕРКА НЕ УДАЛАСЬ: "
                                                                   f"{type(ex).__name__}: {str(ex)[:200]}")]
                out = [f"[{i}/{len(keys)}] {key} «{(row.get('title') or '')[:50]}» [{row['status']}]"]
                out += lines + [f"  => {text}" for _, text in verdicts]
                for kind in dict.fromkeys(k for k, _ in verdicts):
                    summary[kind] = summary.get(kind, 0) + 1
            print("\n".join(out), flush=True)
            rep.write("\n".join(out) + "\n")
        total = "; ".join(f"{k} — {n}" for k, n in summary.items())
        print("\nИТОГО:", total)
        rep.write("\nИТОГО: " + total + "\n")
    print("отчёт:", report_path)


if __name__ == "__main__":
    main(sys.argv[1:])

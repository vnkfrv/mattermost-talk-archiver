"""
run_detect.py — полный прогон: видео -> CNN по кадрам -> массив keep/delete ->
интервалы keep (сохранить) и их дополнение delete (удалить).

Демонстрирует механику: сэмплирование, поклассовый прогон, сглаживание с
СМЕЩЕНИЕМ В СТОРОНУ СОХРАНЕНИЯ (гистерезис + паддинг).

    python run_detect.py my_video.mp4 --step 10
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from frames import frames, probe          # noqa: E402
from timeline import hhmmss               # noqa: E402
from cnn.classify_cnn import predict_batch, load  # noqa: E402


def assemble_keep(samples, step_s, enter=1, exit_run=3, pad_s=10.0, min_len_s=10.0):
    """
    samples: [(t, 'keep'|'delete')]. Возвращает keep-интервалы (сохранить).

    Гистерезис со смещением в сторону keep:
      - вход в keep: `enter` подряд 'keep';
      - выход из keep: только после `exit_run` подряд 'delete';
      - паддинг ±pad_s; отброс интервалов короче min_len_s.
    """
    labels = [c for _, c in samples]
    times = [t for t, _ in samples]
    n = len(labels)
    state = "delete"
    spans, start = [], None
    run_del = 0
    for i in range(n):
        if labels[i] == "keep":
            run_del = 0
            if state == "delete":
                # вход, если следующие enter сэмплов keep
                if all(labels[j] == "keep" for j in range(i, min(i + enter, n))):
                    state = "keep"; start = times[i]
        else:
            if state == "keep":
                run_del += 1
                if run_del >= exit_run:
                    spans.append([start, times[i - run_del] + step_s])
                    state = "delete"; run_del = 0
    if state == "keep":
        spans.append([start, times[-1] + step_s])

    # паддинг + склейка пересекающихся + отброс коротких
    padded = [[a - pad_s, b + pad_s] for a, b in spans]
    merged = []
    for s in padded:
        if merged and s[0] <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], s[1])
        else:
            merged.append(s)
    return [(max(0, a), b) for a, b in merged if b - a >= min_len_s]


def complement(spans, dur):
    """Дополнение keep-интервалов на [0, dur] = интервалы delete (удалить)."""
    out, cur = [], 0.0
    for a, b in spans:
        if a > cur:
            out.append((cur, a))
        cur = max(cur, b)
    if cur < dur:
        out.append((cur, dur))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("video")
    ap.add_argument("--step", type=float, default=10.0)
    ap.add_argument("--batch", type=int, default=128)
    args = ap.parse_args()

    load()
    dur = probe(args.video).duration
    samples, buf, times = [], [], []
    for t, img in frames(args.video, step_s=args.step):
        buf.append(img); times.append(t)
        if len(buf) >= args.batch:
            samples += list(zip(times, predict_batch(buf))); buf, times = [], []
    if buf:
        samples += list(zip(times, predict_batch(buf)))

    arr = "".join("0" if c == "keep" else "1" for _, c in samples)  # 1=delete,0=keep
    print(f"[i] {args.video}: {dur/60:.1f} мин, сэмплов {len(samples)} (шаг {args.step}с)")
    print(f"[i] массив (1=delete, 0=keep):\n{arr}\n")

    keep = assemble_keep(samples, args.step)
    dele = complement(keep, dur)
    keep_total = sum(b - a for a, b in keep)
    print(f"=== KEEP (сохранить, демонстрация экрана): {len(keep)} шт, "
          f"{keep_total/60:.1f} мин ===")
    for a, b in keep:
        print(f"  {hhmmss(a)}-{hhmmss(b)}   ({int(b-a)}с)")
    print(f"\n=== DELETE (удалить, покрыто транскриптом): {len(dele)} шт, "
          f"{(dur-keep_total)/60:.1f} мин ===")
    for a, b in dele:
        print(f"  {hhmmss(a)}-{hhmmss(b)}   ({int(b-a)}с)")


if __name__ == "__main__":
    main()

"""
timeline.py — Этап 3 пайплайна: сборка таймлайна G/S в интервалы демонстрации.

Берёт последовательность классов по сэмплам, гасит короткие выбросы (дебаунс),
схлопывает в интервалы, склеивает близкие и отбрасывает слишком короткие.
"""

from frames import frames, probe
from classify import classify_frame


def hhmmss(sec: float) -> str:
    sec = int(round(sec))
    return f"{sec // 3600:02d}:{sec % 3600 // 60:02d}:{sec % 60:02d}"


def debounce(labels: list[str], k: int) -> list[str]:
    """Смена состояния засчитывается только при удержании >= k сэмплов подряд."""
    if not labels:
        return labels
    out = labels[:]
    n = len(out)
    i = 0
    cur = out[0]
    while i < n:
        j = i
        while j < n and out[j] == out[i]:
            j += 1
        run = j - i
        if run < k and i > 0:                 # короткий «островок» -> залить предыдущим
            for t in range(i, j):
                out[t] = cur
        else:
            cur = out[i]
        i = j
    return out


def assemble(samples: list[tuple[float, str]], step_s: float,
             k: int = 2, merge_gap_s: float = 16.0, min_len_s: float = 20.0):
    """
    samples: [(t_sec, 'S'|'G')]. Возвращает [(start_sec, end_sec)] для 'S'.
    k           — дебаунс в сэмплах.
    merge_gap_s — склеивать соседние S-интервалы с разрывом меньше этого.
    min_len_s   — отбрасывать интервалы короче.
    """
    if not samples:
        return []
    times = [t for t, _ in samples]
    labels = debounce([c for _, c in samples], k)

    # сырые интервалы S: каждый сэмпл «покрывает» step_s вокруг себя
    spans = []
    i = 0
    n = len(labels)
    while i < n:
        if labels[i] == "S":
            j = i
            while j < n and labels[j] == "S":
                j += 1
            start = times[i]
            end = times[j - 1] + step_s        # хвост последнего сэмпла
            spans.append([start, end])
            i = j
        else:
            i += 1

    # склейка близких
    merged = []
    for s in spans:
        if merged and s[0] - merged[-1][1] <= merge_gap_s:
            merged[-1][1] = s[1]
        else:
            merged.append(s)

    # отброс коротких
    return [(a, b) for a, b in merged if b - a >= min_len_s]


def detect_intervals(path: str, step_s: float = 8.0, width: int = 320,
                     k: int = 2, merge_gap_s: float = 16.0, min_len_s: float = 20.0):
    samples = [(t, classify_frame(img)[0]) for t, img in frames(path, step_s, width)]
    dur = probe(path).duration
    spans = assemble(samples, step_s, k, merge_gap_s, min_len_s)
    # не вылезать за длительность
    return [(a, min(b, dur)) for a, b in spans]


if __name__ == "__main__":
    import sys
    path = sys.argv[1]
    step = float(sys.argv[2]) if len(sys.argv) > 2 else 8.0
    spans = detect_intervals(path, step_s=step)
    if not spans:
        print("Демонстраций экрана не найдено.")
    for a, b in spans:
        print(f"{hhmmss(a)}-{hhmmss(b)}")

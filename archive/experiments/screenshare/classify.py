"""
classify.py — Этап 2 пайплайна детекции демонстрации экрана.

Признаки кадра и классификатор G/S.

Эмпирика по Контур.Толку (см. _dev_frames): демонстрация экрана = интерфейс
приложения/браузера, у которого есть длинные прямые горизонтальные/вертикальные
линии (вкладки, тулбары, границы окон), много «нейтральных» (серых/белых) пикселей
и мелкий контрастный текст. Камера/аватар (не демонстрация) — органика без длинных
прямых линий, либо почти плоский фон с кружком-аватаром.

Поэтому основной различитель — НЕ число плиток, а «экранный UI vs камера».
"""

import numpy as np


def _luma(img: np.ndarray) -> np.ndarray:
    # img: uint8[H,W,3] RGB -> float[H,W] яркость
    return img.astype(np.float32) @ np.array([0.299, 0.587, 0.114], dtype=np.float32)


def features(img: np.ndarray) -> dict:
    """Набор дешёвых признаков кадра (downscaled RGB)."""
    h, w, _ = img.shape
    g = _luma(img)

    # --- градиенты ---
    gx = np.abs(np.diff(g, axis=1))            # вертикальные края (перепад по X)
    gy = np.abs(np.diff(g, axis=0))            # горизонтальные края (перепад по Y)
    edge_thr = 25.0

    # доля «краевых» пикселей — плотность деталей/текста
    edge_density = float(((gx > edge_thr).sum() + (gy > edge_thr).sum())
                         / (gx.size + gy.size))

    # длинные ПРЯМЫЕ линии: строка, где >50% столбцов имеют сильный горизонтальный край
    row_edge_frac = (gy > edge_thr).mean(axis=1)          # по каждой строке
    col_edge_frac = (gx > edge_thr).mean(axis=0)          # по каждому столбцу
    h_lines = int((row_edge_frac > 0.5).sum())            # число «линий-строк»
    v_lines = int((col_edge_frac > 0.5).sum())            # число «линий-столбцов»
    line_score = h_lines + v_lines

    # --- «цифровая» палитра: доля нейтральных (серый/белый/чёрный) пикселей ---
    mx = img.max(axis=2).astype(np.int16)
    mn = img.min(axis=2).astype(np.int16)
    sat = mx - mn                                          # насыщенность (грубо)
    neutral_frac = float((sat < 22).mean())

    sat_mean = float(sat.mean())                          # средняя насыщенность

    # доля ячеек 3x3 с «живой» (насыщенной) картинкой -> грид/камера, а не экран
    colorful = 0
    for r in range(3):
        for c in range(3):
            cell = sat[r * h // 3:(r + 1) * h // 3, c * w // 3:(c + 1) * w // 3]
            if cell.mean() > 25:
                colorful += 1
    colorful_cells = colorful / 9.0

    # --- плоскость: доля двух самых частых огрублённых цветов ---
    small = img[::max(h // 36, 1), ::max(w // 64, 1)]      # ~64x36
    q = (small // 16).astype(np.int32).reshape(-1, 3)
    codes = q[:, 0] * 289 + q[:, 1] * 17 + q[:, 2]
    counts = np.bincount(codes)
    top2 = np.sort(counts)[-2:].sum() if counts.size else 0
    flat_r2 = float(top2 / max(codes.size, 1))

    return {
        "edge_density": round(edge_density, 4),
        "h_lines": h_lines,
        "v_lines": v_lines,
        "line_score": line_score,
        "neutral_frac": round(neutral_frac, 3),
        "sat_mean": round(sat_mean, 1),
        "colorful_cells": round(colorful_cells, 2),
        "flat_r2": round(flat_r2, 3),
    }


# Пороги подобраны на якорях двух записей (грид/лицо/шеринг/аватар). Это ДЕШЁВЫЙ
# мультисигнальный классификатор: используется как пре-фильтр и как авто-разметчик
# для обучения CNN (cnn/). Не «истина», а быстрый прокси — см. cnn/ARCHITECTURE.md.
TH = {
    "edge_blank": 0.02,    # ниже — «пустой»/плоский кадр (аватар, камера выкл)
    "flat_blank": 0.92,    # выше flat_r2 — почти одноцветный кадр (заглушка)
    "sat_digital": 17.0,   # sat_mean ниже — обесцвеченная (цифровая) палитра
    "screen_score": 0.5,   # порог «экранности» из голосов
}


def screenness(f: dict) -> float:
    """Взвешенный мультисигнал «это экран» из независимых признаков (0..1)."""
    v_desat = max(0.0, min(1.0, (TH["sat_digital"] - f["sat_mean"]) / TH["sat_digital"]))
    v_noncolor = 1.0 - f["colorful_cells"]     # мало цветных плиток -> экран
    v_neutral = f["neutral_frac"]              # много нейтрального -> экран
    return (v_desat + v_noncolor + v_neutral) / 3.0


def classify3(img: np.ndarray) -> tuple[str, dict]:
    """
    3 класса: 'placeholder' (заглушка/пусто), 'screen' (демонстрация), 'camera'
    (лицо/грид камер). Мультисигнал: ни один признак не решает в одиночку.
    """
    f = features(img)
    if f["edge_density"] < TH["edge_blank"] or f["flat_r2"] > TH["flat_blank"]:
        cls = "placeholder"                    # почти нет деталей / одноцветный
    elif screenness(f) >= TH["screen_score"]:
        cls = "screen"
    else:
        cls = "camera"
    return cls, f


def classify_frame(img: np.ndarray) -> tuple[str, dict]:
    """Бинарно для таймлайна: 'S' = демонстрация, 'G' = не демонстрация."""
    cls3, f = classify3(img)
    return ("S" if cls3 == "screen" else "G"), f


if __name__ == "__main__":
    import sys
    from frames import frames, probe

    path = sys.argv[1]
    step = float(sys.argv[2]) if len(sys.argv) > 2 else 2.0
    info = probe(path)
    print(f"duration={info.duration:.1f}s  step={step}s")
    print(f"{'t':>6}  {'cls':>3}  line(h+v)  {'edge':>6}  {'neutral':>7}  {'flat_r2':>7}")
    for t, img in frames(path, step_s=step):
        cls, f = classify_frame(img)
        print(f"{t:6.1f}  {cls:>3}  {f['h_lines']:>2}+{f['v_lines']:<2}={f['line_score']:<2}"
              f"   {f['edge_density']:.4f}  {f['neutral_frac']:>7.3f}  {f['flat_r2']:>7.3f}")

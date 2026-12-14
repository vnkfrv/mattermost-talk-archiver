"""
dataset_extract.py — сбор обучающего датасета для CNN-детектора демонстрации.

Гонит записи непрерывным декодером (frames.py), на каждом сэмпле:
  - считает дешёвые признаки (classify.features) и «экранность»;
  - считает СТАТИЧНОСТЬ — среднюю разницу с предыдущим сэмплом (аватарки статичны);
  - ставит ЧЕРНОВОЙ класс (placeholder|camera|screen) мультисигналом;
  - сохраняет кадр в dataset/auto/<класс>/ и строку в manifest.csv.

Дальше человек проверяет папки dataset/auto/ и раскладывает верные кадры в
dataset/labeled/<класс>/ для обучения. См. cnn/ARCHITECTURE.md.

Пример:
    python cnn/dataset_extract.py my_video.mp4 DI662CTgY9zxEJA33H6w_900p.mp4 --step 10
"""

import argparse
import csv
import os
import sys

import numpy as np
from PIL import Image

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from frames import frames, probe          # noqa: E402
from classify import features, classify3, screenness  # noqa: E402

CLASSES = ("placeholder", "camera", "screen")
STATIC_DIFF = 2.0        # средняя |разница| яркости ниже -> кадр статичен (аватар/простой)
SAVE_W, SAVE_H = 320, 180


def weak_label(f: dict, static: bool) -> str:
    """
    Черновой класс: мультисигнал (classify3) + ОСТОРОЖНОЕ правило статичности.

    Статичность понижает в placeholder ТОЛЬКО «пустые» кадры (мало цветных плиток).
    Цветной статичный грид (colorful_cells высокий) — это camera, а не заглушка.
    """
    cls, _ = classify3_from_features(f)
    if static and cls == "camera" and f["colorful_cells"] < 0.34:
        return "placeholder"          # статичный и визуально пустой -> заглушка/простой
    return cls


def classify3_from_features(f: dict):
    """Повтор логики classify3, но по уже посчитанным признакам (без пересчёта)."""
    from classify import TH
    if f["edge_density"] < TH["edge_blank"] or f["flat_r2"] > TH["flat_blank"]:
        return "placeholder", f
    if screenness(f) >= TH["screen_score"]:
        return "screen", f
    return "camera", f


def main():
    ap = argparse.ArgumentParser(description="Сбор датасета кадров для CNN")
    ap.add_argument("videos", nargs="+", help="пути к записям .mp4")
    ap.add_argument("--step", type=float, default=10.0, help="шаг сэмплирования, сек")
    ap.add_argument("--out", default="dataset", help="корень датасета")
    ap.add_argument("--width", type=int, default=320, help="ширина анализа")
    args = ap.parse_args()

    for cls in CLASSES:
        os.makedirs(os.path.join(args.out, "auto", cls), exist_ok=True)
    man_path = os.path.join(args.out, "manifest.csv")
    new_file = not os.path.exists(man_path)
    man = open(man_path, "a", newline="")
    writer = csv.writer(man)
    if new_file:
        writer.writerow(["recording", "t_sec", "label", "static", "diff",
                         "sat_mean", "neutral_frac", "colorful_cells",
                         "edge_density", "flat_r2", "screenness"])

    total = {c: 0 for c in CLASSES}
    for path in args.videos:
        rec = os.path.splitext(os.path.basename(path))[0]
        dur = probe(path).duration
        print(f"[i] {rec}: {dur/60:.1f} мин, шаг {args.step}с "
              f"(~{int(dur/args.step)} кадров)")
        prev_small = None
        n = 0
        for t, img in frames(path, step_s=args.step, width=args.width):
            f = features(img)
            # статичность: разница с предыдущим сэмплом на маленькой серой копии
            small = np.asarray(Image.fromarray(img).resize((64, 36)).convert("L"),
                               dtype=np.float32)
            diff = float(np.abs(small - prev_small).mean()) if prev_small is not None else 99.0
            prev_small = small
            static = diff < STATIC_DIFF

            label = weak_label(f, static)
            total[label] += 1
            n += 1

            fn = f"{rec}_{int(round(t)):06d}.jpg"
            Image.fromarray(img).resize((SAVE_W, SAVE_H)).save(
                os.path.join(args.out, "auto", label, fn), quality=85)
            writer.writerow([rec, int(round(t)), label, int(static), round(diff, 2),
                             f["sat_mean"], f["neutral_frac"], f["colorful_cells"],
                             f["edge_density"], f["flat_r2"], round(screenness(f), 3)])
        print(f"    сохранено {n} кадров")

    man.close()
    print(f"\n[✓] Черновая разметка в {args.out}/auto/. Проверь и переложи верные "
          f"кадры в {args.out}/labeled/<класс>/.")
    print("    Итог по классам:", {c: total[c] for c in CLASSES})


if __name__ == "__main__":
    main()

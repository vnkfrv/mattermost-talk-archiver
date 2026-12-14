"""
build_binary.py — собрать 2 бинарных датасета из 3-классовой авто-разметки.

Бизнес-цель: экран НЕЛЬЗЯ восстановить из текста -> сохраняем; люди/заглушки
покрываются аудио-транскриптом -> удаляем.

    screen                 -> keep    (сохранение)
    camera, placeholder    -> delete  (удаление)

Копирует кадры из dataset/auto/<3-класс>/ в dataset/binary/{keep,delete}/.
Дальше человек проверяет эти две папки и переносит проверенные в
dataset/binary_labeled/{keep,delete}/ для обучения.
"""

import argparse
import csv
import os
import shutil

BIN_MAP = {"screen": "keep", "camera": "delete", "placeholder": "delete"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="dataset")
    ap.add_argument("--from-manifest", action="store_true",
                    help="брать метки из manifest.csv (иначе — из папок auto/)")
    args = ap.parse_args()

    dst_root = os.path.join(args.root, "binary")
    for b in ("keep", "delete"):
        os.makedirs(os.path.join(dst_root, b), exist_ok=True)

    counts = {"keep": 0, "delete": 0}
    if args.from_manifest:
        for r in csv.DictReader(open(os.path.join(args.root, "manifest.csv"))):
            b = BIN_MAP[r["label"]]
            fn = f"{r['recording']}_{int(r['t_sec']):06d}.jpg"
            src = os.path.join(args.root, "auto", r["label"], fn)
            if os.path.exists(src):
                shutil.copy2(src, os.path.join(dst_root, b, fn))
                counts[b] += 1
    else:
        for cls3, b in BIN_MAP.items():
            d = os.path.join(args.root, "auto", cls3)
            for fn in os.listdir(d) if os.path.isdir(d) else []:
                shutil.copy2(os.path.join(d, fn), os.path.join(dst_root, b, fn))
                counts[b] += 1

    print(f"[✓] Бинарные датасеты в {dst_root}/ : {counts}")
    print(f"    keep = демонстрация экрана (сохраняем)")
    print(f"    delete = люди/заглушки (удаляем, есть транскрипт)")
    print(f"    Проверь папки и перенеси верное в {args.root}/binary_labeled/{{keep,delete}}/")


if __name__ == "__main__":
    main()

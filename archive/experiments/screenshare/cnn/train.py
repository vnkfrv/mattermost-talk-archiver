"""
train.py — обучение CNN на проверенных человеком кадрах (dataset/labeled/).

Читает dataset/labeled/<класс>/*.jpg (ImageFolder), делит train/val, учит модель
с весами классов (данные несбалансированы), сохраняет model.pt + метрики.

Пример:
    python cnn/train.py --data dataset/labeled --backbone small --epochs 15
"""

import argparse
import os
import sys

import torch
import torch.nn as nn
from torch.utils.data import DataLoader, random_split
from torchvision import transforms
from torchvision.datasets import ImageFolder

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from model import build_model, INPUT_W, INPUT_H, IMAGENET_MEAN, IMAGENET_STD  # noqa: E402


def make_transforms(train: bool):
    aug = []
    if train:
        aug = [transforms.RandomResizedCrop((INPUT_H, INPUT_W), scale=(0.85, 1.0)),
               transforms.ColorJitter(brightness=0.15, contrast=0.15)]
    else:
        aug = [transforms.Resize((INPUT_H, INPUT_W))]
    return transforms.Compose(aug + [
        transforms.ToTensor(),
        transforms.Normalize(IMAGENET_MEAN, IMAGENET_STD),
    ])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="dataset/labeled")
    ap.add_argument("--backbone", default="small", choices=["small", "mobilenet"])
    ap.add_argument("--epochs", type=int, default=15)
    ap.add_argument("--batch", type=int, default=64)
    ap.add_argument("--lr", type=float, default=1e-3)
    ap.add_argument("--val-frac", type=float, default=0.2)
    ap.add_argument("--out", default="model.pt")
    args = ap.parse_args()

    if not os.path.isdir(args.data) or not os.listdir(args.data):
        sys.exit(f"[!] Нет данных в {args.data}. Сначала dataset_extract.py + ручная проверка.")

    device = "cuda" if torch.cuda.is_available() else (
        "mps" if torch.backends.mps.is_available() else "cpu")

    full = ImageFolder(args.data)                 # transforms назначим по сплиту ниже
    classes = full.classes
    n_val = max(1, int(len(full) * args.val_frac))
    n_train = len(full) - n_val
    train_set, val_set = random_split(full, [n_train, n_val],
                                      generator=torch.Generator().manual_seed(42))
    train_set.dataset = _with_tf(ImageFolder(args.data), make_transforms(True))
    val_set.dataset = _with_tf(ImageFolder(args.data), make_transforms(False))

    # веса классов ~ обратная частота
    counts = [0] * len(classes)
    for _, y in full.samples:
        counts[y] += 1
    weights = torch.tensor([len(full) / (len(classes) * max(c, 1)) for c in counts],
                           dtype=torch.float32, device=device)
    print(f"[i] устройство={device} классы={classes} counts={counts}")

    tl = DataLoader(train_set, batch_size=args.batch, shuffle=True, num_workers=2)
    vl = DataLoader(val_set, batch_size=args.batch, num_workers=2)

    model = build_model(args.backbone, len(classes)).to(device)
    opt = torch.optim.Adam(model.parameters(), lr=args.lr)
    lossf = nn.CrossEntropyLoss(weight=weights)

    best_acc = 0.0
    for ep in range(1, args.epochs + 1):
        model.train()
        for x, y in tl:
            x, y = x.to(device), y.to(device)
            opt.zero_grad()
            lossf(model(x), y).backward()
            opt.step()

        # валидация + матрица ошибок
        model.eval()
        correct = 0
        cm = torch.zeros(len(classes), len(classes), dtype=torch.int32)
        with torch.no_grad():
            for x, y in vl:
                p = model(x.to(device)).argmax(1).cpu()
                correct += (p == y).sum().item()
                for t, pr in zip(y, p):
                    cm[t, pr] += 1
        acc = correct / max(len(val_set), 1)
        print(f"эпоха {ep:2d}  val_acc={acc:.3f}")
        if acc >= best_acc:
            best_acc = acc
            torch.save({"state_dict": model.state_dict(),
                        "backbone": args.backbone, "classes": classes}, args.out)

    print(f"\n[✓] лучшая val_acc={best_acc:.3f}, модель -> {args.out}")
    print("матрица ошибок (строки=истина, столбцы=предсказание):")
    print("     " + " ".join(f"{c[:6]:>7}" for c in classes))
    for i, c in enumerate(classes):
        print(f"{c[:6]:>6} " + " ".join(f"{int(cm[i, j]):>7}" for j in range(len(classes))))


def _with_tf(ds: ImageFolder, tf):
    ds.transform = tf
    return ds


if __name__ == "__main__":
    main()

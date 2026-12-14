"""
model.py — модель CNN для классификации кадра (placeholder|camera|screen).

Два бэкбона:
  - 'small'     : компактная CNN с нуля (быстро на CPU, для старта);
  - 'mobilenet' : MobileNetV3-Small с дообучением (transfer learning).
Вход: RGB 160x90 (16:9), значения нормализованы (ImageNet mean/std).
"""

import torch
import torch.nn as nn

INPUT_W, INPUT_H = 160, 90
# Бинарная постановка под бизнес-цель: keep = демонстрация экрана (сохраняем),
# delete = люди/заглушки (удаляем, покрыто транскриптом). Порядок = как у ImageFolder
# (алфавит): delete=0, keep=1.
CLASSES = ("delete", "keep")
IMAGENET_MEAN = (0.485, 0.456, 0.406)
IMAGENET_STD = (0.229, 0.224, 0.225)


class SmallCNN(nn.Module):
    """Компактная свёрточная сеть: 4 блока conv-bn-relu + GAP + FC."""

    def __init__(self, n_classes: int = 3):
        super().__init__()

        def block(cin, cout):
            return nn.Sequential(
                nn.Conv2d(cin, cout, 3, padding=1, bias=False),
                nn.BatchNorm2d(cout), nn.ReLU(inplace=True),
                nn.MaxPool2d(2),
            )

        self.features = nn.Sequential(
            block(3, 16), block(16, 32), block(32, 64), block(64, 128),
        )
        self.head = nn.Sequential(
            nn.AdaptiveAvgPool2d(1), nn.Flatten(),
            nn.Dropout(0.2), nn.Linear(128, n_classes),
        )

    def forward(self, x):
        return self.head(self.features(x))


def build_model(backbone: str = "small", n_classes: int = 3) -> nn.Module:
    if backbone == "small":
        return SmallCNN(n_classes)
    if backbone == "mobilenet":
        from torchvision.models import mobilenet_v3_small, MobileNet_V3_Small_Weights
        m = mobilenet_v3_small(weights=MobileNet_V3_Small_Weights.IMAGENET1K_V1)
        in_f = m.classifier[-1].in_features
        m.classifier[-1] = nn.Linear(in_f, n_classes)
        return m
    raise ValueError(f"unknown backbone: {backbone}")


def preprocess(img_uint8) -> torch.Tensor:
    """np.uint8[H,W,3] RGB -> нормализованный тензор [3,INPUT_H,INPUT_W]."""
    import numpy as np
    from PIL import Image
    im = Image.fromarray(img_uint8).resize((INPUT_W, INPUT_H))
    x = torch.from_numpy(np.asarray(im, dtype=np.float32) / 255.0).permute(2, 0, 1)
    mean = torch.tensor(IMAGENET_MEAN).view(3, 1, 1)
    std = torch.tensor(IMAGENET_STD).view(3, 1, 1)
    return (x - mean) / std

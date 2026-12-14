"""
classify_cnn.py — инференс CNN, drop-in замена classify.classify_frame для timeline.py.

Каскад: дешёвый отсев заглушек (статичность/палитра пока по одиночному кадру —
плоскость), затем CNN на остатке. Возвращает 'S'/'G' совместимо с эвристикой.

Использование в timeline.py:
    from cnn.classify_cnn import classify_frame        # вместо from classify import ...
"""

import os
import sys

import numpy as np
import torch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from model import build_model, preprocess, CLASSES  # noqa: E402

_MODEL = None
_CLASSES = CLASSES
_DEVICE = "cpu"
_MODEL_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                           "model.pt")


def load(model_path: str = _MODEL_PATH):
    global _MODEL, _CLASSES
    ckpt = torch.load(model_path, map_location=_DEVICE)
    _CLASSES = ckpt.get("classes", CLASSES)
    _MODEL = build_model(ckpt.get("backbone", "small"), len(_CLASSES)).to(_DEVICE)
    _MODEL.load_state_dict(ckpt["state_dict"])
    _MODEL.eval()
    return _MODEL


def predict(img_uint8: np.ndarray) -> str:
    """Предсказание класса ('keep'|'delete') для одного кадра."""
    if _MODEL is None:
        load()
    with torch.no_grad():
        x = preprocess(img_uint8).unsqueeze(0).to(_DEVICE)
        idx = int(_MODEL(x).argmax(1).item())
    return _CLASSES[idx]


def predict_batch(imgs: list) -> list:
    """Батч для скорости."""
    if _MODEL is None:
        load()
    with torch.no_grad():
        x = torch.stack([preprocess(i) for i in imgs]).to(_DEVICE)
        idx = _MODEL(x).argmax(1).cpu().tolist()
    return [_CLASSES[i] for i in idx]


def classify_frame(img_uint8: np.ndarray):
    """Совместимо с classify.classify_frame: 'keep' (демонстрация) -> 'S', иначе 'G'."""
    cls = predict(img_uint8)
    return ("S" if cls == "keep" else "G"), {"cnn": cls}


if __name__ == "__main__":
    # быстрый тест: прогнать несколько таймкодов записи через CNN
    import subprocess
    path = sys.argv[1]
    load()
    for t in [int(x) for x in sys.argv[2:]] or [120, 1800, 3600, 7200]:
        raw = subprocess.run(["ffmpeg", "-v", "error", "-ss", str(t), "-i", path,
                              "-frames:v", "1", "-vf", "scale=320:180",
                              "-f", "rawvideo", "-pix_fmt", "rgb24", "-"],
                             capture_output=True).stdout
        img = np.frombuffer(raw[:320 * 180 * 3], np.uint8).reshape(180, 320, 3)
        print(f"t={t:>6}s -> {predict(img)}")

# Эксперименты, июль 2026

В работе бота не участвуют, в Docker-образ не попадают.

- `screenshare/` — поиск демонстрации экрана в записи. Запуск из этой папки,
  видео и кадры лежат в `materials/screenshare`:
  `python run_detect.py ../../../materials/screenshare/loads/video14.mp4 --step 10`
- `talk_probe/` — разовая проверка Talk API. Зависимости в `requirements.txt`,
  настройки в `.env` по образцу `.env.example`.

Окружение Python удалено 14.12.2026, для запуска его нужно создать заново.

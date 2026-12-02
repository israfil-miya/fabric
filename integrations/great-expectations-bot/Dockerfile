FROM python:3.12-slim

WORKDIR /app

COPY great-expectations-bot/requirements.txt .
RUN pip install --no-cache-dir --prefer-binary -r requirements.txt

COPY great-expectations-bot/dq_runner.py .
COPY great-expectations-bot/bot.py .
COPY data/*.csv ./data/

ENV DATA_DIR=/app/data

CMD ["python", "-u", "bot.py"]

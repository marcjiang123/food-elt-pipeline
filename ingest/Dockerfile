FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schema.sql load_sources.py extract_raw.py ./
# Step 2 (load the source systems), then Step 3 (extract them to raw/).
# `&&`: the extract only runs if loading succeeded.
CMD ["sh", "-c", "python -u load_sources.py && python -u extract_raw.py"]

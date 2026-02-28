FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy app source
COPY . .

# Streamlit config: disable telemetry, set port
RUN mkdir -p ~/.streamlit && \
    echo '[server]\nport = 8501\naddress = "0.0.0.0"\nheadless = true\n[browser]\ngatherUsageStats = false' \
    > ~/.streamlit/config.toml

EXPOSE 8501

CMD ["streamlit", "run", "app.py"]

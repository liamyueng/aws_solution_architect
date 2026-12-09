FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY fleet_lab fleet_lab
COPY tests tests
CMD ["python", "-m", "fleet_lab"]

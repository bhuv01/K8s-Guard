FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY guard.py .

# Fix: create user AND set ownership of /app BEFORE switching user
RUN useradd -m guarduser && chown -R guarduser:guarduser /app
USER guarduser

# -u = unbuffered stdout/stderr so logs appear immediately in kubectl logs
CMD ["python", "-u", "guard.py"]

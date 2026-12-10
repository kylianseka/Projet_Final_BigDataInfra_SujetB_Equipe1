FROM python:3.11-slim-bookworm
ENV TZ=UTC PYTHONUNBUFFERED=1
RUN pip install --no-cache-dir streamlit==1.68.0 "pymongo>=4.6,<5"
WORKDIR /app
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false"]

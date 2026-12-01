FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "streamlit==1.45.1" trino pandas
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0", "--browser.gatherUsageStats=false"]

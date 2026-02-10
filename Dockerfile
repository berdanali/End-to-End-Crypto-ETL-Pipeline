# =============================================================================
# AIRFLOW DOCKERFILE - ÖZEL İMAJ
# =============================================================================
# Bu Dockerfile, Apache Airflow'u gerekli bağımlılıklarla birlikte 
# önceden yükler. Bu sayede container her başladığında pip install
# çalıştırmak zorunda kalmaz.
# =============================================================================

# Base image: Apache Airflow 2.8.1 with Python 3.11
FROM apache/airflow:2.8.1-python3.11

# Kullanıcı bilgisi (Airflow varsayılan olarak 'airflow' kullanıcısı kullanır)
USER airflow

# Çalışma dizini
WORKDIR /opt/airflow

# Requirements dosyasını kopyala
COPY --chown=airflow:root requirements.txt /requirements.txt

# Python bağımlılıklarını yükle
# --no-cache-dir: Pip cache'i kullanma (image boyutunu küçültür)
# --user: Kullanıcı yerel dizinine yükle
RUN pip install --no-cache-dir --user -r /requirements.txt

# Airflow'un scripts klasörünü Python path'e ekle
ENV PYTHONPATH="${PYTHONPATH}:/opt/airflow/scripts"

FROM apache/airflow:2.10.5
USER root
# Client Docker : permet à Airflow de lancer "docker exec spark ..." via le socket Docker monté
RUN ARCH="$(uname -m)" \
 && curl -fsSL "https://download.docker.com/linux/static/stable/${ARCH}/docker-27.3.1.tgz" \
  | tar -xz --strip-components=1 -C /usr/local/bin docker/docker
USER airflow
